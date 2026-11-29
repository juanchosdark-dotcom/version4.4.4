package com.example.core.media.engine

import android.content.Context
import android.media.MediaCodec
import android.os.Handler
import android.os.Looper
import android.util.Log
import androidx.annotation.OptIn
import androidx.media3.common.C
import androidx.media3.common.MediaItem
import androidx.media3.common.MimeTypes
import androidx.media3.common.VideoFrameProcessingException
import androidx.media3.common.util.UnstableApi
import androidx.media3.effect.Presentation
import androidx.media3.transformer.Composition
import androidx.media3.transformer.DefaultEncoderFactory
import androidx.media3.transformer.EditedMediaItem
import androidx.media3.transformer.Effects
import androidx.media3.transformer.ExportException
import androidx.media3.transformer.ExportResult
import androidx.media3.transformer.ProgressHolder
import androidx.media3.transformer.Transformer
import androidx.media3.transformer.VideoEncoderSettings
import com.example.core.media.model.MediaRenderTarget
import com.example.core.model.AudioCodec
import com.example.core.model.MediaAsset
import com.example.core.model.TimelineState
import com.example.core.model.VideoCodec
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import java.io.File
import java.util.Collections
import java.util.IdentityHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/**
 * Native Android hardware-accelerated implementation of [MediaEngineBackend] powered by
 * Jetpack Media3 [Transformer].
 *
 * Guarantees:
 * - Renders into a per-session intermediate `.tmp.mp4` staging file and atomically promotes it to
 *   `outputFile` only upon clean `onCompleted`.
 * - Registers the cancellation handle synchronously *before* posting onto the main Looper so a
 *   rapid `cancelActiveRender()` before `mainHandler.post` executes never starts orphaned encoders.
 * - Releases listeners, stops progress pollers, cancels [Transformer], and deletes intermediate
 *   `.tmp.mp4` / partial files deterministically on completion, failure, cancellation, or flow close.
 */
@OptIn(UnstableApi::class)
class Media3EngineBackend(
  private val context: Context,
  private val compiler: CompositionCompiler = CompositionCompiler(),
) : MediaEngineBackend {

  private class ActiveRenderSession(
    val sessionId: Long,
    val outputFile: File,
    val stagingFile: File,
    val onCancel: () -> Unit,
  ) {
    val terminated = AtomicBoolean(false)
    val completedCleanly = AtomicBoolean(false)

    @Volatile var transformer: Transformer? = null

    @Volatile var listener: Transformer.Listener? = null

    @Volatile var pollRunnable: Runnable? = null
  }

  private val mainHandler = Handler(Looper.getMainLooper())
  private val sessionLock = Any()
  private val sessionSeq = AtomicLong(0L)

  @Volatile
  private var activeSession: ActiveRenderSession? = null

  override fun renderTimeline(
    timeline: TimelineState,
    assets: List<MediaAsset>,
    projectRootDir: File,
    renderTarget: MediaRenderTarget,
    outputFile: File,
  ): Flow<RenderProgress> =
    callbackFlow {
      trySend(RenderProgress.Preparing)

      val compiled =
        try {
          compiler.compile(timeline, assets, projectRootDir, renderTarget)
        } catch (t: Throwable) {
          logExportFailure("Error al compilar composición para exportación", t)
          trySend(
            RenderProgress.Failed(
              message = formatThrowableErrorMessage(t, "Error al compilar la composición"),
              cause = t,
            ),
          )
          close()
          return@callbackFlow
        }
      if (compiled is CompiledCompositionResult.EmptyOrMissingMedia) {
        trySend(RenderProgress.Failed(compiled.reason))
        close()
        return@callbackFlow
      }

      val ready = compiled as CompiledCompositionResult.Ready
      val parentDir = outputFile.parentFile
      parentDir?.mkdirs()
      if (outputFile.exists()) outputFile.delete()

      val sessionId = sessionSeq.incrementAndGet()
      val stagingFile = createStagingFile(outputFile, sessionId)
      if (stagingFile.exists()) stagingFile.delete()

      val videoMimeType =
        when (renderTarget) {
          is MediaRenderTarget.Preview -> MimeTypes.VIDEO_H264
          is MediaRenderTarget.Export ->
            when (renderTarget.config.videoCodec) {
              VideoCodec.H264 -> MimeTypes.VIDEO_H264
              VideoCodec.HEVC -> MimeTypes.VIDEO_H265
            }
        }

      val audioMimeType =
        when (renderTarget) {
          is MediaRenderTarget.Preview -> MimeTypes.AUDIO_AAC
          is MediaRenderTarget.Export ->
            when (renderTarget.config.audioCodec) {
              AudioCodec.AAC -> MimeTypes.AUDIO_AAC
              AudioCodec.OPUS -> MimeTypes.AUDIO_OPUS
            }
        }

      val session =
        ActiveRenderSession(
          sessionId = sessionId,
          outputFile = outputFile,
          stagingFile = stagingFile,
          onCancel = {
            trySend(RenderProgress.Cancelled)
            close()
          },
        )
      registerNewActiveSession(session)

      mainHandler.post {
        if (session.terminated.get()) {
          cleanupSessionFiles(session, deleteOutputFile = true)
          return@post
        }

        val listener =
          object : Transformer.Listener {
            override fun onCompleted(composition: Composition, exportResult: ExportResult) {
              if (!session.terminated.compareAndSet(false, true)) return
              detachAndClearSession(session)

              val promoted = promoteStagingFile(session.stagingFile, session.outputFile)
              if (!promoted) {
                cleanupSessionFiles(session, deleteOutputFile = true)
                trySend(
                  RenderProgress.Failed(
                    message = "El archivo renderizado quedó vacío o incompleto al finalizar.",
                  ),
                )
                close()
                return
              }

              session.completedCleanly.set(true)
              trySend(RenderProgress.Running(100))
              trySend(
                RenderProgress.Completed(
                  outputFile = session.outputFile,
                  durationMs = exportResult.durationMs.coerceAtLeast(0L),
                  fileSizeBytes = session.outputFile.length(),
                ),
              )
              close()
            }

            override fun onError(
              composition: Composition,
              exportResult: ExportResult,
              exportException: ExportException,
            ) {
              if (!session.terminated.compareAndSet(false, true)) return
              detachAndClearSession(session)
              cleanupSessionFiles(session, deleteOutputFile = true)
              val formatted = formatExportErrorMessage(exportException, "Error en Media3 Transformer")
              logExportFailure("Render timeline onError: $formatted", exportException)
              trySend(
                RenderProgress.Failed(
                  message = formatted,
                  cause = exportException,
                ),
              )
              close()
            }
          }

        try {
          val transformerBuilder =
            Transformer.Builder(context)
              .setVideoMimeType(videoMimeType)
              .setAudioMimeType(audioMimeType)
              .addListener(listener)

          if (renderTarget is MediaRenderTarget.Export) {
            val encoderFactory =
              DefaultEncoderFactory.Builder(context)
                .setEnableFallback(true)
                .setRequestedVideoEncoderSettings(
                  VideoEncoderSettings.Builder()
                    .setBitrate((renderTarget.config.videoBitrateKbps * 1_000).coerceAtLeast(500_000))
                    .build(),
                )
                .build()
            transformerBuilder.setEncoderFactory(encoderFactory)
          } else {
            transformerBuilder.setEncoderFactory(
              DefaultEncoderFactory.Builder(context)
                .setEnableFallback(true)
                .build(),
            )
          }

          val transformer = transformerBuilder.build()
          session.listener = listener
          session.transformer = transformer

          if (session.terminated.get()) {
            detachAndClearSession(session)
            cleanupSessionFiles(session, deleteOutputFile = true)
            return@post
          }

          transformer.start(ready.composition, stagingFile.absolutePath)

          val progressHolder = ProgressHolder()
          val poller =
            object : Runnable {
              override fun run() {
                if (session.terminated.get()) return
                val state =
                  runCatching { session.transformer?.getProgress(progressHolder) }
                    .getOrNull() ?: Transformer.PROGRESS_STATE_NOT_STARTED
                if (state == Transformer.PROGRESS_STATE_AVAILABLE) {
                  trySend(RenderProgress.Running(progressHolder.progress.coerceIn(0, 99)))
                }
                if (state != Transformer.PROGRESS_STATE_NOT_STARTED && !session.terminated.get()) {
                  mainHandler.postDelayed(this, PROGRESS_POLL_INTERVAL_MS)
                }
              }
            }
          session.pollRunnable = poller
          mainHandler.postDelayed(poller, PROGRESS_POLL_INTERVAL_MS)
        } catch (t: Throwable) {
          if (session.terminated.compareAndSet(false, true)) {
            detachAndClearSession(session)
            cleanupSessionFiles(session, deleteOutputFile = true)
            val formatted = formatThrowableErrorMessage(t, "No se pudo iniciar Media3 Transformer")
            logExportFailure("Render timeline start failed: $formatted", t)
            trySend(
              RenderProgress.Failed(
                message = formatted,
                cause = t,
              ),
            )
            close()
          }
        }
      }

      awaitClose {
        abortSession(session, notifyCancel = false)
      }
    }

  override fun transcodeProxy(
    sourceFile: File,
    proxyOutputFile: File,
    targetHeight: Int,
  ): Flow<RenderProgress> =
    callbackFlow {
      trySend(RenderProgress.Preparing)
      proxyOutputFile.parentFile?.mkdirs()
      if (proxyOutputFile.exists()) proxyOutputFile.delete()

      val sessionId = sessionSeq.incrementAndGet()
      val stagingFile = createStagingFile(proxyOutputFile, sessionId)
      if (stagingFile.exists()) stagingFile.delete()

      val safeProxyHeight = KeyframeMedia3Effects.alignEvenDimension(targetHeight, minSize = 144)
      val editedItem =
        EditedMediaItem.Builder(MediaItem.fromUri(sourceFile.toURI().toString()))
          .setEffects(
            Effects(
              emptyList(),
              listOf(Presentation.createForHeight(safeProxyHeight)),
            ),
          )
          .build()

      val session =
        ActiveRenderSession(
          sessionId = sessionId,
          outputFile = proxyOutputFile,
          stagingFile = stagingFile,
          onCancel = {
            trySend(RenderProgress.Cancelled)
            close()
          },
        )
      registerNewActiveSession(session)

      mainHandler.post {
        if (session.terminated.get()) {
          cleanupSessionFiles(session, deleteOutputFile = true)
          return@post
        }

        val listener =
          object : Transformer.Listener {
            override fun onCompleted(composition: Composition, exportResult: ExportResult) {
              if (!session.terminated.compareAndSet(false, true)) return
              detachAndClearSession(session)

              val promoted = promoteStagingFile(session.stagingFile, session.outputFile)
              if (!promoted) {
                cleanupSessionFiles(session, deleteOutputFile = true)
                trySend(RenderProgress.Failed("El archivo proxy generado quedó vacío."))
                close()
                return
              }

              session.completedCleanly.set(true)
              trySend(RenderProgress.Running(100))
              trySend(
                RenderProgress.Completed(
                  outputFile = session.outputFile,
                  durationMs = exportResult.durationMs.coerceAtLeast(0L),
                  fileSizeBytes = session.outputFile.length(),
                ),
              )
              close()
            }

            override fun onError(
              composition: Composition,
              exportResult: ExportResult,
              exportException: ExportException,
            ) {
              if (!session.terminated.compareAndSet(false, true)) return
              detachAndClearSession(session)
              cleanupSessionFiles(session, deleteOutputFile = true)
              val formatted = formatExportErrorMessage(exportException, "Error al generar proxy")
              logExportFailure("Transcode proxy onError: $formatted", exportException)
              trySend(
                RenderProgress.Failed(
                  message = formatted,
                  cause = exportException,
                ),
              )
              close()
            }
          }

        try {
          val transformer =
            Transformer.Builder(context)
              .setVideoMimeType(MimeTypes.VIDEO_H264)
              .setAudioMimeType(MimeTypes.AUDIO_AAC)
              .setEncoderFactory(
                DefaultEncoderFactory.Builder(context)
                  .setEnableFallback(true)
                  .build(),
              )
              .addListener(listener)
              .build()
          session.listener = listener
          session.transformer = transformer

          if (session.terminated.get()) {
            detachAndClearSession(session)
            cleanupSessionFiles(session, deleteOutputFile = true)
            return@post
          }

          transformer.start(editedItem, stagingFile.absolutePath)

          val progressHolder = ProgressHolder()
          val poller =
            object : Runnable {
              override fun run() {
                if (session.terminated.get()) return
                val state =
                  runCatching { session.transformer?.getProgress(progressHolder) }
                    .getOrNull() ?: Transformer.PROGRESS_STATE_NOT_STARTED
                if (state == Transformer.PROGRESS_STATE_AVAILABLE) {
                  trySend(RenderProgress.Running(progressHolder.progress.coerceIn(0, 99)))
                }
                if (state != Transformer.PROGRESS_STATE_NOT_STARTED && !session.terminated.get()) {
                  mainHandler.postDelayed(this, PROGRESS_POLL_INTERVAL_MS)
                }
              }
            }
          session.pollRunnable = poller
          mainHandler.postDelayed(poller, PROGRESS_POLL_INTERVAL_MS)
        } catch (t: Throwable) {
          if (session.terminated.compareAndSet(false, true)) {
            detachAndClearSession(session)
            cleanupSessionFiles(session, deleteOutputFile = true)
            val formatted = formatThrowableErrorMessage(t, "No se pudo iniciar generación de proxy")
            logExportFailure("Transcode proxy start failed: $formatted", t)
            trySend(
              RenderProgress.Failed(
                message = formatted,
                cause = t,
              ),
            )
            close()
          }
        }
      }

      awaitClose {
        abortSession(session, notifyCancel = false)
      }
    }

  override fun cancelActiveRender() {
    val current = synchronized(sessionLock) { activeSession }
    if (current != null) {
      abortSession(current, notifyCancel = true)
    }
  }

  private fun registerNewActiveSession(newSession: ActiveRenderSession) {
    val previous: ActiveRenderSession?
    synchronized(sessionLock) {
      previous = activeSession
      activeSession = newSession
    }
    if (previous != null && previous !== newSession) {
      abortSession(previous, notifyCancel = true)
    }
  }

  private fun abortSession(
    session: ActiveRenderSession,
    notifyCancel: Boolean,
  ) {
    if (!session.terminated.compareAndSet(false, true)) {
      if (!session.completedCleanly.get()) {
        cleanupSessionFiles(session, deleteOutputFile = true)
      }
      return
    }

    val releaseBlock = {
      detachAndClearSession(session)
      runCatching { session.transformer?.cancel() }
      session.transformer = null
      cleanupSessionFiles(session, deleteOutputFile = true)
    }

    if (Looper.myLooper() == Looper.getMainLooper()) {
      releaseBlock()
    } else {
      mainHandler.post(releaseBlock)
    }

    if (notifyCancel) {
      session.onCancel()
    }
  }

  private fun detachAndClearSession(session: ActiveRenderSession) {
    session.pollRunnable?.let { mainHandler.removeCallbacks(it) }
    session.pollRunnable = null
    val transformer = session.transformer
    val listener = session.listener
    if (transformer != null && listener != null) {
      runCatching { transformer.removeListener(listener) }
    }
    session.listener = null
    synchronized(sessionLock) {
      if (activeSession === session) {
        activeSession = null
      }
    }
  }

  private fun createStagingFile(outputFile: File, sessionId: Long): File {
    val parent = outputFile.parentFile ?: File(".")
    return File(parent, ".${outputFile.nameWithoutExtension}_s${sessionId}${STAGING_TEMP_SUFFIX}")
  }

  private fun promoteStagingFile(stagingFile: File, outputFile: File): Boolean {
    if (!stagingFile.exists() || stagingFile.length() <= 0L) return false
    outputFile.parentFile?.mkdirs()
    if (outputFile.exists() && !outputFile.delete()) {
      return false
    }
    if (stagingFile.renameTo(outputFile)) {
      return outputFile.exists() && outputFile.length() > 0L
    }
    return runCatching {
      stagingFile.inputStream().use { input ->
        outputFile.outputStream().use { output ->
          input.copyTo(output)
        }
      }
      stagingFile.delete()
      outputFile.exists() && outputFile.length() > 0L
    }.getOrElse {
      if (outputFile.exists()) outputFile.delete()
      false
    }
  }

  private fun cleanupSessionFiles(
    session: ActiveRenderSession,
    deleteOutputFile: Boolean,
  ) {
    runCatching {
      if (session.stagingFile.exists()) session.stagingFile.delete()
    }
    if (deleteOutputFile) {
      runCatching {
        if (session.outputFile.exists()) session.outputFile.delete()
      }
    }
  }

  companion object {
    private const val TAG = "Media3EngineBackend"
    private const val PROGRESS_POLL_INTERVAL_MS = 200L
    private const val MAX_CAUSE_DEPTH = 10
    const val STAGING_TEMP_SUFFIX = ".tmp.mp4"

    private val UNSET_TOKEN_REGEX = Regex("(?i)(?:,\\s*)?@UNSET\\b")
    private val GENERIC_VFP_MSG_REGEX = Regex("(?i)^video frame processing error$")

    private fun cleanDiagnosticMessage(raw: String?): String? {
      if (raw.isNullOrBlank()) return null
      val stripped =
        raw
          .replace(UNSET_TOKEN_REGEX, "")
          .replace(Regex("\\s{2,}"), " ")
          .trim()
          .trimEnd(':', '·', '-', ',')
          .trim()
      return stripped.takeIf { it.isNotBlank() && !it.equals("null", ignoreCase = true) }
    }

    private fun collectCauseNodes(root: Throwable): List<Throwable> {
      val visited = Collections.newSetFromMap(IdentityHashMap<Throwable, Boolean>())
      val nodes = mutableListOf<Throwable>()
      var current: Throwable? = root
      var depth = 0
      while (current != null && depth < MAX_CAUSE_DEPTH && visited.add(current)) {
        nodes += current
        val nextCause = current.cause
        if (nextCause != null) {
          current = nextCause
        } else {
          val suppressed = current.suppressed.firstOrNull { !visited.contains(it) }
          current = suppressed
        }
        depth++
      }
      return nodes
    }

    private fun describeSingleThrowable(
      throwable: Throwable,
      includeGenericVfpWrapperMsg: Boolean,
    ): String? {
      val typeName =
        throwable.javaClass.simpleName.ifBlank {
          throwable.javaClass.name.substringAfterLast('.')
        }
      val ptsSuffix =
        if (throwable is VideoFrameProcessingException &&
          throwable.presentationTimeUs != C.TIME_UNSET &&
          throwable.presentationTimeUs >= 0L
        ) {
          "@${throwable.presentationTimeUs / 1_000L}ms"
        } else {
          ""
        }
      val cleanedMsg =
        cleanDiagnosticMessage(throwable.localizedMessage ?: throwable.message)?.let { msg ->
          if (!includeGenericVfpWrapperMsg &&
            throwable is VideoFrameProcessingException &&
            GENERIC_VFP_MSG_REGEX.matches(msg)
          ) {
            null
          } else {
            msg
          }
        }
      val codecInfo =
        if (throwable is MediaCodec.CodecException) {
          cleanDiagnosticMessage(throwable.diagnosticInfo)?.takeIf { info ->
            cleanedMsg == null || !cleanedMsg.contains(info)
          }
        } else {
          null
        }
      val detailParts = listOfNotNull(cleanedMsg, codecInfo)
      return if (detailParts.isNotEmpty()) {
        "$typeName$ptsSuffix: ${detailParts.joinToString(" | ")}"
      } else {
        null
      }
    }

    internal fun extractRootCauseSummary(root: Throwable): String? {
      val chain = collectCauseNodes(root)
      val causeChain = if (chain.size > 1) chain.drop(1) else emptyList()
      if (causeChain.isEmpty()) return null

      val descriptions = mutableListOf<String>()
      for (index in causeChain.indices.reversed()) {
        val node = causeChain[index]
        val isDeepest = index == causeChain.lastIndex
        val desc = describeSingleThrowable(node, includeGenericVfpWrapperMsg = isDeepest)
        if (desc != null) {
          descriptions += desc
        } else if (isDeepest) {
          val typeName = node.javaClass.simpleName.ifBlank { node.javaClass.name.substringAfterLast('.') }
          val ptsSuffix =
            if (node is VideoFrameProcessingException &&
              node.presentationTimeUs != C.TIME_UNSET &&
              node.presentationTimeUs >= 0L
            ) {
              "@${node.presentationTimeUs / 1_000L}ms"
            } else {
              ""
            }
          descriptions +=
            if (node is VideoFrameProcessingException) {
              "$typeName$ptsSuffix (sin detalle interno en VideoFrameProcessor)"
            } else {
              "$typeName$ptsSuffix"
            }
        }
      }

      return descriptions.distinct().takeIf { it.isNotEmpty() }?.joinToString(" <- ")
    }

    internal fun formatThrowableErrorMessage(
      throwable: Throwable,
      fallbackMessage: String,
    ): String {
      if (throwable is ExportException) {
        return formatExportErrorMessage(throwable, fallbackMessage)
      }
      val base =
        cleanDiagnosticMessage(throwable.localizedMessage ?: throwable.message)
          ?: throwable.javaClass.simpleName.ifBlank { fallbackMessage }
      val causeSummary = extractRootCauseSummary(throwable)
      return buildString {
        append(base)
        if (causeSummary != null) {
          append(" · Causa: ")
          append(causeSummary)
        }
      }
    }

    internal fun formatExportErrorMessage(
      exportException: ExportException,
      fallbackMessage: String,
    ): String {
      val base =
        cleanDiagnosticMessage(exportException.localizedMessage ?: exportException.message)
          ?: fallbackMessage
      val codeName = exportException.errorCodeName.takeIf { it.isNotBlank() } ?: "UNKNOWN_ERROR"
      val code = exportException.errorCode
      val causeSummary = extractRootCauseSummary(exportException)
      return buildString {
        append(base)
        append(" [")
        append(codeName)
        append(" / ")
        append(code)
        append(']')
        if (causeSummary != null) {
          append(" · Causa: ")
          append(causeSummary)
        }
      }
    }

    internal fun formatDiagnosticLogTrace(
      summary: String,
      throwable: Throwable,
    ): String {
      val nodes = collectCauseNodes(throwable)
      return buildString {
        append(summary)
        if (throwable is ExportException) {
          append(" | errorCodeName=").append(throwable.errorCodeName)
          append(" | errorCode=").append(throwable.errorCode)
        }
        append(" | causeChain=[")
        nodes.forEachIndexed { idx, node ->
          if (idx > 0) append(" -> ")
          val name = node.javaClass.simpleName.ifBlank { node.javaClass.name }
          append(name)
          if (node is VideoFrameProcessingException) {
            append("(ptsUs=").append(node.presentationTimeUs).append(')')
          }
          val msg = node.message?.trim()
          if (!msg.isNullOrBlank()) {
            append(": ").append(msg)
          }
        }
        append(']')
      }
    }

    private fun logExportFailure(summary: String, throwable: Throwable) {
      val trace = formatDiagnosticLogTrace(summary, throwable)
      runCatching { Log.e(TAG, trace, throwable) }
    }
  }
}

