/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/**
 * Sole owner of an audio output queue.
 *
 * <p>Only the output owner may call these methods. Capture completion means native submission has
 * settled, not that audio was heard; {@link #waitForPlayout()} supplies the playout cursor used for
 * interruption barriers and transcript truncation.
 */
public interface AudioOutput extends AutoCloseable {
    int sampleRate();

    int numChannels();

    CompletableFuture<Void> captureFrame(AudioFrame frame);

    /**
     * Outcome delivered when an audio output source recovery transaction or terminal output failure
     * completes. {@code epoch} identifies the monotonic output-source epoch so schedulers can
     * reconcile recovery arriving before or after execution finalization.
     */
    record RecoveryOutcome(long epoch, boolean recovered, Throwable cause) {
        public RecoveryOutcome(boolean recovered, Throwable cause) {
            this(0L, recovered, cause);
        }
    }

    /**
     * Returns the current monotonic output-source epoch so schedulers can ignore stale barrier
     * failures belonging to an already recovered output source.
     */
    default long currentOutputEpoch() {
        return 0L;
    }

    /**
     * Flushes delayed resampler samples and a final partial frame. Outputs without buffered
     * conversion state can retain this no-op default.
     */
    default CompletableFuture<Void> flush() {
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Generation-fenced {@link #flush()} that rejects revoked speech generations instead of
     * leaking trailing samples into a replacement segment.
     *
     * <p>The default implementation delegates directly to {@link #flush()}. Custom outputs without
     * native generation fencing rely on the runtime's generation gate wrapper
     * ({@code PipelineEngine} / {@code SpeechRun}) to block post-clear flushes.
     */
    default CompletableFuture<Void> flush(long generation) {
        return flush();
    }

    /**
     * Generation-fenced {@link #captureFrame(AudioFrame)} that rejects revoked speech generations
     * at admission and execution so interrupted producers cannot emit post-clear audio.
     *
     * <p>The default implementation delegates directly to {@link #captureFrame(AudioFrame)}. Custom
     * outputs without native generation fencing rely on the runtime's generation gate wrapper
     * ({@code PipelineEngine} / {@code SpeechRun}) to serialize admission against revocation and
     * clear.
     */
    default CompletableFuture<Void> captureFrame(AudioFrame frame, long generation) {
        return captureFrame(frame);
    }

    /** Clears queued audio without assuming that already submitted native captures are cancelled. */
    CompletableFuture<Void> clearQueue();

    /**
     * Snapshots the old playhead, clears the old generation, and resolves only after obsolete
     * native submissions have settled and any required secondary clear has completed.
     *
     * <p>The playout waiter is registered before the clear so its cursor belongs to the old
     * generation. Native output owners with independent waiter/clear races should override this
     * method with one atomic owner command.
     */
    default CompletableFuture<PlaybackFinishedEvent> clearBufferAndWait() {
        CompletableFuture<PlaybackFinishedEvent> oldPlayout = waitForPlayout();
        return clearQueue().thenCompose(ignored -> oldPlayout);
    }

    /** Waits for the current submission generation and returns its playout cursor. */
    CompletableFuture<PlaybackFinishedEvent> waitForPlayout();

    /**
     * Marks the start of a new logical speech segment so playhead and segment sample accounting
     * reset to zero. Outputs without explicit segment tracking can retain this no-op default.
     */
    default void beginSegment() {
    }

    /**
     * Marks the start of a new logical speech segment and returns its monotonic generation token
     * for fenced {@link #captureFrame(AudioFrame, long)} and {@link #flush(long)} submissions.
     *
     * <p>The default implementation delegates to {@link #beginSegment()} and returns {@code 0L}.
     * Custom outputs without native generation fencing rely on the runtime's generation gate
     * wrapper ({@code PipelineEngine} / {@code SpeechRun}) for fencing.
     */
    default long beginSegmentGeneration() {
        beginSegment();
        return 0L;
    }

    /** Returns whether this output supports non-destructive pause and zero-duplicate resume. */
    default boolean supportsPauseResume() {
        return false;
    }

    /**
     * Pauses playout non-destructively and returns the playhead reached before pausing. Outputs
     * without pause/resume support fall back to {@link #clearBufferAndWait()}.
     */
    default CompletableFuture<PlaybackFinishedEvent> pausePlayout() {
        return clearBufferAndWait();
    }

    /** Resumes playout from the paused sample offset when {@link #supportsPauseResume()} is true. */
    default CompletableFuture<Void> resumePlayout() {
        return CompletableFuture.completedFuture(null);
    }

    /** Returns whether this output can report monotonic playhead progress during streaming. */
    default boolean supportsPlayheadReporting() {
        return true;
    }

    /** Returns the current generation's monotonic estimated played position. */
    default Duration playedDuration() {
        return Duration.ZERO;
    }

    /** Returns an estimate of unplayed queued and in-flight audio duration for the current segment. */
    default Duration queuedDuration() {
        return Duration.ZERO;
    }

    /**
     * Registers for playhead snapshots. The callback must be non-blocking and thread-safe; the
     * returned registration removes it and is safe to close repeatedly.
     */
    default AutoCloseable onPlayhead(Consumer<Duration> listener) {
        Objects.requireNonNull(listener, "listener");
        return () -> { };
    }

    /**
     * Registers for source recovery outcomes so schedulers can lift or finalize output fences.
     * The listener must be non-blocking and thread-safe; closing removes it idempotently.
     */
    default AutoCloseable onRecoveryOutcome(Consumer<RecoveryOutcome> listener) {
        Objects.requireNonNull(listener, "listener");
        return () -> { };
    }

    @Override
    void close();
}
