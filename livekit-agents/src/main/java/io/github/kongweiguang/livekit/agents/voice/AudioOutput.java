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
     * Flushes delayed resampler samples and a final partial frame. Outputs without buffered
     * conversion state can retain this no-op default.
     */
    default CompletableFuture<Void> flush() {
        return CompletableFuture.completedFuture(null);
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

    /**
     * Registers for playhead snapshots. The callback must be non-blocking and thread-safe; the
     * returned registration removes it and is safe to close repeatedly.
     */
    default AutoCloseable onPlayhead(Consumer<Duration> listener) {
        Objects.requireNonNull(listener, "listener");
        return () -> { };
    }

    @Override
    void close();
}
