/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.util.concurrent.CompletableFuture;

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

    /** Clears queued audio without assuming that already submitted native captures are cancelled. */
    CompletableFuture<Void> clearQueue();

    /** Waits for the current submission generation and returns its playout cursor. */
    CompletableFuture<PlaybackFinishedEvent> waitForPlayout();

    @Override
    void close();
}
