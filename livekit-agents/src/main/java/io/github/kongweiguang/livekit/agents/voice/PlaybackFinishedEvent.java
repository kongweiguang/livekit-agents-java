/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

import java.time.Duration;
import java.util.Objects;

/**
 * Playout cursor for submissions accepted since the last queue clear.
 *
 * <p>{@code playedSamples} is measured per channel. {@code interrupted} tells the transcript
 * synchronizer that a clear crossed this wait, so only the actually played prefix may be committed.
 */
public record PlaybackFinishedEvent(
        long playedSamples, Duration playoutDuration, boolean interrupted) {
    public PlaybackFinishedEvent {
        if (playedSamples < 0) {
            throw new IllegalArgumentException("playedSamples must not be negative");
        }
        Objects.requireNonNull(playoutDuration, "playoutDuration");
        if (playoutDuration.isNegative()) {
            throw new IllegalArgumentException("playoutDuration must not be negative");
        }
    }

    /** Returns the played position used by transcript synchronization. */
    public Duration playedDuration() {
        return playoutDuration;
    }
}
