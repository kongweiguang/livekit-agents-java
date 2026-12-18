/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.speech;

import java.time.Duration;
import java.util.Objects;

/**
 * Authoritative terminal playback outcome materialized from actual audio progress before any
 * non-critical caption I/O runs.
 *
 * <p>History commit relies solely on this record so caption transport failures or timeouts cannot
 * discard committed assistant text.
 */
public record PlaybackResult(
        String committedText,
        Duration playedDuration,
        long playedSamples,
        boolean interrupted,
        boolean normalCompletion) {

    public PlaybackResult {
        Objects.requireNonNull(committedText, "committedText");
        Objects.requireNonNull(playedDuration, "playedDuration");
        if (playedDuration.isNegative()) {
            throw new IllegalArgumentException("playedDuration must not be negative");
        }
        if (playedSamples < 0) {
            throw new IllegalArgumentException("playedSamples must not be negative");
        }
        if (interrupted && normalCompletion) {
            throw new IllegalArgumentException(
                    "interrupted and normalCompletion cannot both be true");
        }
    }

    /** Creates a normally completed playback result. */
    public static PlaybackResult completed(
            String committedText, Duration playedDuration, long playedSamples) {
        return new PlaybackResult(committedText, playedDuration, playedSamples, false, true);
    }

    /** Creates an interrupted playback result truncated at the observed playhead. */
    public static PlaybackResult interrupted(
            String committedText, Duration playedDuration, long playedSamples) {
        return new PlaybackResult(committedText, playedDuration, playedSamples, true, false);
    }
}
