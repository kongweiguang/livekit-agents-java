/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.speech;

import java.time.Duration;

/**
 * Immutable sample-coordinate descriptor for one speech output segment.
 *
 * <p>All sample counts are per-channel. Translating a monotonic output-lifetime playhead through
 * {@link #relativePlayedSamples(long)} keeps every segment cursor strictly bounded to {@code [0,
 * submittedSamples]} so prior segments never leak into subsequent turns.
 */
public record PlaybackSegment(long segmentId, long startGlobalSample, long submittedSamples) {

    public PlaybackSegment {
        if (segmentId < 0) {
            throw new IllegalArgumentException("segmentId must not be negative");
        }
        if (startGlobalSample < 0) {
            throw new IllegalArgumentException("startGlobalSample must not be negative");
        }
        if (submittedSamples < 0) {
            throw new IllegalArgumentException("submittedSamples must not be negative");
        }
    }

    /** Returns an updated segment snapshot after accepting additional per-channel samples. */
    public PlaybackSegment withAdditionalSamples(long deltaSamples) {
        if (deltaSamples < 0) {
            throw new IllegalArgumentException("deltaSamples must not be negative");
        }
        if (deltaSamples == 0) {
            return this;
        }
        return new PlaybackSegment(
                segmentId, startGlobalSample, Math.addExact(submittedSamples, deltaSamples));
    }

    /** Maps a monotonic global playhead to this segment's clamped relative sample offset. */
    public long relativePlayedSamples(long globalPlayedSamples) {
        long relative = globalPlayedSamples - startGlobalSample;
        if (relative <= 0L) {
            return 0L;
        }
        return Math.min(relative, submittedSamples);
    }

    /** Converts {@link #relativePlayedSamples(long)} to a {@link Duration} at {@code sampleRate}. */
    public Duration relativePlayedDuration(long globalPlayedSamples, int sampleRate) {
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive");
        }
        long samples = relativePlayedSamples(globalPlayedSamples);
        long seconds = samples / sampleRate;
        long remainder = samples % sampleRate;
        long nanos = (remainder * 1_000_000_000L) / sampleRate;
        return Duration.ofSeconds(seconds, nanos);
    }
}
