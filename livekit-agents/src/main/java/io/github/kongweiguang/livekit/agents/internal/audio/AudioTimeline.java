/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.audio;

import java.time.Duration;
import java.util.Objects;

/**
 * Monotonic media sample timeline supporting exact sample-to-duration conversion and epoch tracking
 * across audio format switches.
 *
 * <p>Callers synchronize externally when sharing across threads. Sample indices increase
 * monotonically across format changes; each format change increments {@code epoch} and anchors
 * elapsed-time calculation for subsequent samples to the new sample rate.
 */
public final class AudioTimeline {
    public static final int DEFAULT_SAMPLE_RATE = 16_000;

    private int sampleRate;
    private long sampleIndex;
    private long epoch;
    private long epochStartSample;
    private Duration epochStartDuration = Duration.ZERO;

    public AudioTimeline() {
        this(DEFAULT_SAMPLE_RATE);
    }

    public AudioTimeline(int sampleRate) {
        this.sampleRate = requirePositiveSampleRate(sampleRate);
    }

    /** Advances the monotonic sample counter by {@code samples} and returns the updated index. */
    public long advance(long samples) {
        if (samples < 0) {
            throw new IllegalArgumentException("samples must not be negative: " + samples);
        }
        sampleIndex = Math.addExact(sampleIndex, samples);
        return sampleIndex;
    }

    /**
     * Switches the active timeline sample rate and increments {@code epoch} if the rate changed.
     *
     * @return the current epoch after applying the format update
     */
    public long onFormatChanged(int newSampleRate) {
        requirePositiveSampleRate(newSampleRate);
        if (newSampleRate == sampleRate) {
            return epoch;
        }
        epochStartDuration = toDuration(sampleIndex);
        epochStartSample = sampleIndex;
        sampleRate = newSampleRate;
        epoch++;
        return epoch;
    }

    /** Explicitly advances {@code epoch} when upstream media continuity breaks. */
    public long incrementEpoch() {
        epochStartDuration = toDuration(sampleIndex);
        epochStartSample = sampleIndex;
        epoch++;
        return epoch;
    }

    /** Synchronizes timeline epoch with an upstream format normalizer epoch. */
    public void syncEpoch(long targetEpoch) {
        if (targetEpoch < epoch) {
            throw new IllegalArgumentException(
                    "epoch cannot move backwards: " + targetEpoch + " < " + epoch);
        }
        if (targetEpoch > epoch) {
            epochStartDuration = toDuration(sampleIndex);
            epochStartSample = sampleIndex;
            epoch = targetEpoch;
        }
    }

    public int sampleRate() {
        return sampleRate;
    }

    public long sampleIndex() {
        return sampleIndex;
    }

    public long epoch() {
        return epoch;
    }

    /** Returns the cumulative media duration up to the current {@link #sampleIndex()}. */
    public Duration elapsed() {
        return toDuration(sampleIndex);
    }

    /** Converts a sample index to a cumulative {@link Duration} anchored at the active epoch. */
    public Duration toDuration(long targetSampleIndex) {
        if (targetSampleIndex < 0) {
            throw new IllegalArgumentException(
                    "targetSampleIndex must not be negative: " + targetSampleIndex);
        }
        if (targetSampleIndex < epochStartSample) {
            return toDuration(targetSampleIndex, sampleRate);
        }
        long delta = targetSampleIndex - epochStartSample;
        return epochStartDuration.plus(toDuration(delta, sampleRate));
    }

    /** Converts a non-negative duration at {@link #sampleRate()} to sample count. */
    public long toSampleCount(Duration duration) {
        return toSamples(duration, sampleRate);
    }

    /** Converts {@code samples} at {@code sampleRate} Hz to an exact {@link Duration}. */
    public static Duration toDuration(long samples, int sampleRate) {
        if (samples < 0) {
            throw new IllegalArgumentException("samples must not be negative: " + samples);
        }
        requirePositiveSampleRate(sampleRate);
        if (samples == 0) {
            return Duration.ZERO;
        }
        long seconds = samples / sampleRate;
        long remainder = samples % sampleRate;
        long nanos = (remainder * 1_000_000_000L) / sampleRate;
        return Duration.ofSeconds(seconds, nanos);
    }

    /** Converts a non-negative {@link Duration} at {@code sampleRate} Hz to a sample count. */
    public static long toSamples(Duration duration, int sampleRate) {
        Objects.requireNonNull(duration, "duration");
        if (duration.isNegative()) {
            throw new IllegalArgumentException("duration must not be negative");
        }
        requirePositiveSampleRate(sampleRate);
        if (duration.isZero()) {
            return 0L;
        }
        long secondsSamples = Math.multiplyExact(duration.getSeconds(), (long) sampleRate);
        long nanoSamples = ((long) duration.getNano() * sampleRate + 500_000_000L) / 1_000_000_000L;
        return Math.addExact(secondsSamples, nanoSamples);
    }

    private static int requirePositiveSampleRate(int sampleRate) {
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive: " + sampleRate);
        }
        return sampleRate;
    }
}
