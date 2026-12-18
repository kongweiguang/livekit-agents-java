/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.audio;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.Objects;

/**
 * Immutable slice of canonical audio anchored to monotonic sample coordinates and a format epoch.
 */
public record AudioSegment(
        long startSample, long endSample, int sampleRate, long epoch, AudioFrame audio) {

    /** Validates non-negative monotonic range bounds and matching sample rate metadata. */
    public AudioSegment {
        if (startSample < 0) {
            throw new IllegalArgumentException("startSample must not be negative: " + startSample);
        }
        if (endSample < startSample) {
            throw new IllegalArgumentException(
                    "endSample (" + endSample + ") must not be less than startSample (" + startSample + ")");
        }
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive: " + sampleRate);
        }
        if (epoch < 0) {
            throw new IllegalArgumentException("epoch must not be negative: " + epoch);
        }
        Objects.requireNonNull(audio, "audio");
        if (audio.sampleRate() != sampleRate) {
            throw new IllegalArgumentException(
                    "audio sampleRate " + audio.sampleRate() + " does not match segment sampleRate " + sampleRate);
        }
    }

    public long sampleCount() {
        return endSample - startSample;
    }

    public Duration duration() {
        return AudioTimeline.toDuration(sampleCount(), sampleRate);
    }

    public boolean isEmpty() {
        return startSample == endSample || audio.samplesPerChannel() == 0;
    }
}
