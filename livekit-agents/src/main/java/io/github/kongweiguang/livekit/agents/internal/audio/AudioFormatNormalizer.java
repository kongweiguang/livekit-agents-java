/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.audio;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.util.Arrays;
import java.util.Objects;

/**
 * Normalizes multi-channel and variable-sample-rate {@link AudioFrame}s to canonical mono PCM16
 * (default 16 kHz).
 *
 * <p>When input sample rate changes mid-stream, the internal linear resampler is rebuilt and {@link
 * #epoch()} is incremented so downstream consumers can fence segments across discontinuities.
 */
public final class AudioFormatNormalizer {
    public static final int DEFAULT_TARGET_SAMPLE_RATE = AudioTimeline.DEFAULT_SAMPLE_RATE;
    private static final double EPSILON = 1e-12;

    private final int targetSampleRate;

    private int inputSampleRate;
    private int inputChannels;
    private long epoch;

    private float[] pending = new float[512];
    private int pendingHead;
    private int pendingSize;
    private double position;
    private double step = 1.0;

    public AudioFormatNormalizer() {
        this(DEFAULT_TARGET_SAMPLE_RATE);
    }

    public AudioFormatNormalizer(int targetSampleRate) {
        if (targetSampleRate <= 0) {
            throw new IllegalArgumentException(
                    "targetSampleRate must be positive: " + targetSampleRate);
        }
        this.targetSampleRate = targetSampleRate;
    }

    /**
     * Converts {@code frame} into canonical mono PCM16 at {@link #targetSampleRate()}.
     *
     * <p>Mono frames already at the target rate are returned as-is with zero copy. Format switches
     * rebuild the resampler and bump {@link #epoch()}.
     */
    public AudioFrame normalize(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        int rate = frame.sampleRate();
        int channels = frame.numChannels();

        if (inputSampleRate == 0) {
            inputSampleRate = rate;
            inputChannels = channels;
            rebuildResampler(rate);
        } else if (inputSampleRate != rate) {
            inputSampleRate = rate;
            inputChannels = channels;
            epoch++;
            rebuildResampler(rate);
        } else if (inputChannels != channels) {
            inputChannels = channels;
        }

        if (frame.samplesPerChannel() == 0) {
            return AudioFrame.create(targetSampleRate, 1, 0);
        }
        if (rate == targetSampleRate && channels == 1) {
            return frame;
        }
        if (rate == targetSampleRate) {
            return AudioFrame.fromPcm16(downmixToPcm16(frame), targetSampleRate, 1);
        }
        return resample(frame);
    }

    /** Emits any remaining single fractional tail sample from the resampler and clears state. */
    public AudioFrame flush() {
        if (pendingSize == 0) {
            position = 0.0;
            return AudioFrame.create(targetSampleRate, 1, 0);
        }
        int index = (int) Math.floor(position);
        AudioFrame tail;
        if (index >= 0 && index < pendingSize) {
            short sample = clampToPcm16(Math.round(pending[pendingHead + index]));
            tail = AudioFrame.fromPcm16(new short[] {sample}, targetSampleRate, 1);
        } else {
            tail = AudioFrame.create(targetSampleRate, 1, 0);
        }
        pendingHead = 0;
        pendingSize = 0;
        position = 0.0;
        return tail;
    }

    /** Resets input format tracking, resampler state, and epoch back to zero. */
    public void reset() {
        inputSampleRate = 0;
        inputChannels = 0;
        epoch = 0L;
        rebuildResampler(targetSampleRate);
    }

    public int targetSampleRate() {
        return targetSampleRate;
    }

    public int inputSampleRate() {
        return inputSampleRate;
    }

    public int inputChannels() {
        return inputChannels;
    }

    public long epoch() {
        return epoch;
    }

    private void rebuildResampler(int rate) {
        pendingHead = 0;
        pendingSize = 0;
        position = 0.0;
        step = rate / (double) targetSampleRate;
    }

    private AudioFrame resample(AudioFrame frame) {
        short[] pcm = frame.pcm16();
        int channels = frame.numChannels();
        int samplesPerChannel = frame.samplesPerChannel();

        ensurePendingTail(samplesPerChannel);
        int writeStart = pendingHead + pendingSize;
        if (channels == 1) {
            for (int i = 0; i < samplesPerChannel; i++) {
                pending[writeStart + i] = pcm[i];
            }
        } else {
            for (int i = 0; i < samplesPerChannel; i++) {
                long sum = 0;
                int base = i * channels;
                for (int ch = 0; ch < channels; ch++) {
                    sum += pcm[base + ch];
                }
                pending[writeStart + i] = sum / (float) channels;
            }
        }
        pendingSize += samplesPerChannel;

        int estimatedOut = Math.max(1, (int) Math.ceil(pendingSize / step) + 1);
        short[] out = new short[estimatedOut];
        int outCount = 0;
        while (true) {
            int index = (int) Math.floor(position);
            if (index >= pendingSize) {
                break;
            }
            double fraction = position - index;
            double value;
            if (fraction <= EPSILON) {
                value = pending[pendingHead + index];
            } else {
                if (index + 1 >= pendingSize) {
                    break;
                }
                float current = pending[pendingHead + index];
                float next = pending[pendingHead + index + 1];
                value = current + (next - current) * fraction;
            }
            if (outCount == out.length) {
                out = Arrays.copyOf(out, out.length * 2);
            }
            out[outCount++] = clampToPcm16(Math.round(value));
            position += step;
        }

        int consumed = Math.min((int) Math.floor(position), pendingSize);
        if (consumed > 0) {
            pendingHead += consumed;
            pendingSize -= consumed;
            position -= consumed;
        }
        if (pendingSize == 0) {
            pendingHead = 0;
        }

        if (outCount == 0) {
            return AudioFrame.create(targetSampleRate, 1, 0);
        }
        short[] trimmed = outCount == out.length ? out : Arrays.copyOf(out, outCount);
        return AudioFrame.fromPcm16(trimmed, targetSampleRate, 1);
    }

    private void ensurePendingTail(int additional) {
        if (pending.length - (pendingHead + pendingSize) >= additional) {
            return;
        }
        if (pendingHead > 0 && pendingSize + additional <= pending.length) {
            System.arraycopy(pending, pendingHead, pending, 0, pendingSize);
            pendingHead = 0;
            return;
        }
        int required = pendingSize + additional;
        int capacity = pending.length;
        while (capacity < required) {
            capacity = Math.max(required, capacity * 2);
        }
        float[] grown = new float[capacity];
        System.arraycopy(pending, pendingHead, grown, 0, pendingSize);
        pending = grown;
        pendingHead = 0;
    }

    private static short[] downmixToPcm16(AudioFrame frame) {
        int channels = frame.numChannels();
        int samplesPerChannel = frame.samplesPerChannel();
        short[] pcm = frame.pcm16();
        short[] mono = new short[samplesPerChannel];
        for (int i = 0; i < samplesPerChannel; i++) {
            long sum = 0;
            int base = i * channels;
            for (int ch = 0; ch < channels; ch++) {
                sum += pcm[base + ch];
            }
            mono[i] = clampToPcm16(Math.round(sum / (double) channels));
        }
        return mono;
    }

    private static short clampToPcm16(long value) {
        if (value > Short.MAX_VALUE) {
            return Short.MAX_VALUE;
        }
        if (value < Short.MIN_VALUE) {
            return Short.MIN_VALUE;
        }
        return (short) value;
    }
}
