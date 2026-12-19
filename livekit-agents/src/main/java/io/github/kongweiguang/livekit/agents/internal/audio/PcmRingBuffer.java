/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.audio;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.Objects;

/**
 * Bounded mono PCM16 ring buffer indexed by monotonic {@code sampleIndex}.
 *
 * <p>Provides O(1) amortized per-sample append, bounded pre-roll retention during idle silence, and
 * exact {@code [startSample, endSample)} extraction without shifting monotonic coordinates. Callers
 * must synchronize externally when sharing across producer and consumer threads.
 */
public final class PcmRingBuffer {
    private final int sampleRate;
    private final int capacitySamples;
    private final short[] buffer;

    private int head;
    private int size;
    private long writeSampleIndex;
    private long oldestReadableSample;

    public PcmRingBuffer(int sampleRate, Duration capacityDuration) {
        this(sampleRate, toCapacitySamples(sampleRate, capacityDuration));
    }

    public PcmRingBuffer(int sampleRate, int capacitySamples) {
        this(sampleRate, capacitySamples, 0L);
    }

    /**
     * Creates a ring buffer whose monotonic coordinates start at {@code initialSampleIndex} so
     * replacement streams handed off with a shared VAD retain compatible sample coordinates.
     */
    public PcmRingBuffer(int sampleRate, int capacitySamples, long initialSampleIndex) {
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive: " + sampleRate);
        }
        if (capacitySamples <= 0) {
            throw new IllegalArgumentException("capacitySamples must be positive: " + capacitySamples);
        }
        if (initialSampleIndex < 0L) {
            throw new IllegalArgumentException(
                    "initialSampleIndex must not be negative: " + initialSampleIndex);
        }
        this.sampleRate = sampleRate;
        this.capacitySamples = capacitySamples;
        this.buffer = new short[capacitySamples];
        this.writeSampleIndex = initialSampleIndex;
        this.oldestReadableSample = initialSampleIndex;
    }

    /** Appends a canonical mono PCM16 frame matching {@link #sampleRate()}. */
    public long append(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (frame.sampleRate() != sampleRate) {
            throw new IllegalArgumentException(
                    "Expected sampleRate " + sampleRate + ", got " + frame.sampleRate());
        }
        if (frame.numChannels() != 1) {
            throw new IllegalArgumentException(
                    "PcmRingBuffer requires mono audio, got " + frame.numChannels() + " channels");
        }
        if (frame.samplesPerChannel() == 0) {
            return writeSampleIndex;
        }
        short[] samples = frame.pcm16();
        return append(samples, 0, samples.length);
    }

    /** Appends all mono PCM16 samples and returns the updated {@link #nextSampleIndex()}. */
    public long append(short[] monoSamples) {
        Objects.requireNonNull(monoSamples, "monoSamples");
        return append(monoSamples, 0, monoSamples.length);
    }

    /**
     * Appends {@code length} mono PCM16 samples, safely advancing {@link #oldestSampleIndex()} when
     * older data is overwritten past capacity.
     */
    public long append(short[] monoSamples, int offset, int length) {
        Objects.requireNonNull(monoSamples, "monoSamples");
        if (offset < 0 || length < 0 || offset + length > monoSamples.length) {
            throw new IndexOutOfBoundsException("source range out of bounds");
        }
        if (length == 0) {
            return writeSampleIndex;
        }
        if (length >= capacitySamples) {
            int start = offset + (length - capacitySamples);
            System.arraycopy(monoSamples, start, buffer, 0, capacitySamples);
            head = 0;
            size = capacitySamples;
            writeSampleIndex += length;
            oldestReadableSample = writeSampleIndex - capacitySamples;
            return writeSampleIndex;
        }
        int tailPos = (head + size) % capacitySamples;
        int firstChunk = Math.min(length, capacitySamples - tailPos);
        System.arraycopy(monoSamples, offset, buffer, tailPos, firstChunk);
        if (firstChunk < length) {
            System.arraycopy(monoSamples, offset + firstChunk, buffer, 0, length - firstChunk);
        }
        long newSize = (long) size + length;
        if (newSize > capacitySamples) {
            int overflow = (int) (newSize - capacitySamples);
            head = (head + overflow) % capacitySamples;
            size = capacitySamples;
            oldestReadableSample += overflow;
        } else {
            size = (int) newSize;
        }
        writeSampleIndex += length;
        return writeSampleIndex;
    }

    /**
     * Trims buffered history during idle periods so at most {@code maxTailSamples} remain
     * readable, keeping monotonic sample coordinates intact.
     */
    public void retainTail(int maxTailSamples) {
        if (maxTailSamples < 0) {
            throw new IllegalArgumentException(
                    "maxTailSamples must not be negative: " + maxTailSamples);
        }
        if (size <= maxTailSamples) {
            return;
        }
        int drop = size - maxTailSamples;
        head = (head + drop) % capacitySamples;
        size = maxTailSamples;
        oldestReadableSample += drop;
    }

    /** Drops samples strictly before {@code sampleIndex} so finalized speech is never re-read. */
    public void discardBefore(long sampleIndex) {
        if (sampleIndex <= oldestReadableSample) {
            return;
        }
        if (sampleIndex >= writeSampleIndex) {
            clear();
            return;
        }
        int drop = (int) (sampleIndex - oldestReadableSample);
        head = (head + drop) % capacitySamples;
        size -= drop;
        oldestReadableSample = sampleIndex;
    }

    /** Clears all buffered samples while preserving monotonic {@link #nextSampleIndex()}. */
    public void clear() {
        head = 0;
        size = 0;
        oldestReadableSample = writeSampleIndex;
    }

    /** Resets both buffer contents and monotonic sample coordinates back to zero. */
    public void reset() {
        head = 0;
        size = 0;
        writeSampleIndex = 0L;
        oldestReadableSample = 0L;
    }

    /**
     * Extracts {@code [startSample, endSample)} clamped to {@code [oldestSampleIndex,
     * nextSampleIndex)} as a mono PCM16 {@link AudioFrame}.
     */
    public AudioFrame extractFrame(long startSample, long endSample) {
        validateRange(startSample, endSample);
        long effectiveStart = Math.max(startSample, oldestReadableSample);
        long effectiveEnd = Math.min(endSample, writeSampleIndex);
        if (effectiveEnd <= effectiveStart) {
            return AudioFrame.create(sampleRate, 1, 0);
        }
        return AudioFrame.fromPcm16(copyRange(effectiveStart, effectiveEnd), sampleRate, 1);
    }

    /**
     * Extracts {@code [startSample, endSample)} clamped to readable bounds as an immutable {@link
     * AudioSegment} tagged with {@code epoch}.
     */
    public AudioSegment extractSegment(long startSample, long endSample, long epoch) {
        validateRange(startSample, endSample);
        long effectiveStart = Math.max(startSample, oldestReadableSample);
        long effectiveEnd = Math.min(endSample, writeSampleIndex);
        if (effectiveEnd <= effectiveStart) {
            long emptyAt = Math.max(oldestReadableSample, Math.min(startSample, writeSampleIndex));
            return new AudioSegment(
                    emptyAt, emptyAt, sampleRate, epoch, AudioFrame.create(sampleRate, 1, 0));
        }
        AudioFrame frame =
                AudioFrame.fromPcm16(copyRange(effectiveStart, effectiveEnd), sampleRate, 1);
        return new AudioSegment(effectiveStart, effectiveEnd, sampleRate, epoch, frame);
    }

    public boolean isRangeAvailable(long startSample, long endSample) {
        return startSample >= oldestReadableSample
                && endSample >= startSample
                && endSample <= writeSampleIndex;
    }

    public int sampleRate() {
        return sampleRate;
    }

    public int capacitySamples() {
        return capacitySamples;
    }

    public int size() {
        return size;
    }

    public long oldestSampleIndex() {
        return oldestReadableSample;
    }

    public long nextSampleIndex() {
        return writeSampleIndex;
    }

    private short[] copyRange(long effectiveStart, long effectiveEnd) {
        int count = (int) (effectiveEnd - effectiveStart);
        int startOffset = (int) (effectiveStart - oldestReadableSample);
        int startPos = (head + startOffset) % capacitySamples;
        short[] result = new short[count];
        int firstChunk = Math.min(count, capacitySamples - startPos);
        System.arraycopy(buffer, startPos, result, 0, firstChunk);
        if (firstChunk < count) {
            System.arraycopy(buffer, 0, result, firstChunk, count - firstChunk);
        }
        return result;
    }

    private static void validateRange(long startSample, long endSample) {
        if (startSample < 0) {
            throw new IllegalArgumentException("startSample must not be negative: " + startSample);
        }
        if (endSample < startSample) {
            throw new IllegalArgumentException(
                    "endSample (" + endSample + ") must not be less than startSample (" + startSample + ")");
        }
    }

    private static int toCapacitySamples(int sampleRate, Duration capacityDuration) {
        long samples = AudioTimeline.toSamples(
                Objects.requireNonNull(capacityDuration, "capacityDuration"), sampleRate);
        if (samples <= 0 || samples > Integer.MAX_VALUE - 8) {
            throw new IllegalArgumentException(
                    "capacitySamples out of range for duration " + capacityDuration);
        }
        return (int) samples;
    }
}
