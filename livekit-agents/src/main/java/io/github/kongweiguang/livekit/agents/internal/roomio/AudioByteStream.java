/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Buffers arbitrary PCM16 byte chunks and emits complete interleaved frames.
 *
 * <p>Fixed mode always emits the requested target size. Progressive mode starts at 20 ms and
 * doubles after every emission until the target is reached, reducing time to first audio without
 * permanently sacrificing throughput. Flush emits only complete sample frames and retains an odd
 * trailing byte so a later push cannot become channel- or sample-misaligned.
 */
public final class AudioByteStream {
    private static final int PROGRESSIVE_START_MS = 20;
    private static final int PCM16_BYTES = 2;

    private final int sampleRate;
    private final int numChannels;
    private final int bytesPerSampleFrame;
    private final int targetBytesPerFrame;
    private final int initialBytesPerFrame;
    private byte[] buffer = new byte[8192];
    private int bufferedBytes;
    private int currentBytesPerFrame;

    /** Creates a fixed-size slicer. */
    public AudioByteStream(int sampleRate, int numChannels, int samplesPerChannel) {
        this(sampleRate, numChannels, samplesPerChannel, false);
    }

    /** Creates a slicer with a 100 ms target and selectable progressive startup. */
    public AudioByteStream(int sampleRate, int numChannels, boolean progressive) {
        this(sampleRate, numChannels, defaultSamplesPerChannel(sampleRate), progressive);
    }

    /**
     * Creates a slicer, rejecting geometries that cannot represent complete PCM16 sample frames.
     * Progressive sizing is capped at the target for targets shorter than 20 ms.
     */
    public AudioByteStream(
            int sampleRate, int numChannels, int samplesPerChannel, boolean progressive) {
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive");
        }
        if (numChannels <= 0) {
            throw new IllegalArgumentException("numChannels must be positive");
        }
        if (samplesPerChannel <= 0) {
            throw new IllegalArgumentException("samplesPerChannel must be positive");
        }
        this.sampleRate = sampleRate;
        this.numChannels = numChannels;
        this.bytesPerSampleFrame = Math.multiplyExact(numChannels, PCM16_BYTES);
        this.targetBytesPerFrame = Math.multiplyExact(samplesPerChannel, bytesPerSampleFrame);
        int progressiveSamples = Math.max(
                1, Math.multiplyExact(sampleRate, PROGRESSIVE_START_MS) / 1000);
        int progressiveBytes = Math.multiplyExact(progressiveSamples, bytesPerSampleFrame);
        this.initialBytesPerFrame = progressive
                ? Math.min(progressiveBytes, targetBytesPerFrame)
                : targetBytesPerFrame;
        this.currentBytesPerFrame = initialBytesPerFrame;
    }

    /** Appends bytes and returns every frame made newly available by this chunk. */
    public List<AudioFrame> push(byte[] data) {
        Objects.requireNonNull(data, "data");
        if (data.length == 0) {
            return List.of();
        }
        append(data);
        List<AudioFrame> frames = new ArrayList<>();
        while (bufferedBytes >= currentBytesPerFrame) {
            byte[] frameData = Arrays.copyOf(buffer, currentBytesPerFrame);
            int remaining = bufferedBytes - currentBytesPerFrame;
            System.arraycopy(buffer, currentBytesPerFrame, buffer, 0, remaining);
            bufferedBytes = remaining;
            frames.add(AudioFrame.fromPcm16(frameData, sampleRate, numChannels));
            if (currentBytesPerFrame < targetBytesPerFrame) {
                currentBytesPerFrame = (int) Math.min(
                        targetBytesPerFrame, (long) currentBytesPerFrame * 2);
            }
        }
        return frames;
    }

    /** Appends one frame's PCM payload after validating its wire geometry. */
    public List<AudioFrame> push(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (frame.sampleRate() != sampleRate || frame.numChannels() != numChannels) {
            throw new IllegalArgumentException("AudioFrame geometry does not match this stream");
        }
        return push(frame.pcmBytes());
    }

    /** Alias matching the streaming-writer terminology used by the Python implementation. */
    public List<AudioFrame> write(byte[] data) {
        return push(data);
    }

    /** Emits the buffered complete-sample tail, retaining any incomplete PCM16 sample frame. */
    public List<AudioFrame> flush() {
        int completeBytes = bufferedBytes - bufferedBytes % bytesPerSampleFrame;
        if (completeBytes == 0) {
            return List.of();
        }
        byte[] frameData = Arrays.copyOf(buffer, completeBytes);
        int remaining = bufferedBytes - completeBytes;
        System.arraycopy(buffer, completeBytes, buffer, 0, remaining);
        bufferedBytes = remaining;
        return List.of(AudioFrame.fromPcm16(frameData, sampleRate, numChannels));
    }

    /** Restarts progressive sizing without discarding buffered bytes. */
    public void resetProgressive() {
        currentBytesPerFrame = initialBytesPerFrame;
    }

    /** Drops all buffered bytes and restarts progressive sizing for a new audio burst. */
    public void clear() {
        bufferedBytes = 0;
        resetProgressive();
    }

    /** Returns the number of complete and partial bytes currently waiting for more input. */
    public int bufferedBytes() {
        return bufferedBytes;
    }

    /** Returns buffered duration in seconds, including a partial sample frame when present. */
    public double bufferedDurationSeconds() {
        return bufferedBytes / (double) bytesPerSampleFrame / sampleRate;
    }

    private static int defaultSamplesPerChannel(int sampleRate) {
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive");
        }
        return Math.max(1, sampleRate / 10);
    }

    /** Grows the private buffer geometrically so arbitrary network chunks remain accepted. */
    private void append(byte[] data) {
        int required = Math.addExact(bufferedBytes, data.length);
        if (required > buffer.length) {
            int grown = Math.max(required, Math.multiplyExact(buffer.length, 2));
            buffer = Arrays.copyOf(buffer, grown);
        }
        System.arraycopy(data, 0, buffer, bufferedBytes, data.length);
        bufferedBytes = required;
    }
}
