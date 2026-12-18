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
 * permanently sacrificing throughput. A read offset and threshold compaction keep slicing
 * amortized O(N) instead of shifting the whole queue on every emitted frame. Flush emits only
 * complete sample frames and retains an odd trailing byte so a later push cannot become channel-
 * or sample-misaligned. {@link #push(AudioFrame)} returns the original frame unchanged, including
 * {@code userData()}, when the buffer is empty and the frame matches the current slice size;
 * sliced or coalesced frames carry fresh empty metadata.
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
    private int start;
    private int end;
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
        return sliceAvailable();
    }

    /** Appends one frame's PCM payload after validating its wire geometry. */
    public List<AudioFrame> push(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (frame.sampleRate() != sampleRate || frame.numChannels() != numChannels) {
            throw new IllegalArgumentException("AudioFrame geometry does not match this stream");
        }
        int frameBytes = Math.multiplyExact(frame.samplesPerChannel(), bytesPerSampleFrame);
        if (bufferedBytes() == 0 && frameBytes == currentBytesPerFrame) {
            advanceProgressive();
            return List.of(frame);
        }
        return push(frame.pcmBytes());
    }

    /** Alias matching the streaming-writer terminology used by the Python implementation. */
    public List<AudioFrame> write(byte[] data) {
        return push(data);
    }

    /** Emits the buffered complete-sample tail, retaining any incomplete PCM16 sample frame. */
    public List<AudioFrame> flush() {
        int available = bufferedBytes();
        int completeBytes = available - available % bytesPerSampleFrame;
        if (completeBytes == 0) {
            return List.of();
        }
        byte[] frameData = Arrays.copyOfRange(buffer, start, start + completeBytes);
        start += completeBytes;
        compactIfNeeded();
        return List.of(AudioFrame.fromPcm16(frameData, sampleRate, numChannels));
    }

    /** Restarts progressive sizing without discarding buffered bytes. */
    public void resetProgressive() {
        currentBytesPerFrame = initialBytesPerFrame;
    }

    /** Drops all buffered bytes and restarts progressive sizing for a new audio burst. */
    public void clear() {
        start = 0;
        end = 0;
        resetProgressive();
    }

    /** Returns the number of complete and partial bytes currently waiting for more input. */
    public int bufferedBytes() {
        return end - start;
    }

    /** Returns buffered duration in seconds, including a partial sample frame when present. */
    public double bufferedDurationSeconds() {
        return bufferedBytes() / (double) bytesPerSampleFrame / sampleRate;
    }

    private List<AudioFrame> sliceAvailable() {
        if (bufferedBytes() < currentBytesPerFrame) {
            return List.of();
        }
        List<AudioFrame> frames = new ArrayList<>(
                Math.max(1, bufferedBytes() / currentBytesPerFrame));
        while (bufferedBytes() >= currentBytesPerFrame) {
            byte[] frameData =
                    Arrays.copyOfRange(buffer, start, start + currentBytesPerFrame);
            start += currentBytesPerFrame;
            frames.add(AudioFrame.fromPcm16(frameData, sampleRate, numChannels));
            advanceProgressive();
        }
        compactIfNeeded();
        return frames;
    }

    private void advanceProgressive() {
        if (currentBytesPerFrame < targetBytesPerFrame) {
            currentBytesPerFrame = (int) Math.min(
                    targetBytesPerFrame, (long) currentBytesPerFrame * 2);
        }
    }

    private static int defaultSamplesPerChannel(int sampleRate) {
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive");
        }
        return Math.max(1, sampleRate / 10);
    }

    /** Grows the private buffer geometrically and compacts consumed prefixes before growth. */
    private void append(byte[] data) {
        int buffered = bufferedBytes();
        if (end + data.length > buffer.length) {
            if (start > 0) {
                System.arraycopy(buffer, start, buffer, 0, buffered);
                start = 0;
                end = buffered;
            }
            if (buffered + data.length > buffer.length) {
                int grown = Math.max(
                        Math.addExact(buffered, data.length),
                        Math.multiplyExact(buffer.length, 2));
                buffer = Arrays.copyOf(buffer, grown);
            }
        }
        System.arraycopy(data, 0, buffer, end, data.length);
        end += data.length;
    }

    /** Reclaims consumed prefix space once it reaches half the buffer, keeping copies amortized O(N). */
    private void compactIfNeeded() {
        int buffered = end - start;
        if (buffered == 0) {
            start = 0;
            end = 0;
            return;
        }
        if (start >= buffer.length / 2) {
            System.arraycopy(buffer, start, buffer, 0, buffered);
            start = 0;
            end = buffered;
        }
    }
}
