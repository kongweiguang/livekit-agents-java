/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.speech;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Bounded PCM16 replay buffer indexed by per-channel segment sample offset.
 *
 * <p>Frames are appended as they are submitted to output, trimmed monotonically from the head as
 * the playhead advances, and sliced on exact sample boundaries on {@link #sliceFrom(long)} so
 * {@code pausePlayout -> resumePlayout} resumes with zero duplicated samples.
 */
public final class ReplayableAudioBuffer {
    private static final long DEFAULT_MAX_SECONDS = 60L;

    private final int sampleRate;
    private final int numChannels;
    private final long maxBufferedSamples;
    private final ArrayDeque<Entry> entries = new ArrayDeque<>();
    private long totalAppendedSamples;
    private long bufferedSamples;

    /** Creates a buffer retaining up to 60 seconds of unplayed PCM16 audio per channel. */
    public ReplayableAudioBuffer(int sampleRate, int numChannels) {
        this(sampleRate, numChannels, Math.multiplyExact((long) sampleRate, DEFAULT_MAX_SECONDS));
    }

    /** Creates a buffer bounded by {@code maxBufferedSamples} per channel. */
    public ReplayableAudioBuffer(int sampleRate, int numChannels, long maxBufferedSamples) {
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive");
        }
        if (numChannels <= 0) {
            throw new IllegalArgumentException("numChannels must be positive");
        }
        if (maxBufferedSamples <= 0) {
            throw new IllegalArgumentException("maxBufferedSamples must be positive");
        }
        this.sampleRate = sampleRate;
        this.numChannels = numChannels;
        this.maxBufferedSamples = maxBufferedSamples;
    }

    /** Appends one output-geometry PCM16 frame and evicts the oldest samples if capacity is exceeded. */
    public void append(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (frame.sampleRate() != sampleRate || frame.numChannels() != numChannels) {
            throw new IllegalArgumentException(
                    "AudioFrame geometry (" + frame.sampleRate() + "Hz, " + frame.numChannels()
                            + "ch) does not match buffer (" + sampleRate + "Hz, " + numChannels
                            + "ch)");
        }
        int samples = frame.samplesPerChannel();
        if (samples == 0) {
            return;
        }
        long startSample = totalAppendedSamples;
        long endSample = Math.addExact(startSample, samples);
        totalAppendedSamples = endSample;
        entries.addLast(new Entry(startSample, endSample, frame));
        bufferedSamples += samples;
        evictOverflow();
    }

    /** Drops or trims any prefix strictly before {@code playedSamples}. */
    public void trimPlayedPrefix(long playedSamples) {
        if (playedSamples <= 0 || entries.isEmpty()) {
            return;
        }
        while (!entries.isEmpty()) {
            Entry head = entries.peekFirst();
            if (head.endSample <= playedSamples) {
                entries.pollFirst();
                bufferedSamples -= head.sampleCount();
                continue;
            }
            if (head.startSample < playedSamples) {
                int skip = (int) (playedSamples - head.startSample);
                AudioFrame sliced = sliceFrame(head.frame, skip);
                entries.pollFirst();
                entries.addFirst(new Entry(playedSamples, head.endSample, sliced));
                bufferedSamples -= skip;
            }
            break;
        }
    }

    /**
     * Returns all retained unplayed frames starting exactly at {@code resumeFromSample}, slicing
     * a partially played boundary frame without duplicating prior samples.
     */
    public List<AudioFrame> sliceFrom(long resumeFromSample) {
        long cursor = Math.max(0L, resumeFromSample);
        if (entries.isEmpty() || cursor >= totalAppendedSamples) {
            return List.of();
        }
        List<AudioFrame> result = new ArrayList<>(entries.size());
        for (Entry entry : entries) {
            if (entry.endSample <= cursor) {
                continue;
            }
            if (entry.startSample >= cursor) {
                result.add(entry.frame);
            } else {
                int skip = (int) (cursor - entry.startSample);
                result.add(sliceFrame(entry.frame, skip));
            }
        }
        return result;
    }

    /** Clears all retained audio and resets the segment sample index to zero. */
    public void clear() {
        entries.clear();
        totalAppendedSamples = 0L;
        bufferedSamples = 0L;
    }

    /** Returns the number of per-channel samples currently retained in this buffer. */
    public long bufferedSamples() {
        return bufferedSamples;
    }

    /** Returns total per-channel samples appended in the current segment. */
    public long totalAppendedSamples() {
        return totalAppendedSamples;
    }

    private void evictOverflow() {
        while (bufferedSamples > maxBufferedSamples && !entries.isEmpty()) {
            Entry head = entries.peekFirst();
            long excess = bufferedSamples - maxBufferedSamples;
            long headLength = head.sampleCount();
            if (headLength <= excess) {
                entries.pollFirst();
                bufferedSamples -= headLength;
            } else {
                int skip = (int) excess;
                AudioFrame sliced = sliceFrame(head.frame, skip);
                entries.pollFirst();
                entries.addFirst(new Entry(head.startSample + skip, head.endSample, sliced));
                bufferedSamples -= skip;
            }
        }
    }

    private AudioFrame sliceFrame(AudioFrame frame, int skipSamplesPerChannel) {
        int remainingSamples = frame.samplesPerChannel() - skipSamplesPerChannel;
        if (remainingSamples <= 0) {
            return AudioFrame.create(sampleRate, numChannels, 0);
        }
        short[] pcm = frame.pcm16();
        int offset = Math.multiplyExact(skipSamplesPerChannel, numChannels);
        short[] tail = Arrays.copyOfRange(pcm, offset, pcm.length);
        AudioFrame sliced = AudioFrame.fromPcm16(tail, sampleRate, numChannels);
        Map<String, Object> userData = frame.userData();
        return userData.isEmpty() ? sliced : sliced.withUserData(userData);
    }

    private record Entry(long startSample, long endSample, AudioFrame frame) {
        long sampleCount() {
            return endSample - startSample;
        }
    }
}
