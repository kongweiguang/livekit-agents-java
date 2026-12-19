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
    private long nextSlotId = 1L;
    private long bufferEpoch;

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
        Slot slot = reserve(frame);
        if (slot != null) {
            settle(slot, true);
        }
    }

    /**
     * Reserves a logical sample position in submission order before asynchronous native completion
     * settles, preventing out-of-order futures from reordering replayed PCM on resume.
     */
    public Slot reserve(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (frame.sampleRate() != sampleRate || frame.numChannels() != numChannels) {
            throw new IllegalArgumentException(
                    "AudioFrame geometry (" + frame.sampleRate() + "Hz, " + frame.numChannels()
                            + "ch) does not match buffer (" + sampleRate + "Hz, " + numChannels
                            + "ch)");
        }
        int samples = frame.samplesPerChannel();
        if (samples == 0) {
            return null;
        }
        long startSample = totalAppendedSamples;
        long endSample = Math.addExact(startSample, samples);
        totalAppendedSamples = endSample;
        long slotId = nextSlotId++;
        entries.addLast(new Entry(slotId, startSample, endSample, frame));
        bufferedSamples += samples;
        evictOverflow();
        return new Slot(slotId, bufferEpoch);
    }

    /**
     * Settles a previously reserved slot. Successful frames keep their reserved submission order;
     * failed frames are excluded from future replay slices. Stale slots from cleared segments are
     * ignored safely.
     */
    public void settle(Slot slot, boolean succeeded) {
        if (slot == null || slot.bufferEpoch != bufferEpoch) {
            return;
        }
        for (Entry entry : entries) {
            if (entry.slotId == slot.slotId) {
                if (succeeded) {
                    entry.settled = true;
                } else if (!entry.failed) {
                    entry.failed = true;
                    bufferedSamples = Math.max(0L, bufferedSamples - entry.sampleCount());
                }
                return;
            }
        }
    }

    /** Drops or trims any prefix strictly before {@code playedSamples}. */
    public void trimPlayedPrefix(long playedSamples) {
        if (playedSamples <= 0 || entries.isEmpty()) {
            return;
        }
        while (!entries.isEmpty()) {
            Entry head = entries.peekFirst();
            if (head.failed) {
                entries.pollFirst();
                continue;
            }
            if (head.endSample <= playedSamples) {
                entries.pollFirst();
                bufferedSamples -= head.sampleCount();
                continue;
            }
            if (head.startSample < playedSamples) {
                int skip = (int) (playedSamples - head.startSample);
                AudioFrame sliced = sliceFrame(head.frame, skip);
                entries.pollFirst();
                Entry replacement = new Entry(head.slotId, playedSamples, head.endSample, sliced);
                replacement.settled = head.settled;
                entries.addFirst(replacement);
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
            if (entry.failed || entry.endSample <= cursor) {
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
        bufferEpoch++;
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
            if (head.failed) {
                entries.pollFirst();
                continue;
            }
            long excess = bufferedSamples - maxBufferedSamples;
            long headLength = head.sampleCount();
            if (headLength <= excess) {
                entries.pollFirst();
                bufferedSamples -= headLength;
            } else {
                int skip = (int) excess;
                AudioFrame sliced = sliceFrame(head.frame, skip);
                entries.pollFirst();
                Entry replacement = new Entry(head.slotId, head.startSample + skip, head.endSample, sliced);
                replacement.settled = head.settled;
                entries.addFirst(replacement);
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

    /** Opaque handle identifying a submission-order slot reserved in this buffer. */
    public static final class Slot {
        private final long slotId;
        private final long bufferEpoch;

        private Slot(long slotId, long bufferEpoch) {
            this.slotId = slotId;
            this.bufferEpoch = bufferEpoch;
        }
    }

    private static final class Entry {
        private final long slotId;
        private final long startSample;
        private final long endSample;
        private final AudioFrame frame;
        private boolean settled;
        private boolean failed;

        private Entry(long slotId, long startSample, long endSample, AudioFrame frame) {
            this.slotId = slotId;
            this.startSample = startSample;
            this.endSample = endSample;
            this.frame = frame;
        }

        private long sampleCount() {
            return endSample - startSample;
        }
    }
}
