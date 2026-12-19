/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.speech;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Bounded PCM16 replay buffer maintaining a contiguous successful logical timeline in submission
 * order.
 *
 * <p>Frames are reserved at submission and settled by slot identity. Failed reservations are
 * removed immediately so subsequent successful frames never retain sample gaps relative to the
 * successful playout cursor, ensuring {@code pausePlayout -> resumePlayout} replays zero already
 * played samples.
 */
public final class ReplayableAudioBuffer {
    private static final long DEFAULT_MAX_SECONDS = 60L;

    private final int sampleRate;
    private final int numChannels;
    private final long maxBufferedSamples;
    private final ArrayDeque<Entry> entries = new ArrayDeque<>();
    private long totalAppendedSamples;
    private long bufferedSamples;
    private long trimmedSuccessfulSamples;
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
     * Reserves a slot in submission order before asynchronous native completion settles, preventing
     * out-of-order futures from reordering replayed PCM on resume.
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
        long slotId = nextSlotId++;
        entries.addLast(new Entry(slotId, frame));
        totalAppendedSamples = Math.addExact(totalAppendedSamples, samples);
        bufferedSamples += samples;
        evictOverflow();
        return new Slot(slotId, bufferEpoch);
    }

    /**
     * Settles a previously reserved slot. Successful frames keep their submission order on the
     * contiguous logical timeline; failed frames are removed immediately so subsequent successful
     * frames collapse seamlessly without sample gaps. Stale slots from cleared segments are ignored.
     */
    public void settle(Slot slot, boolean succeeded) {
        if (slot == null || slot.bufferEpoch != bufferEpoch) {
            return;
        }
        Iterator<Entry> iterator = entries.iterator();
        while (iterator.hasNext()) {
            Entry entry = iterator.next();
            if (entry.slotId == slot.slotId) {
                if (succeeded) {
                    entry.settled = true;
                } else {
                    int removed = entry.sampleCount();
                    iterator.remove();
                    bufferedSamples = Math.max(0L, bufferedSamples - removed);
                    totalAppendedSamples = Math.max(0L, totalAppendedSamples - removed);
                }
                return;
            }
        }
    }

    /**
     * Drops or trims settled successful samples strictly before {@code playedSamples}. Unsettled
     * in-flight reservations are skipped so out-of-order completion never discards an earlier
     * pending slot before it settles.
     */
    public void trimPlayedPrefix(long playedSamples) {
        long toTrim = playedSamples - trimmedSuccessfulSamples;
        if (toTrim <= 0 || entries.isEmpty()) {
            return;
        }
        Iterator<Entry> iterator = entries.iterator();
        while (toTrim > 0 && iterator.hasNext()) {
            Entry entry = iterator.next();
            if (!entry.settled) {
                // FIFO submission order: never skip an unsettled earlier slot to remove a later one.
                break;
            }
            int count = entry.sampleCount();
            if (count <= toTrim) {
                iterator.remove();
                bufferedSamples -= count;
                trimmedSuccessfulSamples += count;
                toTrim -= count;
            } else {
                int skip = (int) toTrim;
                entry.frame = sliceFrame(entry.frame, skip);
                bufferedSamples -= skip;
                trimmedSuccessfulSamples += skip;
                toTrim = 0L;
            }
        }
    }

    /**
     * Returns all retained unplayed settled frames starting exactly at {@code resumeFromSample} on
     * the contiguous successful timeline, slicing a partially played boundary frame without
     * duplicating prior samples.
     */
    public List<AudioFrame> sliceFrom(long resumeFromSample) {
        long cursor = Math.max(0L, resumeFromSample);
        if (entries.isEmpty()) {
            return List.of();
        }
        long skipRemaining = cursor - trimmedSuccessfulSamples;
        List<AudioFrame> result = new ArrayList<>(entries.size());
        for (Entry entry : entries) {
            if (!entry.settled) {
                continue;
            }
            int count = entry.sampleCount();
            if (skipRemaining >= count) {
                skipRemaining -= count;
                continue;
            }
            if (skipRemaining > 0) {
                result.add(sliceFrame(entry.frame, (int) skipRemaining));
                skipRemaining = 0L;
            } else {
                result.add(entry.frame);
            }
        }
        return result;
    }

    /** Clears all retained audio and resets the segment sample index to zero. */
    public void clear() {
        entries.clear();
        totalAppendedSamples = 0L;
        bufferedSamples = 0L;
        trimmedSuccessfulSamples = 0L;
        bufferEpoch++;
    }

    /** Returns the number of per-channel samples currently retained in this buffer. */
    public long bufferedSamples() {
        return bufferedSamples;
    }

    /** Returns total non-failed per-channel samples reserved in the current segment. */
    public long totalAppendedSamples() {
        return totalAppendedSamples;
    }

    private void evictOverflow() {
        while (bufferedSamples > maxBufferedSamples && !entries.isEmpty()) {
            Entry head = entries.peekFirst();
            long excess = bufferedSamples - maxBufferedSamples;
            int headLength = head.sampleCount();
            if (headLength <= excess) {
                entries.pollFirst();
                bufferedSamples -= headLength;
                if (head.settled) {
                    trimmedSuccessfulSamples += headLength;
                }
            } else {
                int skip = (int) excess;
                head.frame = sliceFrame(head.frame, skip);
                bufferedSamples -= skip;
                if (head.settled) {
                    trimmedSuccessfulSamples += skip;
                }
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
        private AudioFrame frame;
        private boolean settled;

        private Entry(long slotId, AudioFrame frame) {
            this.slotId = slotId;
            this.frame = frame;
        }

        private int sampleCount() {
            return frame.samplesPerChannel();
        }
    }
}
