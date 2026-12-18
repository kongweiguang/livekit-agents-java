/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Maps a deterministic audio playhead to captions and the committed prefix of one speech segment.
 * Timed text annotates append-only generated text through a whitespace-normalized mapping so
 * tokenizer whitespace collapse cannot freeze releases; {@link #lock} makes clocks monotonic.
 * {@link TextOutput#flush()} is the single terminal caption boundary for each segment, and output
 * callbacks are dispatched only after {@link #lock} has been released.
 */
public final class TranscriptSynchronizer {
    /* Ninths of a Latin character give an exact 14:4.5 Latin/CJK speaking-rate ratio. */
    private static final long LATIN_UNITS = 9;
    private static final long CJK_UNITS = 28;
    private static final double STREAMING_UNITS_PER_SECOND = 14.0 * LATIN_UNITS;

    private final ReentrantLock lock = new ReentrantLock();
    private final ReentrantLock dispatchLock = new ReentrantLock();
    private final ConcurrentLinkedQueue<OutputAction> outbound = new ConcurrentLinkedQueue<>();
    private final TranscriptOutputTail outputTail;
    private final StringBuilder generatedText = new StringBuilder();
    private final List<TimedSpan> timedSpans = new ArrayList<>();

    private Duration playhead = Duration.ZERO;
    private Duration audioDuration = Duration.ZERO;
    private int emittedLength;
    private int mappingCursor;
    private int nextUnmappedSpan;
    private boolean textEnded;
    private boolean audioEnded;
    private boolean segmentActive;
    private boolean finished;
    private SynchronizationResult result;

    /** Creates a synchronizer with no downstream caption output. */
    public TranscriptSynchronizer() {
        this(null);
    }

    /** Creates a synchronizer; a {@code null} output still maintains authoritative committed text. */
    public TranscriptSynchronizer(TextOutput textOutput) {
        this.outputTail = new TranscriptOutputTail(textOutput);
    }

    /** Starts empty; rotating early is rejected rather than abandoning text without a final result. */
    public void beginSegment() {
        lock.lock();
        try {
            if (segmentActive && !finished) {
                throw new IllegalStateException("The current segment has not finished");
            }
            outputTail.reset();
            generatedText.setLength(0);
            timedSpans.clear();
            playhead = Duration.ZERO;
            audioDuration = Duration.ZERO;
            emittedLength = 0;
            mappingCursor = 0;
            nextUnmappedSpan = 0;
            textEnded = false;
            audioEnded = false;
            finished = false;
            result = null;
            segmentActive = true;
        } finally {
            lock.unlock();
        }
    }

    /** Appends text and resolves waiting annotations; an unmatched annotation paces by duration. */
    public void pushText(String text) {
        lock.lock();
        try {
            if (finished) {
                return;
            }
            ensureActiveLocked();
            Objects.requireNonNull(text, "text");
            if (textEnded) {
                throw new IllegalStateException("Text input has ended");
            }
            generatedText.append(text);
            mapPendingTimedSpansLocked();
            releaseLocked(playhead);
        } finally {
            lock.unlock();
        }
        dispatchOutbound();
    }

    /** Annotates current or future pushed text; offsets are relative to this speech segment. */
    public void pushTimedText(Tts.TimedText timedText) {
        lock.lock();
        try {
            if (finished) {
                return;
            }
            ensureActiveLocked();
            timedSpans.add(new TimedSpan(Objects.requireNonNull(timedText, "timedText")));
            mapPendingTimedSpansLocked();
            releaseLocked(playhead);
        } finally {
            lock.unlock();
        }
        dispatchOutbound();
    }

    /** Adds one synthesized audio chunk's duration to the fallback timeline. */
    public void pushAudioDuration(Duration duration) {
        lock.lock();
        try {
            if (finished) {
                return;
            }
            ensureActiveLocked();
            Objects.requireNonNull(duration, "duration");
            requireNonNegative(duration, "duration");
            ensureAudioInputOpenLocked();
            audioDuration = audioDuration.plus(duration);
            releaseLocked(playhead);
        } finally {
            lock.unlock();
        }
        dispatchOutbound();
    }

    /** Converts per-channel PCM samples exactly, then reuses the serialized audio-duration path. */
    public void pushAudioSamples(long samples, int sampleRate) {
        if (samples < 0) {
            throw new IllegalArgumentException("samples must not be negative");
        }
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive");
        }
        long seconds = samples / sampleRate;
        long nanos = (samples % sampleRate) * 1_000_000_000L / sampleRate;
        pushAudioDuration(Duration.ofSeconds(seconds, nanos));
    }

    /** Marks generated text complete; repeated calls are harmless and late calls after finish are ignored. */
    public void endText() {
        lock.lock();
        try {
            if (finished) {
                return;
            }
            ensureActiveLocked();
            textEnded = true;
            mapPendingTimedSpansLocked();
            releaseLocked(playhead);
        } finally {
            lock.unlock();
        }
        dispatchOutbound();
    }

    /** Ends audio, switching fallback pacing from streaming rates to the synthesized-duration ratio. */
    public void endAudio() {
        lock.lock();
        try {
            if (finished) {
                return;
            }
            ensureActiveLocked();
            if (!audioEnded) {
                audioEnded = true;
                releaseLocked(playhead);
            }
        } finally {
            lock.unlock();
        }
        dispatchOutbound();
    }

    /** Releases the newly visible suffix; stale positions collapse onto the highest playhead. */
    public void advancePlayhead(Duration playedPosition) {
        lock.lock();
        try {
            if (finished) {
                return;
            }
            ensureActiveLocked();
            Objects.requireNonNull(playedPosition, "playedPosition");
            requireNonNegative(playedPosition, "playedPosition");
            if (playedPosition.compareTo(playhead) > 0) {
                playhead = playedPosition;
            }
            releaseLocked(playhead);
        } finally {
            lock.unlock();
        }
        dispatchOutbound();
    }

    /**
     * Returns the exact caption/commit prefix. Normal completion flushes all text; interruption
     * clamps the due prefix to prior emissions. Empty segments emit no transcript operation.
     */
    public SynchronizationResult finish(Duration finalPlayedPosition, boolean interrupted) {
        SynchronizationResult finishedResult;
        lock.lock();
        try {
            if (finished) {
                return result;
            }
            ensureActiveLocked();
            Objects.requireNonNull(finalPlayedPosition, "finalPlayedPosition");
            requireNonNegative(finalPlayedPosition, "finalPlayedPosition");
            if (generatedText.isEmpty()
                    || interrupted
                            && emittedLength == 0
                            && safePrefixLengthLocked(targetLengthLocked(
                                    finalPlayedPosition)) == 0) {
                SynchronizationResult emptyResult =
                        new SynchronizationResult("", interrupted, finalPlayedPosition);
                result = emptyResult;
                if (finalPlayedPosition.compareTo(playhead) > 0) {
                    playhead = finalPlayedPosition;
                }
                finished = true;
                return emptyResult;
            }
            int requestedLength = interrupted
                    ? targetLengthLocked(finalPlayedPosition)
                    : generatedText.length();
            int targetLength = Math.max(emittedLength, safePrefixLengthLocked(requestedLength));
            String delta = generatedText.substring(emittedLength, targetLength);
            String committedText = generatedText.substring(0, targetLength);
            emittedLength = targetLength;
            if (finalPlayedPosition.compareTo(playhead) > 0) {
                playhead = finalPlayedPosition;
            }
            finishedResult =
                    new SynchronizationResult(committedText, interrupted, finalPlayedPosition);
            result = finishedResult;
            /* Fence re-entrant producers before dispatching outbound output actions. */
            finished = true;
            if (!delta.isEmpty()) {
                enqueueOutputLocked(delta, false);
            }
            enqueueOutputLocked("", true);
        } finally {
            lock.unlock();
        }
        dispatchOutbound();
        return finishedResult;
    }

    /** Emits at most the suffix between the old and new monotonic prefix lengths. */
    private void releaseLocked(Duration position) {
        int requestedLength = targetLengthLocked(position);
        int targetLength = Math.max(emittedLength, safePrefixLengthLocked(requestedLength));
        if (targetLength == emittedLength) {
            return;
        }
        String delta = generatedText.substring(emittedLength, targetLength);
        /* Update first so re-entrant output callbacks cannot emit the same delta twice. */
        emittedLength = targetLength;
        enqueueOutputLocked(delta, false);
    }

    /** Holds back trailing high surrogates and cuts between a pair until the low surrogate arrives. */
    private int safePrefixLengthLocked(int requestedLength) {
        int length = Math.min(requestedLength, generatedText.length());
        if (length > 0
                && Character.isHighSurrogate(generatedText.charAt(length - 1))
                && (length == generatedText.length()
                        || Character.isLowSurrogate(generatedText.charAt(length)))) {
            return length - 1;
        }
        return length;
    }

    /** Chooses provider annotations whenever present, otherwise conservative duration/rate pacing. */
    private int targetLengthLocked(Duration position) {
        if (position.isZero() || generatedText.isEmpty()) {
            return 0;
        }
        return timedSpans.isEmpty()
                ? fallbackTargetLocked(position)
                : timedTargetLocked(position);
    }

    /**
     * Releases mapped annotated ranges and interpolates only the active range. Any unmapped or
     * skipped span falls back to duration/rate pacing so malformed provider annotations never
     * freeze captions at zero.
     */
    private int timedTargetLocked(Duration position) {
        int target = 0;
        boolean useFallback = false;
        for (TimedSpan span : timedSpans) {
            if (span.skipped) {
                useFallback = true;
                continue;
            }
            if (!span.mapped()) {
                useFallback = true;
                break;
            }
            Tts.TimedText timing = span.timing;
            if (position.compareTo(timing.endTime()) >= 0) {
                target = Math.max(target, span.end);
            } else if (position.compareTo(timing.startTime()) > 0) {
                double fraction = seconds(position.minus(timing.startTime()))
                        / seconds(timing.endTime().minus(timing.startTime()));
                int localLength = interpolatedPrefix(timing.text(), fraction);
                if (localLength > 0) {
                    target = Math.max(target, span.generatedOffsetForPrefix(localLength));
                }
            }
        }
        if (useFallback) {
            target = Math.max(target, fallbackTargetLocked(position));
        }
        return Math.min(target, generatedText.length());
    }

    /** Uses duration ratio after audio ends and speaking-rate budgeting while audio streams. */
    private int fallbackTargetLocked(Duration position) {
        if (audioEnded) {
            if (audioDuration.isZero()) {
                return 0;
            }
            if (position.compareTo(audioDuration) >= 0) {
                return generatedText.length();
            }
            double fraction = seconds(position) / seconds(audioDuration);
            long totalUnits = spokenUnits(generatedText);
            return snapToBoundary(
                    generatedText, prefixForUnits(generatedText, totalUnits * fraction));
        }
        double budgetUnits = seconds(position) * STREAMING_UNITS_PER_SECOND;
        return snapToBoundary(generatedText, prefixForUnits(generatedText, budgetUnits));
    }

    /** Interpolates by spoken code-point weight, then moves Latin cuts back to a clean boundary. */
    private static int interpolatedPrefix(String text, double fraction) {
        if (fraction <= 0.0 || text.isEmpty()) {
            return 0;
        }
        if (fraction >= 1.0) {
            return text.length();
        }
        int prefix = prefixForUnits(text, spokenUnits(text) * fraction);
        return snapToBoundary(text, prefix);
    }

    /** Takes only whole code points whose cumulative speaking cost fits the supplied budget. */
    private static int prefixForUnits(CharSequence text, double budgetUnits) {
        int index = 0;
        long usedUnits = 0;
        while (index < text.length()) {
            int codePoint = Character.codePointAt(text, index);
            long codePointUnits = unitsFor(codePoint);
            if (usedUnits + codePointUnits > budgetUnits) {
                break;
            }
            usedUnits += codePointUnits;
            index += Character.charCount(codePoint);
        }
        return index;
    }

    /** Moves cuts out of Latin words and surrogate pairs while preserving CJK/emoji code points. */
    private static int snapToBoundary(CharSequence text, int requestedIndex) {
        int index = Math.max(0, Math.min(requestedIndex, text.length()));
        if (index > 0
                && index < text.length()
                && Character.isHighSurrogate(text.charAt(index - 1))
                && Character.isLowSurrogate(text.charAt(index))) {
            index--;
        }
        while (index > 0 && !isCleanBoundary(text, index)) {
            index -= Character.charCount(Character.codePointBefore(text, index));
        }
        return index;
    }

    /** Defines stable cut points without treating supplementary characters as two independent chars. */
    private static boolean isCleanBoundary(CharSequence text, int index) {
        if (index <= 0 || index >= text.length()) {
            return true;
        }
        if (Character.isHighSurrogate(text.charAt(index - 1))
                && Character.isLowSurrogate(text.charAt(index))) {
            return false;
        }
        int previous = Character.codePointBefore(text, index);
        int next = Character.codePointAt(text, index);
        if (isCjk(previous) || isCjk(next)) {
            return true;
        }
        if (Character.isWhitespace(previous)
                || Character.isWhitespace(next)
                || isPunctuation(previous)
                || isPunctuation(next)) {
            return true;
        }
        return !isWordCodePoint(previous) || !isWordCodePoint(next);
    }

    /**
     * Resolves only the unmapped suffix against a whitespace-normalized haystack, preserving
     * exact generated offsets and prefix interpolation maps. Once text has ended, spans that still
     * do not match are skipped so later spans can map and fallback pacing can advance.
     */
    private void mapPendingTimedSpansLocked() {
        if (nextUnmappedSpan >= timedSpans.size()) {
            return;
        }
        NormalizedText haystack = normalizeText(generatedText);
        while (nextUnmappedSpan < timedSpans.size()) {
            TimedSpan span = timedSpans.get(nextUnmappedSpan);
            String needle = normalizeWhitespace(span.timing.text());
            if (needle.isEmpty()) {
                span.start = mappingCursor;
                span.end = mappingCursor;
                span.timingToGenerated = new int[] {mappingCursor};
                nextUnmappedSpan++;
                continue;
            }
            int searchFrom = normalizedIndexAtOrAfter(haystack, mappingCursor);
            int match = haystack.text.indexOf(needle, searchFrom);
            if (match < 0) {
                if (textEnded) {
                    span.skipped = true;
                    nextUnmappedSpan++;
                    continue;
                }
                return;
            }
            int start = haystack.starts[match];
            int matchEndNormalized = match + needle.length();
            int end = haystack.ends[matchEndNormalized - 1];
            span.start = start;
            span.end = end;
            span.timingToGenerated =
                    buildTimingMapping(span.timing.text(), generatedText, start, end);
            mappingCursor = end;
            nextUnmappedSpan++;
        }
    }

    /** Collapses whitespace runs to one space while retaining original offsets per normalized char. */
    private static NormalizedText normalizeText(CharSequence source) {
        int length = source.length();
        StringBuilder normalized = new StringBuilder(length);
        int[] starts = new int[length];
        int[] ends = new int[length];
        int count = 0;
        int index = 0;
        while (index < length) {
            char current = source.charAt(index);
            if (Character.isWhitespace(current)) {
                int runStart = index;
                while (index < length && Character.isWhitespace(source.charAt(index))) {
                    index++;
                }
                normalized.append(' ');
                starts[count] = runStart;
                ends[count] = index;
                count++;
            } else {
                normalized.append(current);
                starts[count] = index;
                ends[count] = index + 1;
                count++;
                index++;
            }
        }
        return new NormalizedText(
                normalized.toString(),
                Arrays.copyOf(starts, count),
                Arrays.copyOf(ends, count));
    }

    /** Normalizes span timing text with the same whitespace-collapse rule as the haystack. */
    private static String normalizeWhitespace(CharSequence text) {
        StringBuilder normalized = new StringBuilder(text.length());
        boolean inWhitespace = false;
        for (int index = 0; index < text.length(); index++) {
            char current = text.charAt(index);
            if (Character.isWhitespace(current)) {
                if (!inWhitespace) {
                    normalized.append(' ');
                    inWhitespace = true;
                }
            } else {
                normalized.append(current);
                inWhitespace = false;
            }
        }
        return normalized.toString();
    }

    /** Maps an original generated-text cursor to the first normalized character ending past it. */
    private static int normalizedIndexAtOrAfter(NormalizedText text, int originalOffset) {
        int low = 0;
        int high = text.ends.length;
        while (low < high) {
            int middle = (low + high) >>> 1;
            if (text.ends[middle] <= originalOffset) {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        return low;
    }

    /** Builds timing-text prefix -> generated-text offset map across any whitespace run widths. */
    private static int[] buildTimingMapping(
            String timingText, CharSequence generatedText, int start, int end) {
        int[] mapping = new int[timingText.length() + 1];
        mapping[0] = start;
        int timingIndex = 0;
        int generatedIndex = start;
        while (timingIndex < timingText.length()) {
            char current = timingText.charAt(timingIndex);
            if (Character.isWhitespace(current)) {
                int timingEnd = timingIndex;
                while (timingEnd < timingText.length()
                        && Character.isWhitespace(timingText.charAt(timingEnd))) {
                    timingEnd++;
                }
                int generatedEnd = generatedIndex;
                while (generatedEnd < end
                        && Character.isWhitespace(generatedText.charAt(generatedEnd))) {
                    generatedEnd++;
                }
                for (int prefix = timingIndex + 1; prefix <= timingEnd; prefix++) {
                    mapping[prefix] = generatedEnd;
                }
                timingIndex = timingEnd;
                generatedIndex = generatedEnd;
            } else {
                timingIndex++;
                generatedIndex++;
                mapping[timingIndex] = Math.min(generatedIndex, end);
            }
        }
        mapping[mapping.length - 1] = end;
        return mapping;
    }

    /** Queues one ordered caption operation for lock-free dispatch. */
    private void enqueueOutputLocked(String text, boolean finalTranscript) {
        outbound.add(new OutputAction(text, finalTranscript));
    }

    /** Dispatches queued caption actions in FIFO order without holding the synchronizer lock. */
    private void dispatchOutbound() {
        dispatchLock.lock();
        try {
            OutputAction action;
            while ((action = outbound.poll()) != null) {
                outputTail.send(action.text, action.finalTranscript);
            }
        } finally {
            dispatchLock.unlock();
        }
    }

    /** Waits for every accepted caption write and the terminal flush before history commit. */
    public void awaitOutput() {
        dispatchOutbound();
        outputTail.await();
    }

    /** Rejects use before the first beginSegment while allowing all late calls after finish. */
    private void ensureActiveLocked() {
        if (!segmentActive) {
            throw new IllegalStateException("No active segment; call beginSegment() first");
        }
    }

    /** Prevents audio chunks from being appended after the duration timeline was declared complete. */
    private void ensureAudioInputOpenLocked() {
        if (audioEnded) {
            throw new IllegalStateException("Audio input has ended");
        }
    }

    /** Converts a non-negative duration to seconds without Duration.toNanos() overflow. */
    private static double seconds(Duration duration) {
        return duration.getSeconds() + duration.getNano() / 1_000_000_000.0;
    }

    /** Validates the external time contract at the API boundary. */
    private static void requireNonNegative(Duration duration, String name) {
        if (duration.isNegative()) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
    }

    /** Sums integer speaking weights so ratio calculations never depend on UTF-16 code-unit counts. */
    private static long spokenUnits(CharSequence text) {
        long units = 0;
        for (int index = 0; index < text.length();) {
            int codePoint = Character.codePointAt(text, index);
            units += unitsFor(codePoint);
            index += Character.charCount(codePoint);
        }
        return units;
    }

    /** Gives CJK code points the exact relative cost implied by 14 Latin versus 4.5 CJK chars/sec. */
    private static long unitsFor(int codePoint) {
        return isCjk(codePoint) ? CJK_UNITS : LATIN_UNITS;
    }

    /** Recognizes CJK scripts and their common punctuation without classifying emoji as CJK. */
    private static boolean isCjk(int codePoint) {
        Character.UnicodeScript script = Character.UnicodeScript.of(codePoint);
        return script == Character.UnicodeScript.HAN
                || script == Character.UnicodeScript.HIRAGANA
                || script == Character.UnicodeScript.KATAKANA
                || script == Character.UnicodeScript.HANGUL
                || codePoint >= 0x3000 && codePoint <= 0x303F
                || codePoint >= 0xFE30 && codePoint <= 0xFE4F
                || codePoint >= 0xFF01 && codePoint <= 0xFF0F
                || codePoint >= 0xFF1A && codePoint <= 0xFF20
                || codePoint >= 0xFF3B && codePoint <= 0xFF40
                || codePoint >= 0xFF5B && codePoint <= 0xFF65;
    }

    /** Keeps apostrophes inside words while treating other punctuation as a preferred cut point. */
    private static boolean isWordCodePoint(int codePoint) {
        return !isCjk(codePoint)
                && (Character.isLetterOrDigit(codePoint) || codePoint == '\'' || codePoint == 0x2019);
    }

    /** Identifies Unicode punctuation for deterministic word-boundary snapping. */
    private static boolean isPunctuation(int codePoint) {
        return switch (Character.getType(codePoint)) {
            case Character.CONNECTOR_PUNCTUATION,
                    Character.DASH_PUNCTUATION,
                    Character.START_PUNCTUATION,
                    Character.END_PUNCTUATION,
                    Character.INITIAL_QUOTE_PUNCTUATION,
                    Character.FINAL_QUOTE_PUNCTUATION,
                    Character.OTHER_PUNCTUATION -> true;
            default -> false;
        };
    }

    /** The exact caption/commit prefix and the caller-supplied terminal playhead position. */
    public record SynchronizationResult(String committedText, boolean interrupted, Duration playedPosition) {
        public SynchronizationResult {
            Objects.requireNonNull(committedText, "committedText");
            Objects.requireNonNull(playedPosition, "playedPosition");
            requireNonNegative(playedPosition, "playedPosition");
        }
    }

    /** A provider interval and its resolved half-open range in append-only generated text. */
    private static final class TimedSpan {
        private final Tts.TimedText timing;
        private int start = -1;
        private int end = -1;
        private int[] timingToGenerated;
        private boolean skipped;

        private TimedSpan(Tts.TimedText timing) {
            this.timing = timing;
        }

        private boolean mapped() {
            return start >= 0;
        }

        private int generatedOffsetForPrefix(int timingPrefixLength) {
            if (timingToGenerated == null) {
                return Math.min(end, start + timingPrefixLength);
            }
            int index = Math.max(0, Math.min(
                    timingPrefixLength, timingToGenerated.length - 1));
            return timingToGenerated[index];
        }
    }

    private record NormalizedText(String text, int[] starts, int[] ends) {
    }

    private record OutputAction(String text, boolean finalTranscript) {
    }
}
