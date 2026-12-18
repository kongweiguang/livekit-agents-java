/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Maps a deterministic audio playhead to captions and the committed prefix of one speech segment.
 * Timed text annotates append-only generated text; {@link #lock} makes stale clocks monotonic.
 * {@link TextOutput#flush()} is the single terminal caption boundary for each segment.
 */
public final class TranscriptSynchronizer {
    /* Ninths of a Latin character give an exact 14:4.5 Latin/CJK speaking-rate ratio. */
    private static final long LATIN_UNITS = 9;
    private static final long CJK_UNITS = 28;
    private static final double STREAMING_UNITS_PER_SECOND = 14.0 * LATIN_UNITS;

    private final ReentrantLock lock = new ReentrantLock();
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

    /** Appends text and resolves waiting annotations; an unmatched annotation blocks later ones. */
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
            releaseLocked(playhead);
        } finally {
            lock.unlock();
        }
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
    }

    /**
     * Returns the exact caption/commit prefix. Normal completion flushes all text; interruption
     * clamps the due prefix to prior emissions. Zero interruption without emissions emits nothing.
     * Repeated calls return the original result without duplicating output.
     */
    public SynchronizationResult finish(Duration finalPlayedPosition, boolean interrupted) {
        lock.lock();
        try {
            if (finished) {
                return result;
            }
            ensureActiveLocked();
            Objects.requireNonNull(finalPlayedPosition, "finalPlayedPosition");
            requireNonNegative(finalPlayedPosition, "finalPlayedPosition");
            if (interrupted
                    && emittedLength == 0
                    && safePrefixLengthLocked(targetLengthLocked(finalPlayedPosition)) == 0) {
                /* No audible prefix means no caption finalization and no empty history item. */
                SynchronizationResult emptyResult =
                        new SynchronizationResult("", true, finalPlayedPosition);
                result = emptyResult;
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
            SynchronizationResult finishedResult =
                    new SynchronizationResult(committedText, interrupted, finalPlayedPosition);
            result = finishedResult;
            /* Fence re-entrant producers before calling external output code. */
            finished = true;
            if (!delta.isEmpty()) {
                sendLocked(delta, false);
            }
            sendLocked("", true);
            return finishedResult;
        } finally {
            lock.unlock();
        }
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
        sendLocked(delta, false);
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
    /** Releases complete annotated ranges and interpolates only the active sentence/word range. */
    private int timedTargetLocked(Duration position) {
        int target = 0;
        for (TimedSpan span : timedSpans) {
            if (!span.mapped()) {
                /* Never jump over an annotation whose generated-text range is still unknown. */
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
                    target = Math.max(target, span.start + localLength);
                }
            }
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
    /** Resolves only the unmapped suffix; earlier matches remain stable because text is append-only. */
    private void mapPendingTimedSpansLocked() {
        while (nextUnmappedSpan < timedSpans.size()) {
            TimedSpan span = timedSpans.get(nextUnmappedSpan);
            int start = generatedText.indexOf(span.timing.text(), mappingCursor);
            if (start < 0) {
                return;
            }
            span.start = start;
            span.end = start + span.timing.text().length();
            mappingCursor = span.end;
            nextUnmappedSpan++;
        }
    }
    /** Sends one ordered caption operation through the shared asynchronous output tail. */
    private void sendLocked(String text, boolean finalTranscript) {
        outputTail.send(text, finalTranscript);
    }

    /** Waits for every accepted caption write and the terminal flush before history commit. */
    public void awaitOutput() {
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
    /** A provider interval and its resolved half-open range in the append-only generated text. */
    private static final class TimedSpan {
        private final Tts.TimedText timing;
        private int start = -1;
        private int end = -1;
        private TimedSpan(Tts.TimedText timing) {
            this.timing = timing;
        }
        private boolean mapped() {
            return start >= 0;
        }
    }
}
