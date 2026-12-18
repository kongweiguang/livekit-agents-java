/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.tokenize;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.SentenceTokenizer;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;

/** Pure-Java streaming sentence tokenizer for English, CJK, and mixed-language text. */
public final class BasicSentenceTokenizer implements SentenceTokenizer {
    private static final int DEFAULT_MIN_SENTENCE_LENGTH = 12;

    private final int minSentenceLength;

    /** Creates a tokenizer whose default English minimum is twelve code points. */
    public BasicSentenceTokenizer() {
        this(DEFAULT_MIN_SENTENCE_LENGTH);
    }

    /**
     * Creates a tokenizer with a non-negative minimum for streamed non-CJK chunks.
     *
     * <p>The minimum coalesces short English fragments rather than delaying CJK punctuation.
     * Flush and end-of-input always release the remainder regardless of this threshold.
     */
    public BasicSentenceTokenizer(int minSentenceLength) {
        if (minSentenceLength < 0) {
            throw new IllegalArgumentException("minSentenceLength must not be negative");
        }
        this.minSentenceLength = minSentenceLength;
    }

    @Override
    public Stream openStream() {
        return new BasicStream(minSentenceLength);
    }

    /** One owned tokenizer buffer and its bounded, single-consumer sentence channel. */
    private static final class BasicStream implements Stream {
        private static final Set<String> ABBREVIATIONS = Set.of(
                "mr.", "mrs.", "ms.", "dr.", "prof.", "sr.", "jr.", "st.",
                "vs.", "etc.", "e.g.", "i.e.", "u.s.", "ph.d.", "inc.",
                "ltd.", "co.", "fig.", "no.");
        private static final String CLOSING_CHARACTERS = "\"'’”）)】》」』」";

        private final int minSentenceLength;
        private final AsyncChannel<String> sentences = new AsyncChannel<>(64);
        private final ReentrantLock producerLock = new ReentrantLock();
        private final StringBuilder buffer = new StringBuilder();
        private final AsyncStream<String> view = new SentenceView();

        private int scanIndex;
        private boolean inputEnded;
        private volatile boolean closed;

        private BasicStream(int minSentenceLength) {
            this.minSentenceLength = minSentenceLength;
        }

        @Override
        public void pushText(String text) {
            Objects.requireNonNull(text, "text");
            producerLock.lock();
            try {
                ensureActive();
                if (text.isEmpty()) {
                    return;
                }
                buffer.append(text);
                drain(false);
            } finally {
                producerLock.unlock();
            }
        }

        @Override
        public void flush() {
            producerLock.lock();
            try {
                ensureActive();
                flushLocked();
            } finally {
                producerLock.unlock();
            }
        }

        @Override
        public void endInput() {
            producerLock.lock();
            try {
                ensureOpen();
                if (inputEnded) {
                    return;
                }
                // Set this before emitting so a reentrant producer cannot append after the tail.
                inputEnded = true;
                flushLocked();
                sentences.complete();
            } finally {
                producerLock.unlock();
            }
        }

        @Override
        public AsyncStream<String> sentences() {
            return view;
        }

        @Override
        public void close() {
            closed = true;
            sentences.abort();
        }

        /** Releases complete boundaries and then the unpunctuated tail as one final chunk. */
        private void flushLocked() {
            // Reconsider boundaries previously held back by the minimum or a trailing delta.
            scanIndex = 0;
            drain(true);
            String remainder = clean(buffer.toString());
            buffer.setLength(0);
            scanIndex = 0;
            emit(remainder);
        }

        /**
         * Scans only unexamined text during normal operation; forced drains rescan retained text.
         *
         * <p>A trailing English boundary is revisited when the next delta arrives. This is what
         * prevents a chunk ending in `3.` from being emitted before a following `14` arrives.
         * CJK punctuation is the deliberate low-latency exception and emits immediately.
         */
        private void drain(boolean force) {
            int index = scanIndex;
            while (index < buffer.length()) {
                char current = buffer.charAt(index);
                if (current == '…') {
                    index++;
                    continue;
                }
                if (current == '.') {
                    int ellipsisEnd = ellipsisEnd(index);
                    if (ellipsisEnd >= 0) {
                        index = ellipsisEnd;
                        continue;
                    }
                    if (isProtectedPeriod(index)) {
                        index++;
                        continue;
                    }
                } else if (!isBoundary(current)) {
                    index++;
                    continue;
                }

                int end = boundaryEnd(index);
                if (!force && end == buffer.length() && defersAtDeltaEnd(current)) {
                    scanIndex = index;
                    return;
                }

                String candidate = clean(buffer.substring(0, end));
                if (!force && !candidate.isEmpty() && !containsCjk(candidate)
                        && codePointLength(candidate) < minSentenceLength) {
                    index = end;
                    continue;
                }

                emit(candidate);
                buffer.delete(0, end);
                index = 0;
            }
            scanIndex = index;
        }

        /** Returns the inclusive-exclusive end of a punctuation run and its closing marks. */
        private int boundaryEnd(int punctuationIndex) {
            char punctuation = buffer.charAt(punctuationIndex);
            if (punctuation == '\n') {
                return punctuationIndex + 1;
            }
            int end = punctuationIndex + 1;
            while (end < buffer.length()) {
                char next = buffer.charAt(end);
                if (isClosing(next) || (next != '\n' && isBoundary(next))) {
                    end++;
                    continue;
                }
                break;
            }
            return end;
        }

        /** Protects every dot in an ellipsis run, including a run split across deltas. */
        private int ellipsisEnd(int periodIndex) {
            int start = periodIndex;
            while (start > 0 && buffer.charAt(start - 1) == '.') {
                start--;
            }
            int end = periodIndex + 1;
            while (end < buffer.length() && buffer.charAt(end) == '.') {
                end++;
            }
            return end - start >= 2 ? end : -1;
        }

        /**
         * Treats interior alphanumeric dots as numeric/domain notation and recognizes common
         * abbreviations by their complete token or an unambiguous prefix across stream deltas.
         */
        private boolean isProtectedPeriod(int periodIndex) {
            if (periodIndex > 0 && periodIndex + 1 < buffer.length()
                    && isAsciiAlphaNumeric(buffer.charAt(periodIndex - 1))
                    && isAsciiAlphaNumeric(buffer.charAt(periodIndex + 1))) {
                return true;
            }

            int start = tokenStart(periodIndex);
            String token = buffer.substring(start, periodIndex + 1)
                    .toLowerCase(Locale.ROOT);
            if (token.length() == 2
                    && Character.isLetter(token.charAt(0))
                    && token.charAt(1) == '.') {
                return true;
            }
            for (String abbreviation : ABBREVIATIONS) {
                if (token.equals(abbreviation) || abbreviation.startsWith(token)) {
                    return true;
                }
            }
            return false;
        }

        /** Finds the current whitespace-delimited token without splitting multi-dot acronyms. */
        private int tokenStart(int periodIndex) {
            int start = periodIndex;
            while (start > 0) {
                char previous = buffer.charAt(start - 1);
                if (Character.isWhitespace(previous)
                        || previous == '!'
                        || previous == '?'
                        || isCjkBoundary(previous)) {
                    break;
                }
                start--;
            }
            while (start < periodIndex && !Character.isLetterOrDigit(buffer.charAt(start))) {
                start++;
            }
            return start;
        }

        private boolean defersAtDeltaEnd(char punctuation) {
            return punctuation == '.' || !isCjkBoundary(punctuation) && punctuation != '\n';
        }

        private void emit(String sentence) {
            if (!sentence.isEmpty()) {
                // Closure aborts this bounded wait; normal TTS consumption provides backpressure.
                sentences.send(sentence, CancellationToken.none());
            }
        }

        private void ensureActive() {
            ensureOpen();
            if (inputEnded) {
                throw new IllegalStateException("Sentence tokenizer input has ended");
            }
        }

        private void ensureOpen() {
            if (closed) {
                throw new IllegalStateException("Sentence tokenizer stream is closed");
            }
        }

        private static boolean isBoundary(char value) {
            return value == '.' || value == '!' || value == '?' || value == ';'
                    || value == '\n' || isCjkBoundary(value);
        }

        private static boolean isCjkBoundary(char value) {
            return value == '。' || value == '！' || value == '？' || value == '；';
        }

        private static boolean isClosing(char value) {
            return CLOSING_CHARACTERS.indexOf(value) >= 0;
        }

        private static boolean isAsciiAlphaNumeric(char value) {
            return value >= '0' && value <= '9'
                    || value >= 'A' && value <= 'Z'
                    || value >= 'a' && value <= 'z';
        }

        private static boolean containsCjk(String value) {
            return value.codePoints().anyMatch(BasicStream::isCjkCodePoint);
        }

        private static boolean isCjkCodePoint(int value) {
            Character.UnicodeScript script = Character.UnicodeScript.of(value);
            return script == Character.UnicodeScript.HAN
                    || script == Character.UnicodeScript.HIRAGANA
                    || script == Character.UnicodeScript.KATAKANA
                    || script == Character.UnicodeScript.HANGUL
                    || value == '。' || value == '！' || value == '？' || value == '；';
        }

        private static int codePointLength(String value) {
            return value.codePointCount(0, value.length());
        }

        /** Trims boundaries and collapses delta-independent whitespace to one clean space. */
        private static String clean(String value) {
            StringBuilder cleaned = new StringBuilder(value.length());
            boolean pendingSpace = false;
            for (int offset = 0; offset < value.length();) {
                int codePoint = value.codePointAt(offset);
                offset += Character.charCount(codePoint);
                if (Character.isWhitespace(codePoint)) {
                    pendingSpace = cleaned.length() > 0;
                    continue;
                }
                if (pendingSpace) {
                    cleaned.append(' ');
                    pendingSpace = false;
                }
                cleaned.appendCodePoint(codePoint);
            }
            return cleaned.toString();
        }

        /** Consumer closure owns the whole tokenizer stream, not just its channel. */
        private final class SentenceView implements AsyncStream<String> {
            @Override
            public Optional<String> next() {
                return sentences.next();
            }

            @Override
            public Optional<String> poll(Duration timeout) {
                return sentences.poll(timeout);
            }

            @Override
            public boolean isEnded() {
                return sentences.isEnded();
            }

            @Override
            public void close() {
                BasicStream.this.close();
            }
        }
    }
}
