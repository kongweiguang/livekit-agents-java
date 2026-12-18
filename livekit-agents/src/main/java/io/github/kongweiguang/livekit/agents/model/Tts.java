/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.model;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.model.TtsStreamAdapter;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/** Streaming text-to-speech provider with deterministic PCM geometry. */
public interface Tts {

    TtsStream openStream(TtsOptions options, CancellationToken cancellationToken);

    int sampleRate();

    int numChannels();

    default Capabilities capabilities() {
        return new Capabilities(true, false);
    }

    record Capabilities(boolean streaming, boolean timedText) {
    }

    /** Immutable synthesis settings; providers may map these values to their own voice IDs. */
    record TtsOptions(String language, String voice) {
        public TtsOptions {
            Objects.requireNonNull(language, "language");
            Objects.requireNonNull(voice, "voice");
            if (language.isBlank() || voice.isBlank()) {
                throw new IllegalArgumentException("language and voice must not be blank");
            }
        }

        public static TtsOptions defaults() {
            return new TtsOptions("auto", "default");
        }
    }

    /** Push-based synthesis stream; close aborts pending synthesis and wakes event consumers. */
    interface TtsStream extends AutoCloseable {
        void pushText(String text);

        void flush();

        void endInput();

        AsyncStream<TtsEvent> events();

        @Override
        void close();
    }

    /** Audio or word-timing output belonging to one synthesized segment. */
    sealed interface TtsEvent permits SynthesizedAudio, TimedText {
        int segmentIndex();
    }

    /** PCM audio produced for a segment; {@code lastFrame} marks the segment boundary. */
    record SynthesizedAudio(AudioFrame frame, int segmentIndex, boolean lastFrame)
            implements TtsEvent {
        public SynthesizedAudio {
            Objects.requireNonNull(frame, "frame");
            if (segmentIndex < 0) {
                throw new IllegalArgumentException("segmentIndex must not be negative");
            }
        }

        public SynthesizedAudio(AudioFrame frame, int segmentIndex) {
            this(frame, segmentIndex, false);
        }
    }

    /** Provider-supplied timing for text already represented by synthesized audio. */
    record TimedText(String text, Duration startTime, Duration endTime, int segmentIndex)
            implements TtsEvent {
        public TimedText {
            Objects.requireNonNull(text, "text");
            Objects.requireNonNull(startTime, "startTime");
            Objects.requireNonNull(endTime, "endTime");
            if (startTime.isNegative() || endTime.isNegative() || endTime.compareTo(startTime) < 0) {
                throw new IllegalArgumentException("invalid timed-text interval");
            }
            if (segmentIndex < 0) {
                throw new IllegalArgumentException("segmentIndex must not be negative");
            }
        }
    }

    /** Batch synthesis contract for the sentence-tokenizer adapter. */
    @FunctionalInterface
    interface BatchTts {
        CompletableFuture<AudioFrame> synthesize(
                String text, TtsOptions options, CancellationToken cancellationToken);

        /** Returns the PCM sample rate; providers with another geometry should override this. */
        default int sampleRate() {
            return 24_000;
        }

        /** Returns the PCM channel count; providers with another geometry should override this. */
        default int numChannels() {
            return 1;
        }
    }

    /** Adapts batch synthesis with the built-in low-latency CJK/English tokenizer. */
    static Tts adaptWithTokenizer(BatchTts batchTts) {
        Objects.requireNonNull(batchTts, "batchTts");
        return adaptWithTokenizer(batchTts, SentenceTokenizer.defaultTokenizer());
    }

    /** Adapts batch synthesis with a caller-supplied sentence tokenizer. */
    static Tts adaptWithTokenizer(BatchTts batchTts, SentenceTokenizer tokenizer) {
        return new TtsStreamAdapter(batchTts, tokenizer);
    }
}
