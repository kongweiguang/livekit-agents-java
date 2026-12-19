/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.model;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.model.SttStreamAdapter;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/** Streaming speech-to-text provider with optional interim and speech-boundary events. */
public interface Stt {

    SttStream openStream(SttOptions options, CancellationToken cancellationToken);

    default Capabilities capabilities() {
        return new Capabilities(true, false, false);
    }

    record Capabilities(boolean streaming, boolean interimResults, boolean speechEvents) {
    }

    /** Immutable recognition settings; {@code auto} lets the provider select a language. */
    record SttOptions(String language, boolean interimResults) {
        public SttOptions {
            Objects.requireNonNull(language, "language");
            if (language.isBlank()) {
                throw new IllegalArgumentException("language must not be blank");
            }
        }

        public static SttOptions defaults() {
            return new SttOptions("auto", true);
        }
    }

    /** Push-based recognition stream with the same draining and cancellation rules as VAD. */
    interface SttStream extends AutoCloseable {
        void pushFrame(AudioFrame frame);

        void flush();

        void endInput();

        AsyncStream<SpeechEvent> events();

        @Override
        void close();
    }

    /**
     * Text, confidence, and optional detected language attached to a transcription event.
     *
     * <p>{@code language} is {@code null} when the provider did not report one; the runtime then
     * falls back to the configured STT language so older batch adapters remain compatible.
     */
    record SpeechData(String text, double confidence, String language) {
        public SpeechData {
            Objects.requireNonNull(text, "text");
            if (!Double.isFinite(confidence) || confidence < 0.0 || confidence > 1.0) {
                throw new IllegalArgumentException("confidence must be between 0.0 and 1.0");
            }
            language = language == null || language.isBlank() ? null : language;
        }

        public SpeechData(String text, double confidence) {
            this(text, confidence, null);
        }

        public SpeechData(String text) {
            this(text, 1.0, null);
        }
    }

    /**
     * A recognition transition or transcript update.
     *
     * <p>{@code audioEndSample} carries the exclusive canonical sample end of the recognized
     * segment when supplied by the stream/adapter, or {@code -1} when unknown.
     */
    record SpeechEvent(Type type, SpeechData data, long audioEndSample) {
        public SpeechEvent {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(data, "data");
            if (audioEndSample < -1L) {
                throw new IllegalArgumentException(
                        "audioEndSample must be >= -1: " + audioEndSample);
            }
        }

        public SpeechEvent(Type type, SpeechData data) {
            this(type, data, -1L);
        }

        public SpeechEvent(Type type) {
            this(type, new SpeechData("", 0.0), -1L);
        }

        public static SpeechEvent interim(String text) {
            return new SpeechEvent(Type.INTERIM_TRANSCRIPT, new SpeechData(text));
        }

        public static SpeechEvent finalTranscript(String text) {
            return new SpeechEvent(Type.FINAL_TRANSCRIPT, new SpeechData(text));
        }

        public static SpeechEvent startOfSpeech() {
            return new SpeechEvent(Type.START_OF_SPEECH);
        }

        public static SpeechEvent endOfSpeech() {
            return new SpeechEvent(Type.END_OF_SPEECH);
        }

        public static SpeechEvent preflight(String text) {
            return new SpeechEvent(Type.PREFLIGHT_TRANSCRIPT, new SpeechData(text));
        }

        public enum Type {
            START_OF_SPEECH,
            PREFLIGHT_TRANSCRIPT,
            INTERIM_TRANSCRIPT,
            FINAL_TRANSCRIPT,
            END_OF_SPEECH
        }
    }

    /**
     * Batch recognition contract for the VAD adapter.
     *
     * <p>The adapter combines all frames in one detected utterance into a single frame. The
     * returned future may complete late; cancellation must abort the underlying request.
     */
    @FunctionalInterface
    interface BatchStt {
        CompletableFuture<SpeechData> transcribe(
                AudioFrame audio, SttOptions options, CancellationToken cancellationToken);
    }

    /** Adapts one batch recognizer and a VAD into a streaming, speech-aware STT provider. */
    static Stt adaptWithVad(BatchStt batchStt, Vad vad) {
        return new SttStreamAdapter(batchStt, vad);
    }
}
