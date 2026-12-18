/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.model;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.Objects;
import java.util.OptionalDouble;
import java.util.concurrent.CompletableFuture;

/**
 * Streaming audio end-of-turn detector contract.
 *
 * <p>Implementations share immutable model weights across sessions and create one isolated
 * {@link Stream} per active audio session. The stream ingests normalized 16 kHz PCM audio
 * continuously, runs asynchronous predictions when silence crosses the preemptive window, and
 * cancels stale predictions immediately when speech resumes.
 */
public interface TurnDetector extends AutoCloseable {

    /** Declares audio and optional multimodal capabilities supported by this detector. */
    Capabilities capabilities();

    /** Opens an isolated per-session stream configured for the normalized input rate. */
    Stream openStream(StreamOptions options, CancellationToken cancellationToken);

    @Override
    default void close() {
    }

    /** Static detector capabilities inspected by the runtime and input pump. */
    record Capabilities(
            boolean streamingAudio,
            boolean supportsChatContext,
            boolean supportsBackchannel,
            int expectedSampleRate) {
        public Capabilities {
            if (expectedSampleRate <= 0) {
                throw new IllegalArgumentException("expectedSampleRate must be positive");
            }
        }
    }

    /** Stream initialization settings. */
    record StreamOptions(int sampleRate, String language) {
        public StreamOptions {
            if (sampleRate <= 0) {
                throw new IllegalArgumentException("sampleRate must be positive");
            }
            language = language == null || language.isBlank() ? null : language.strip();
        }

        public static StreamOptions defaults() {
            return new StreamOptions(16_000, null);
        }
    }

    /** Turn-scoped user speech boundary expressed on the shared monotonic sample timeline. */
    record SpeechBoundary(long turnId, long speechRevision, long sampleIndex, Duration elapsed) {
        public SpeechBoundary {
            if (turnId < 0 || speechRevision < 0 || sampleIndex < 0) {
                throw new IllegalArgumentException("boundary counters must not be negative");
            }
            Objects.requireNonNull(elapsed, "elapsed");
            if (elapsed.isNegative()) {
                throw new IllegalArgumentException("elapsed must not be negative");
            }
        }
    }

    /** Generation-tagged prediction request issued after silence reaches the preemptive threshold. */
    record PredictionRequest(
            long requestId,
            long turnId,
            long speechRevision,
            long turnSamples,
            String language,
            ChatContext recentContext) {
        public PredictionRequest {
            if (requestId < 0 || turnId < 0 || speechRevision < 0 || turnSamples < 0) {
                throw new IllegalArgumentException("request counters must not be negative");
            }
            language = language == null || language.isBlank() ? null : language.strip();
        }
    }

    /** Generation-tagged EOT probability and optional backchannel probability. */
    record Prediction(
            long requestId,
            long turnId,
            long speechRevision,
            double probability,
            OptionalDouble backchannelProbability,
            double threshold,
            Duration inferenceDuration,
            String model) {
        public Prediction {
            if (requestId < 0 || turnId < 0 || speechRevision < 0) {
                throw new IllegalArgumentException("prediction counters must not be negative");
            }
            if (!Double.isFinite(probability) || probability < 0.0 || probability > 1.0) {
                throw new IllegalArgumentException("probability must be between 0.0 and 1.0");
            }
            Objects.requireNonNull(backchannelProbability, "backchannelProbability");
            if (backchannelProbability.isPresent()) {
                double value = backchannelProbability.getAsDouble();
                if (!Double.isFinite(value) || value < 0.0 || value > 1.0) {
                    throw new IllegalArgumentException(
                            "backchannelProbability must be between 0.0 and 1.0");
                }
            }
            if (!Double.isFinite(threshold) || threshold < 0.0 || threshold > 1.0) {
                throw new IllegalArgumentException("threshold must be between 0.0 and 1.0");
            }
            Objects.requireNonNull(inferenceDuration, "inferenceDuration");
            if (inferenceDuration.isNegative()) {
                throw new IllegalArgumentException("inferenceDuration must not be negative");
            }
            Objects.requireNonNull(model, "model");
            if (model.isBlank()) {
                throw new IllegalArgumentException("model must not be blank");
            }
        }
    }

    /** Per-session stateful audio turn-detection stream. */
    interface Stream extends AutoCloseable {
        void pushAudio(AudioFrame frame);

        void onUserSpeechStart(SpeechBoundary boundary);

        void onUserSpeechEnd(SpeechBoundary boundary);

        default void onAgentSpeechStart(long sampleIndex) {
        }

        default void onAgentSpeechEnd(long sampleIndex) {
        }

        CompletableFuture<Prediction> predict(
                PredictionRequest request, CancellationToken cancellationToken);

        void cancelPrediction(long requestId);

        void reset(long turnId);

        @Override
        void close();
    }
}
