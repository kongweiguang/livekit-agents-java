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

    /**
     * Per-session stateful audio turn-detection stream.
     *
     * <p><strong>Threading:</strong> {@link #pushAudio(AudioFrame)},
     * {@link #onUserSpeechStart(SpeechBoundary)}, {@link #onUserSpeechEnd(SpeechBoundary)},
     * {@link #onAgentSpeechStart(long)}, {@link #onAgentSpeechEnd(long)}, and
     * {@link #reset(long)} may be driven from the runtime's dedicated EOT worker or serialized
     * caller. Implementations must not block the session event loop and must keep
     * {@link #cancelPrediction(long)} and {@link #close()} non-blocking with respect to any
     * in-flight inference so shutdown and speech resumption cannot deadlock.
     *
     * <p><strong>Ownership:</strong> Each stream is isolated to one session attempt and owned by
     * the runtime that called {@link #openStream(StreamOptions, CancellationToken)}. The runtime
     * closes the stream when the attempt ends, on handoff when non-reusable, or when the parent
     * {@link CancellationToken} fires. {@link #close()} must be idempotent.
     *
     * <p><strong>Sample coordinates:</strong> All {@code sampleIndex} and {@code turnSamples}
     * values are expressed on the shared monotonic, normalized 16 kHz mono PCM timeline (zero at
     * session/input-pump start, never reset by wall-clock jumps).
     */
    interface Stream extends AutoCloseable {
        /**
         * Feeds the next contiguous normalized PCM frame on the session's monotonic timeline.
         * Implementations should avoid unbounded buffering and must not retain references to
         * caller-mutated buffers after returning.
         */
        void pushAudio(AudioFrame frame);

        /**
         * Marks the start or resumption of user speech at {@link SpeechBoundary#sampleIndex()}.
         * Implementations must discard audio retention belonging exclusively to earlier turns and
         * invalidate stale pending predictions for prior revisions.
         */
        void onUserSpeechStart(SpeechBoundary boundary);

        /**
         * Marks confirmed end-of-user-speech at {@link SpeechBoundary#sampleIndex()}.
         * {@code boundary.sampleIndex()} represents the speech-end sample on the shared timeline
         * after subtracting confirmed VAD silence.
         */
        void onUserSpeechEnd(SpeechBoundary boundary);

        /** Optional notification that assistant playback started at {@code sampleIndex}. */
        default void onAgentSpeechStart(long sampleIndex) {
        }

        /** Optional notification that assistant playback stopped at {@code sampleIndex}. */
        default void onAgentSpeechEnd(long sampleIndex) {
        }

        /**
         * Starts an asynchronous end-of-turn prediction for {@code request}.
         *
         * <p><strong>Cancellation &amp; completion:</strong> Cancelling either
         * {@code cancellationToken} or invoking {@link #cancelPrediction(long)} must abort work
         * promptly (or discard its result) and complete the returned future normally or with a
         * {@link java.util.concurrent.CancellationException}; it must never remain permanently
         * incomplete. Returned {@link Prediction} counters must echo {@code request.requestId()},
         * {@code request.turnId()}, and {@code request.speechRevision()}.
         */
        CompletableFuture<Prediction> predict(
                PredictionRequest request, CancellationToken cancellationToken);

        /**
         * Best-effort, idempotent cancellation of a previously issued prediction request. Safe to
         * call for unknown or already-completed request IDs.
         */
        void cancelPrediction(long requestId);

        /**
         * Resets turn-scoped state and cancels pending predictions for turns earlier than
         * {@code turnId}, preparing the stream for subsequent speech on the same session timeline.
         */
        void reset(long turnId);

        /**
         * Releases per-session buffers and cancels all outstanding predictions idempotently.
         * Shared model weights owned by the parent {@link TurnDetector} must remain usable for
         * other active streams.
         */
        @Override
        void close();
    }
}
