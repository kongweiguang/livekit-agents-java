/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.model;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.Objects;

/** Streaming voice-activity detector; implementations own one stream per open call. */
public interface Vad {

    VadStream openStream(CancellationToken cancellationToken);

    default Capabilities capabilities() {
        return new Capabilities(true, false, false);
    }

    /** Describes optional provider behavior without constraining the core event contract. */
    record Capabilities(
            boolean streaming, boolean inferenceDoneEvents, boolean rawSilenceTracking) {
        /** Compatibility constructor when raw silence/speech accumulation is not tracked. */
        public Capabilities(boolean streaming, boolean inferenceDoneEvents) {
            this(streaming, inferenceDoneEvents, false);
        }
    }

    /**
     * Push-based VAD stream. Input and event consumption may occur on different virtual threads;
     * close must abort blocked operations and is idempotent.
     */
    interface VadStream extends AutoCloseable {
        void pushFrame(AudioFrame frame);

        /** Drains pending complete windows while keeping the stream active and state intact. */
        void flush();

        /** Marks input complete; accepted tail events must remain drainable. */
        void endInput();

        /**
         * Resets internal detector state, smoothing filters, and sample counters without closing.
         *
         * <p>Defaults to {@link #flush()} for legacy providers that have not separated reset from
         * flush.
         */
        default void reset() {
            flush();
        }

        AsyncStream<VadEvent> events();

        @Override
        void close();
    }

    /**
     * A sample-indexed VAD event carrying speech/silence state, accumulated durations, and raw
     * pre-hysteresis accumulation for speculative EOT triggering.
     */
    record VadEvent(
            Type type,
            long sampleIndex,
            Duration timestamp,
            double probability,
            boolean speaking,
            Duration speechDuration,
            Duration silenceDuration,
            Duration rawAccumulatedSpeech,
            Duration rawAccumulatedSilence,
            Duration inferenceDuration) {
        public VadEvent {
            Objects.requireNonNull(type, "type");
            if (sampleIndex < 0) {
                throw new IllegalArgumentException("sampleIndex must not be negative");
            }
            Objects.requireNonNull(timestamp, "timestamp");
            if (timestamp.isNegative()) {
                throw new IllegalArgumentException("timestamp must not be negative");
            }
            if (!Double.isFinite(probability) || probability < 0.0 || probability > 1.0) {
                throw new IllegalArgumentException("probability must be between 0.0 and 1.0");
            }
            Objects.requireNonNull(speechDuration, "speechDuration");
            if (speechDuration.isNegative()) {
                throw new IllegalArgumentException("speechDuration must not be negative");
            }
            Objects.requireNonNull(silenceDuration, "silenceDuration");
            if (silenceDuration.isNegative()) {
                throw new IllegalArgumentException("silenceDuration must not be negative");
            }
            Objects.requireNonNull(rawAccumulatedSpeech, "rawAccumulatedSpeech");
            if (rawAccumulatedSpeech.isNegative()) {
                throw new IllegalArgumentException("rawAccumulatedSpeech must not be negative");
            }
            Objects.requireNonNull(rawAccumulatedSilence, "rawAccumulatedSilence");
            if (rawAccumulatedSilence.isNegative()) {
                throw new IllegalArgumentException("rawAccumulatedSilence must not be negative");
            }
            Objects.requireNonNull(inferenceDuration, "inferenceDuration");
            if (inferenceDuration.isNegative()) {
                throw new IllegalArgumentException("inferenceDuration must not be negative");
            }
        }

        public VadEvent(Type type) {
            this(type, Duration.ZERO, 0.0, Duration.ZERO);
        }

        public VadEvent(Type type, Duration timestamp) {
            this(type, timestamp, 0.0, Duration.ZERO);
        }

        public VadEvent(Type type, Duration timestamp, double probability) {
            this(type, timestamp, probability, Duration.ZERO);
        }

        public VadEvent(Type type, Duration timestamp, Duration speechDuration) {
            this(type, timestamp, 0.0, speechDuration);
        }

        /** Legacy 4-argument constructor kept for providers without sample/raw-silence tracking. */
        public VadEvent(Type type, Duration timestamp, double probability, Duration speechDuration) {
            this(
                    type,
                    0L,
                    timestamp,
                    probability,
                    type == Type.START_OF_SPEECH,
                    speechDuration,
                    Duration.ZERO,
                    Duration.ZERO,
                    Duration.ZERO,
                    Duration.ZERO);
        }

        public enum Type {
            START_OF_SPEECH,
            INFERENCE_DONE,
            END_OF_SPEECH
        }
    }
}
