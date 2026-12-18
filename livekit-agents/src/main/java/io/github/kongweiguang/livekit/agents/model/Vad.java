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
        return new Capabilities(true, false);
    }

    /** Describes optional provider behavior without constraining the core event contract. */
    record Capabilities(boolean streaming, boolean inferenceDoneEvents) {
    }

    /**
     * Push-based VAD stream. Input and event consumption may occur on different virtual threads;
     * close must abort blocked operations and is idempotent.
     */
    interface VadStream extends AutoCloseable {
        void pushFrame(AudioFrame frame);

        void flush();

        /** Marks input complete; accepted tail events must remain drainable. */
        void endInput();

        AsyncStream<VadEvent> events();

        @Override
        void close();
    }

    /** A timestamped VAD transition or inference result relative to the stream start. */
    record VadEvent(Type type, Duration timestamp, double probability) {
        public VadEvent {
            Objects.requireNonNull(type, "type");
            Objects.requireNonNull(timestamp, "timestamp");
            if (timestamp.isNegative()) {
                throw new IllegalArgumentException("timestamp must not be negative");
            }
            if (!Double.isFinite(probability) || probability < 0.0 || probability > 1.0) {
                throw new IllegalArgumentException("probability must be between 0.0 and 1.0");
            }
        }

        public VadEvent(Type type) {
            this(type, Duration.ZERO, 0.0);
        }

        public VadEvent(Type type, Duration timestamp) {
            this(type, timestamp, 0.0);
        }

        public enum Type {
            START_OF_SPEECH,
            INFERENCE_DONE,
            END_OF_SPEECH
        }
    }
}
