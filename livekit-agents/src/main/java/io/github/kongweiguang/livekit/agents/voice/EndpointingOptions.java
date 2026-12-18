/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

import java.time.Duration;
import java.util.Objects;

/**
 * Immutable endpointing delay configuration supporting both fixed delays and bounded dynamic EMA.
 */
public record EndpointingOptions(
        Mode mode,
        Duration minDelay,
        Duration maxDelay,
        Duration sttFinalTimeout,
        double alpha) {

    public static final double DEFAULT_ALPHA = 0.9;

    public EndpointingOptions {
        Objects.requireNonNull(mode, "mode");
        Objects.requireNonNull(minDelay, "minDelay");
        Objects.requireNonNull(maxDelay, "maxDelay");
        Objects.requireNonNull(sttFinalTimeout, "sttFinalTimeout");
        if (minDelay.isNegative() || maxDelay.isNegative() || sttFinalTimeout.isNegative()) {
            throw new IllegalArgumentException("endpointing delays must not be negative");
        }
        if (maxDelay.compareTo(minDelay) < 0) {
            throw new IllegalArgumentException(
                    "maxDelay must be greater than or equal to minDelay");
        }
        if (!Double.isFinite(alpha) || alpha < 0.0 || alpha > 1.0) {
            throw new IllegalArgumentException("alpha must be between 0.0 and 1.0");
        }
    }

    /** Endpointing delay adaptation mode. */
    public enum Mode {
        FIXED,
        DYNAMIC
    }

    /** Uses {@code maxDelay} as the STT-final fallback timeout with fixed delays. */
    public static EndpointingOptions fixed(Duration minDelay, Duration maxDelay) {
        return new EndpointingOptions(Mode.FIXED, minDelay, maxDelay, maxDelay, DEFAULT_ALPHA);
    }

    public static EndpointingOptions fixed(
            Duration minDelay, Duration maxDelay, Duration sttFinalTimeout) {
        return new EndpointingOptions(
                Mode.FIXED, minDelay, maxDelay, sttFinalTimeout, DEFAULT_ALPHA);
    }

    /** Bounded dynamic EMA endpointing adapting between {@code minDelay} and {@code maxDelay}. */
    public static EndpointingOptions dynamic(Duration minDelay, Duration maxDelay) {
        return new EndpointingOptions(
                Mode.DYNAMIC, minDelay, maxDelay, maxDelay, DEFAULT_ALPHA);
    }

    public static EndpointingOptions dynamic(
            Duration minDelay, Duration maxDelay, Duration sttFinalTimeout, double alpha) {
        return new EndpointingOptions(Mode.DYNAMIC, minDelay, maxDelay, sttFinalTimeout, alpha);
    }

    /** Default endpointing delays for VAD and STT modes (500 ms to 3 s). */
    public static EndpointingOptions defaults() {
        return fixed(Duration.ofMillis(500), Duration.ofSeconds(3));
    }

    /** Tighter default endpointing delays for streaming audio EOT mode (300 ms to 2.5 s). */
    public static EndpointingOptions streamingDefaults() {
        return fixed(Duration.ofMillis(300), Duration.ofMillis(2500));
    }
}
