/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

import java.time.Duration;
import java.util.Objects;

/** Immutable bounded delays used after VAD or STT reports the end of speech. */
public record EndpointingOptions(
        Duration minDelay, Duration maxDelay, Duration sttFinalTimeout) {

    public EndpointingOptions {
        Objects.requireNonNull(minDelay, "minDelay");
        Objects.requireNonNull(maxDelay, "maxDelay");
        Objects.requireNonNull(sttFinalTimeout, "sttFinalTimeout");
        if (minDelay.isNegative() || maxDelay.isNegative() || sttFinalTimeout.isNegative()) {
            throw new IllegalArgumentException("endpointing delays must not be negative");
        }
        if (maxDelay.compareTo(minDelay) < 0) {
            throw new IllegalArgumentException("maxDelay must be greater than or equal to minDelay");
        }
    }

    /** Uses {@code maxDelay} as the STT-final fallback timeout. */
    public static EndpointingOptions fixed(Duration minDelay, Duration maxDelay) {
        return new EndpointingOptions(minDelay, maxDelay, maxDelay);
    }

    public static EndpointingOptions fixed(
            Duration minDelay, Duration maxDelay, Duration sttFinalTimeout) {
        return new EndpointingOptions(minDelay, maxDelay, sttFinalTimeout);
    }

    public static EndpointingOptions defaults() {
        return fixed(Duration.ofMillis(500), Duration.ofSeconds(3));
    }
}
