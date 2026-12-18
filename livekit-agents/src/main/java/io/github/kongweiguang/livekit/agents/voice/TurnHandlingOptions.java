/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

import io.github.kongweiguang.livekit.agents.AgentConfigurationException;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Unified immutable configuration governing turn detection, endpointing, interruption, and
 * speculative reply generation.
 */
public final class TurnHandlingOptions {
    private static final Duration DEFAULT_EOT_MIN_SILENCE = Duration.ofMillis(200);
    private static final Duration DEFAULT_EOT_PREDICTION_TIMEOUT = Duration.ofSeconds(1);

    private final TurnMode turnMode;
    private final TurnDetector turnDetector;
    private final EndpointingOptions endpointing;
    private final InterruptionOptions interruption;
    private final boolean preemptiveGeneration;
    private final boolean preemptiveTts;
    private final Duration eotMinSilenceDuration;
    private final Duration eotPredictionTimeout;

    private TurnHandlingOptions(Builder builder) {
        this.turnMode = builder.turnMode;
        this.turnDetector = builder.turnDetector;
        this.endpointing = builder.endpointing;
        this.interruption = builder.interruption;
        this.preemptiveGeneration = builder.preemptiveGeneration;
        this.preemptiveTts = builder.preemptiveTts;
        this.eotMinSilenceDuration = builder.eotMinSilenceDuration;
        this.eotPredictionTimeout = builder.eotPredictionTimeout;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static TurnHandlingOptions defaults() {
        return builder().build();
    }

    public TurnMode turnMode() {
        return turnMode;
    }

    public Optional<TurnDetector> turnDetector() {
        return Optional.ofNullable(turnDetector);
    }

    /** Returns the explicit endpointing override when supplied, or empty to use mode defaults. */
    public Optional<EndpointingOptions> endpointingOverride() {
        return Optional.ofNullable(endpointing);
    }

    /** Resolves effective endpointing, applying streaming defaults for active EOT mode. */
    public EndpointingOptions resolveEndpointing(TurnMode effectiveMode) {
        Objects.requireNonNull(effectiveMode, "effectiveMode");
        if (endpointing != null) {
            return endpointing;
        }
        return effectiveMode == TurnMode.EOT
                ? EndpointingOptions.streamingDefaults()
                : EndpointingOptions.defaults();
    }

    /** Convenience returning explicit endpointing or standard defaults. */
    public EndpointingOptions endpointing() {
        return resolveEndpointing(turnMode == TurnMode.AUTO && turnDetector != null
                ? TurnMode.EOT
                : turnMode);
    }

    public InterruptionOptions interruption() {
        return interruption;
    }

    public boolean preemptiveGeneration() {
        return preemptiveGeneration;
    }

    public boolean preemptiveTts() {
        return preemptiveTts;
    }

    public Duration eotMinSilenceDuration() {
        return eotMinSilenceDuration;
    }

    public Duration eotPredictionTimeout() {
        return eotPredictionTimeout;
    }

    public Builder toBuilder() {
        return new Builder()
                .turnMode(turnMode)
                .turnDetector(turnDetector)
                .endpointing(endpointing)
                .interruption(interruption)
                .preemptiveGeneration(preemptiveGeneration)
                .preemptiveTts(preemptiveTts)
                .eotMinSilenceDuration(eotMinSilenceDuration)
                .eotPredictionTimeout(eotPredictionTimeout);
    }

    public static final class Builder {
        private TurnMode turnMode = TurnMode.AUTO;
        private TurnDetector turnDetector;
        private EndpointingOptions endpointing;
        private InterruptionOptions interruption = InterruptionOptions.defaults();
        private boolean preemptiveGeneration;
        private boolean preemptiveTts;
        private Duration eotMinSilenceDuration = DEFAULT_EOT_MIN_SILENCE;
        private Duration eotPredictionTimeout = DEFAULT_EOT_PREDICTION_TIMEOUT;

        private Builder() {
        }

        public Builder turnMode(TurnMode turnMode) {
            this.turnMode = Objects.requireNonNull(turnMode, "turnMode");
            return this;
        }

        public Builder turnDetector(TurnDetector turnDetector) {
            this.turnDetector = turnDetector;
            return this;
        }

        public Builder endpointing(EndpointingOptions endpointing) {
            this.endpointing = endpointing;
            return this;
        }

        public Builder interruption(InterruptionOptions interruption) {
            this.interruption = Objects.requireNonNull(interruption, "interruption");
            return this;
        }

        public Builder preemptiveGeneration(boolean preemptiveGeneration) {
            this.preemptiveGeneration = preemptiveGeneration;
            return this;
        }

        public Builder preemptiveTts(boolean preemptiveTts) {
            this.preemptiveTts = preemptiveTts;
            return this;
        }

        public Builder eotMinSilenceDuration(Duration eotMinSilenceDuration) {
            this.eotMinSilenceDuration = Objects.requireNonNull(
                    eotMinSilenceDuration, "eotMinSilenceDuration");
            return this;
        }

        public Builder eotPredictionTimeout(Duration eotPredictionTimeout) {
            this.eotPredictionTimeout = Objects.requireNonNull(
                    eotPredictionTimeout, "eotPredictionTimeout");
            return this;
        }

        public TurnHandlingOptions build() {
            if (turnMode == TurnMode.EOT && turnDetector == null) {
                throw new AgentConfigurationException(
                        "turnDetector is required for TurnMode.EOT");
            }
            if (eotMinSilenceDuration.isNegative()) {
                throw new IllegalArgumentException("eotMinSilenceDuration must not be negative");
            }
            if (eotPredictionTimeout.isNegative() || eotPredictionTimeout.isZero()) {
                throw new IllegalArgumentException("eotPredictionTimeout must be positive");
            }
            return new TurnHandlingOptions(this);
        }
    }
}
