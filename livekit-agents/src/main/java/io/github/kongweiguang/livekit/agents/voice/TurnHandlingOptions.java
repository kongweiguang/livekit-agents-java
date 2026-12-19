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
 *
 * <p><strong>Defaults:</strong>
 * <ul>
 *   <li>{@link #turnMode()}: {@link TurnMode#AUTO}
 *   <li>{@link #turnDetector()}: empty (no streaming EOT detector)
 *   <li>{@link #endpointingOverride()}: empty (resolves to {@link EndpointingOptions#streamingDefaults()}
 *       when effective mode is {@link TurnMode#EOT}, otherwise {@link EndpointingOptions#defaults()})
 *   <li>{@link #interruption()}: {@link InterruptionOptions#defaults()}
 *   <li>{@link #preemptiveGeneration()}: {@code false}
 *   <li>{@link #eotMinSilenceDuration()}: 200 ms
 *   <li>{@link #eotPredictionTimeout()}: 1 s
 * </ul>
 *
 * <p><strong>{@code AUTO} resolution:</strong> When {@link #turnMode()} is {@link TurnMode#AUTO},
 * the runtime selects {@link TurnMode#EOT} if an effective {@link TurnDetector} is configured,
 * {@link TurnMode#VAD} if a VAD provider is available without a turn detector, and
 * {@link TurnMode#STT} otherwise.
 */
public final class TurnHandlingOptions {
    private static final Duration DEFAULT_EOT_MIN_SILENCE = Duration.ofMillis(200);
    private static final Duration DEFAULT_EOT_PREDICTION_TIMEOUT = Duration.ofSeconds(1);

    private final TurnMode turnMode;
    private final TurnDetector turnDetector;
    private final EndpointingOptions endpointing;
    private final InterruptionOptions interruption;
    private final boolean preemptiveGeneration;
    private final Duration eotMinSilenceDuration;
    private final Duration eotPredictionTimeout;

    private TurnHandlingOptions(Builder builder) {
        this.turnMode = builder.turnMode;
        this.turnDetector = builder.turnDetector;
        this.endpointing = builder.endpointing;
        this.interruption = builder.interruption;
        this.preemptiveGeneration = builder.preemptiveGeneration;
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

    /**
     * Returns whether side-effect-free speculative LLM pre-generation is enabled. Only takes
     * effect when the effective LLM implements {@link io.github.kongweiguang.livekit.agents.model.SpeculativeLlm}
     * and the active agent does not supply a custom {@code llmNode}.
     */
    public boolean preemptiveGeneration() {
        return preemptiveGeneration;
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
                .eotMinSilenceDuration(eotMinSilenceDuration)
                .eotPredictionTimeout(eotPredictionTimeout);
    }

    /** Builder for immutable {@link TurnHandlingOptions} instances. */
    public static final class Builder {
        private TurnMode turnMode = TurnMode.AUTO;
        private TurnDetector turnDetector;
        private EndpointingOptions endpointing;
        private InterruptionOptions interruption = InterruptionOptions.defaults();
        private boolean preemptiveGeneration;
        private Duration eotMinSilenceDuration = DEFAULT_EOT_MIN_SILENCE;
        private Duration eotPredictionTimeout = DEFAULT_EOT_PREDICTION_TIMEOUT;

        private Builder() {
        }

        /** Sets the requested turn mode; defaults to {@link TurnMode#AUTO}. */
        public Builder turnMode(TurnMode turnMode) {
            this.turnMode = Objects.requireNonNull(turnMode, "turnMode");
            return this;
        }

        /** Sets the optional streaming audio EOT detector; required when mode is {@link TurnMode#EOT}. */
        public Builder turnDetector(TurnDetector turnDetector) {
            this.turnDetector = turnDetector;
            return this;
        }

        /** Overrides default endpointing delays; {@code null} selects mode-specific defaults. */
        public Builder endpointing(EndpointingOptions endpointing) {
            this.endpointing = endpointing;
            return this;
        }

        /** Sets barge-in, false-interruption recovery, and backchannel suppression options. */
        public Builder interruption(InterruptionOptions interruption) {
            this.interruption = Objects.requireNonNull(interruption, "interruption");
            return this;
        }

        /**
         * Enables speculative LLM pre-generation on preflight/final updates before formal commit.
         * Requires a {@link io.github.kongweiguang.livekit.agents.model.SpeculativeLlm} provider
         * and no custom {@code llmNode}. Defaults to {@code false}.
         */
        public Builder preemptiveGeneration(boolean preemptiveGeneration) {
            this.preemptiveGeneration = preemptiveGeneration;
            return this;
        }

        /**
         * Sets raw trailing silence required before triggering preemptive EOT inference while the
         * user is still in {@code SPEAKING}. Defaults to 200 ms; must not be negative.
         */
        public Builder eotMinSilenceDuration(Duration eotMinSilenceDuration) {
            this.eotMinSilenceDuration = Objects.requireNonNull(
                    eotMinSilenceDuration, "eotMinSilenceDuration");
            return this;
        }

        /**
         * Sets the hard timeout after which a pending EOT prediction falls back to normal
         * endpointing delays. Defaults to 1 s; must be strictly positive.
         */
        public Builder eotPredictionTimeout(Duration eotPredictionTimeout) {
            this.eotPredictionTimeout = Objects.requireNonNull(
                    eotPredictionTimeout, "eotPredictionTimeout");
            return this;
        }

        /** Validates invariants and builds an immutable {@link TurnHandlingOptions}. */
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
