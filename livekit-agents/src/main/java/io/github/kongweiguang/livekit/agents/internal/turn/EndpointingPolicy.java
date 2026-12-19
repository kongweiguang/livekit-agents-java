/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Resolves effective endpointing delays from {@link EndpointingOptions} and turn pause context.
 *
 * <p>Bridges fixed and {@link DynamicEndpointing} modes under one immutable delay contract,
 * clamps EOT extensions strictly inside {@code [minDelay, maxDelay]}, and forwards speech boundary
 * observations for EMA adaptation.
 */
public final class EndpointingPolicy {
    private EndpointingOptions options;
    private DynamicEndpointing dynamic;
    private Instant timelineOrigin;

    public EndpointingPolicy(EndpointingOptions options) {
        this.options = Objects.requireNonNull(options, "options");
        this.dynamic = options.mode() == EndpointingOptions.Mode.DYNAMIC
                ? new DynamicEndpointing(options)
                : null;
    }

    /** Returns the baseline effective delays without EOT extension. */
    public ResolvedDelays currentDelays() {
        return resolve(PauseContext.none());
    }

    /**
     * Resolves effective {@code minDelay}, {@code maxDelay}, and {@code sttFinalTimeout} for the
     * supplied pause context.
     *
     * <p>When EOT predicts the user has not finished their turn, {@code minDelay} expands to
     * {@code maxDelay}; {@code sttFinalTimeout} is preserved for STT final attribution while
     * callers share the unified {@code maxDelay} hard ceiling.
     */
    public ResolvedDelays resolve(PauseContext context) {
        Objects.requireNonNull(context, "context");
        Duration baseMin = dynamic != null ? dynamic.minDelay() : options.minDelay();
        Duration max = options.maxDelay();
        if (baseMin.compareTo(max) > 0) {
            baseMin = max;
        }
        Duration effectiveMin = context.extendToMaxDelay() ? max : baseMin;
        return new ResolvedDelays(effectiveMin, max, options.sttFinalTimeout());
    }

    /** Updates endpointing options across agent handoff or runtime reconfiguration. */
    public void reconfigure(EndpointingOptions newOptions) {
        Objects.requireNonNull(newOptions, "newOptions");
        this.options = newOptions;
        if (newOptions.mode() == EndpointingOptions.Mode.DYNAMIC) {
            if (dynamic != null) {
                dynamic.updateOptions(newOptions);
            } else {
                dynamic = new DynamicEndpointing(newOptions);
            }
        } else {
            dynamic = null;
        }
    }

    public EndpointingOptions options() {
        return options;
    }

    public Optional<DynamicEndpointing> dynamicEndpointing() {
        return Optional.ofNullable(dynamic);
    }

    public void onUserSpeechStart(Instant startedAt, boolean overlappingAgent) {
        Objects.requireNonNull(startedAt, "startedAt");
        if (dynamic != null) {
            dynamic.onStartOfSpeech(toOffset(startedAt), overlappingAgent);
        }
    }

    public void onUserSpeechEnd(Instant endedAt, Boolean interruption) {
        Objects.requireNonNull(endedAt, "endedAt");
        if (dynamic != null) {
            dynamic.onEndOfSpeech(toOffset(endedAt), interruption);
        }
    }

    public void onAgentSpeechStart(Instant startedAt) {
        Objects.requireNonNull(startedAt, "startedAt");
        if (dynamic != null) {
            dynamic.onStartOfAgentSpeech(toOffset(startedAt));
        }
    }

    public void onAgentSpeechEnd(Instant endedAt) {
        Objects.requireNonNull(endedAt, "endedAt");
        if (dynamic != null) {
            dynamic.onEndOfAgentSpeech(toOffset(endedAt));
        }
    }

    private Duration toOffset(Instant timestamp) {
        if (timelineOrigin == null) {
            timelineOrigin = timestamp;
        }
        return Duration.between(timelineOrigin, timestamp);
    }

    /** Context describing pause-time signals that modulate the endpointing wait window. */
    public record PauseContext(boolean extendToMaxDelay, boolean hasTranscript) {
        public static PauseContext none() {
            return new PauseContext(false, false);
        }
    }

    /** Effective non-negative delay bounds resolved for one endpointing window. */
    public record ResolvedDelays(
            Duration minDelay, Duration maxDelay, Duration sttFinalTimeout) {
        public ResolvedDelays {
            Objects.requireNonNull(minDelay, "minDelay");
            Objects.requireNonNull(maxDelay, "maxDelay");
            Objects.requireNonNull(sttFinalTimeout, "sttFinalTimeout");
            if (minDelay.isNegative() || maxDelay.isNegative() || sttFinalTimeout.isNegative()) {
                throw new IllegalArgumentException("resolved delays must not be negative");
            }
            if (minDelay.compareTo(maxDelay) > 0) {
                throw new IllegalArgumentException("minDelay must not exceed maxDelay");
            }
        }
    }
}
