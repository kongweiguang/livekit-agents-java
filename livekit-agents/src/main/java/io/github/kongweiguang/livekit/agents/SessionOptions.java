/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Immutable session configuration with optional providers and agent-level overrides.
 *
 * <p>Provider presence is validated against the effective agent and turn mode when a session
 * starts, rather than requiring every provider for manual or text-only configurations.
 */
public final class SessionOptions {
    private final Vad vad;
    private final Stt stt;
    private final Llm llm;
    private final Tts tts;
    private final TurnMode turnMode;
    private final TurnDetector turnDetector;
    private final SttOptions sttOptions;
    private final TtsOptions ttsOptions;
    private final EndpointingOptions endpointing;
    private final InterruptionOptions interruption;
    private final Duration userAwayTimeout;
    private final Duration sessionCloseTimeout;
    private final Clock clock;

    private SessionOptions(Builder builder) {
        this.vad = builder.vad;
        this.stt = builder.stt;
        this.llm = builder.llm;
        this.tts = builder.tts;
        this.turnMode = builder.turnMode;
        this.turnDetector = builder.turnDetector;
        this.sttOptions = builder.sttOptions;
        this.ttsOptions = builder.ttsOptions;
        this.endpointing = builder.endpointing;
        this.interruption = builder.interruption;
        this.userAwayTimeout = builder.userAwayTimeout;
        this.sessionCloseTimeout = builder.sessionCloseTimeout;
        this.clock = builder.clock;
    }

    /** Creates an empty builder whose providers may be supplied here or by an agent. */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns the session VAD, if configured. */
    public Optional<Vad> vad() {
        return Optional.ofNullable(vad);
    }

    /** Returns the session STT, if configured. */
    public Optional<Stt> stt() {
        return Optional.ofNullable(stt);
    }

    /** Returns the session LLM, if configured. */
    public Optional<Llm> llm() {
        return Optional.ofNullable(llm);
    }

    /** Returns the session TTS, if configured. */
    public Optional<Tts> tts() {
        return Optional.ofNullable(tts);
    }

    /** Returns the default user-turn source. */
    public TurnMode turnMode() {
        return turnMode;
    }

    /** Returns the semantic endpointing detector, if configured. */
    public Optional<TurnDetector> turnDetector() {
        return Optional.ofNullable(turnDetector);
    }

    /** Returns the default STT options; an agent may override them per activity. */
    public SttOptions sttOptions() {
        return sttOptions;
    }

    /** Returns the default TTS options; an agent may override them per activity. */
    public TtsOptions ttsOptions() {
        return ttsOptions;
    }

    /** Returns fixed endpointing limits. */
    public EndpointingOptions endpointing() {
        return endpointing;
    }

    /** Returns interruption policy. */
    public InterruptionOptions interruption() {
        return interruption;
    }

    /** Returns the remote-user away timeout. */
    public Duration userAwayTimeout() {
        return userAwayTimeout;
    }

    /** Returns the upper bound for owned-task drainage during close. */
    public Duration sessionCloseTimeout() {
        return sessionCloseTimeout;
    }

    /** Wall clock used for timeouts and deterministic tests; monotonic scheduling stays internal. */
    public Clock clock() {
        return clock;
    }

    /** Copies this configuration, including absent providers, into a mutable builder. */
    public Builder toBuilder() {
        return new Builder()
                .vad(vad)
                .stt(stt)
                .llm(llm)
                .tts(tts)
                .turnMode(turnMode)
                .turnDetector(turnDetector)
                .sttOptions(sttOptions)
                .ttsOptions(ttsOptions)
                .endpointing(endpointing)
                .interruption(interruption)
                .userAwayTimeout(userAwayTimeout)
                .sessionCloseTimeout(sessionCloseTimeout)
                .clock(clock);
    }

    public static final class Builder {
        private Vad vad;
        private Stt stt;
        private Llm llm;
        private Tts tts;
        private TurnMode turnMode = TurnMode.VAD;
        private TurnDetector turnDetector;
        private SttOptions sttOptions = SttOptions.defaults();
        private TtsOptions ttsOptions = TtsOptions.defaults();
        private EndpointingOptions endpointing = EndpointingOptions.defaults();
        private InterruptionOptions interruption = InterruptionOptions.defaults();
        private Duration userAwayTimeout = Duration.ofSeconds(15);
        private Duration sessionCloseTimeout = Duration.ofSeconds(5);
        private Clock clock = Clock.systemUTC();

        private Builder() {
        }

        /** Sets the VAD; {@code null} clears it so an agent or explicit absence can be used. */
        public Builder vad(Vad vad) {
            this.vad = vad;
            return this;
        }

        /** Sets the STT; {@code null} clears it so an agent or explicit absence can be used. */
        public Builder stt(Stt stt) {
            this.stt = stt;
            return this;
        }

        /** Sets the LLM; {@code null} clears it so an agent or explicit absence can be used. */
        public Builder llm(Llm llm) {
            this.llm = llm;
            return this;
        }

        /** Sets the TTS; {@code null} clears it so an agent or explicit absence can be used. */
        public Builder tts(Tts tts) {
            this.tts = tts;
            return this;
        }

        /** Sets the default user-turn source. */
        public Builder turnMode(TurnMode turnMode) {
            this.turnMode = Objects.requireNonNull(turnMode, "turnMode");
            return this;
        }

        /** Sets the EOU detector; {@code null} clears it. */
        public Builder turnDetector(TurnDetector turnDetector) {
            this.turnDetector = turnDetector;
            return this;
        }

        /** Sets default STT recognition options; an agent may override them per activity. */
        public Builder sttOptions(SttOptions sttOptions) {
            this.sttOptions = Objects.requireNonNull(sttOptions, "sttOptions");
            return this;
        }

        /** Sets default TTS synthesis options; an agent may override them per activity. */
        public Builder ttsOptions(TtsOptions ttsOptions) {
            this.ttsOptions = Objects.requireNonNull(ttsOptions, "ttsOptions");
            return this;
        }

        /** Sets fixed endpointing limits. */
        public Builder endpointing(EndpointingOptions endpointing) {
            this.endpointing = Objects.requireNonNull(endpointing, "endpointing");
            return this;
        }

        /** Sets interruption policy. */
        public Builder interruption(InterruptionOptions interruption) {
            this.interruption = Objects.requireNonNull(interruption, "interruption");
            return this;
        }

        /** Sets the positive remote-user away timeout. */
        public Builder userAwayTimeout(Duration userAwayTimeout) {
            this.userAwayTimeout = Objects.requireNonNull(userAwayTimeout, "userAwayTimeout");
            return this;
        }

        /** Sets the positive owned-task close timeout. */
        public Builder sessionCloseTimeout(Duration sessionCloseTimeout) {
            this.sessionCloseTimeout = Objects.requireNonNull(
                    sessionCloseTimeout, "sessionCloseTimeout");
            return this;
        }

        /**
         * Supplies a deterministic clock for in-package tests.
         *
         * <p>Package-private on purpose: production callers should not depend on injectable wall
         * time, and keeping it out of the public surface avoids accidental clock coupling.
         */
        Builder clock(Clock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return this;
        }

        /**
         * Builds without requiring all providers; numeric limits, timeouts, and session-level EOU
         * configuration are still validated here and effective agent overrides at session start.
         */
        public SessionOptions build() {
            if (turnMode == TurnMode.EOU && turnDetector == null) {
                throw new AgentConfigurationException("turnDetector is required for TurnMode.EOU");
            }
            requirePositive(userAwayTimeout, "userAwayTimeout");
            requirePositive(sessionCloseTimeout, "sessionCloseTimeout");
            return new SessionOptions(this);
        }

        /** Rejects zero and negative durations before they reach runtime wait logic. */
        private static void requirePositive(Duration value, String name) {
            if (value.isNegative() || value.isZero()) {
                throw new IllegalArgumentException(name + " must be positive");
            }
        }
    }
}
