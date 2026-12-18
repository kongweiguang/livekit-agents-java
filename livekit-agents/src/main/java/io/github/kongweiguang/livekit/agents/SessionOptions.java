/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/** Immutable session configuration; providers are required and agent definitions may override them. */
public final class SessionOptions {
    private final Vad vad;
    private final Stt stt;
    private final Llm llm;
    private final Tts tts;
    private final TurnMode turnMode;
    private final TurnDetector turnDetector;
    private final EndpointingOptions endpointing;
    private final InterruptionOptions interruption;
    private final int maxToolSteps;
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
        this.endpointing = builder.endpointing;
        this.interruption = builder.interruption;
        this.maxToolSteps = builder.maxToolSteps;
        this.userAwayTimeout = builder.userAwayTimeout;
        this.sessionCloseTimeout = builder.sessionCloseTimeout;
        this.clock = builder.clock;
    }

    public static Builder builder() {
        return new Builder();
    }

    public Vad vad() {
        return vad;
    }

    public Stt stt() {
        return stt;
    }

    public Llm llm() {
        return llm;
    }

    public Tts tts() {
        return tts;
    }

    public TurnMode turnMode() {
        return turnMode;
    }

    public Optional<TurnDetector> turnDetector() {
        return Optional.ofNullable(turnDetector);
    }

    public EndpointingOptions endpointing() {
        return endpointing;
    }

    public InterruptionOptions interruption() {
        return interruption;
    }

    public int maxToolSteps() {
        return maxToolSteps;
    }

    public Duration userAwayTimeout() {
        return userAwayTimeout;
    }

    public Duration sessionCloseTimeout() {
        return sessionCloseTimeout;
    }

    /** Wall clock used for timeouts and deterministic tests; monotonic scheduling stays internal. */
    public Clock clock() {
        return clock;
    }

    public Builder toBuilder() {
        return new Builder()
                .vad(vad)
                .stt(stt)
                .llm(llm)
                .tts(tts)
                .turnMode(turnMode)
                .turnDetector(turnDetector)
                .endpointing(endpointing)
                .interruption(interruption)
                .maxToolSteps(maxToolSteps)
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
        private EndpointingOptions endpointing = EndpointingOptions.defaults();
        private InterruptionOptions interruption = InterruptionOptions.defaults();
        private int maxToolSteps = 8;
        private Duration userAwayTimeout = Duration.ofSeconds(15);
        private Duration sessionCloseTimeout = Duration.ofSeconds(5);
        private Clock clock = Clock.systemUTC();

        private Builder() {
        }

        public Builder vad(Vad vad) {
            this.vad = Objects.requireNonNull(vad, "vad");
            return this;
        }

        public Builder stt(Stt stt) {
            this.stt = Objects.requireNonNull(stt, "stt");
            return this;
        }

        public Builder llm(Llm llm) {
            this.llm = Objects.requireNonNull(llm, "llm");
            return this;
        }

        public Builder tts(Tts tts) {
            this.tts = Objects.requireNonNull(tts, "tts");
            return this;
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
            this.endpointing = Objects.requireNonNull(endpointing, "endpointing");
            return this;
        }

        public Builder interruption(InterruptionOptions interruption) {
            this.interruption = Objects.requireNonNull(interruption, "interruption");
            return this;
        }

        public Builder maxToolSteps(int maxToolSteps) {
            this.maxToolSteps = maxToolSteps;
            return this;
        }

        public Builder userAwayTimeout(Duration userAwayTimeout) {
            this.userAwayTimeout = Objects.requireNonNull(userAwayTimeout, "userAwayTimeout");
            return this;
        }

        public Builder sessionCloseTimeout(Duration sessionCloseTimeout) {
            this.sessionCloseTimeout = Objects.requireNonNull(
                    sessionCloseTimeout, "sessionCloseTimeout");
            return this;
        }

        /** Supplies a test clock; production code should normally retain the system default. */
        public Builder clock(Clock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return this;
        }

        public SessionOptions build() {
            if (vad == null || stt == null || llm == null || tts == null) {
                throw new AgentConfigurationException("vad, stt, llm, and tts are required");
            }
            if (turnMode == TurnMode.EOU && turnDetector == null) {
                throw new AgentConfigurationException("turnDetector is required for TurnMode.EOU");
            }
            if (maxToolSteps <= 0) {
                throw new IllegalArgumentException("maxToolSteps must be positive");
            }
            requirePositive(userAwayTimeout, "userAwayTimeout");
            requirePositive(sessionCloseTimeout, "sessionCloseTimeout");
            return new SessionOptions(this);
        }

        private static void requirePositive(Duration value, String name) {
            if (value.isNegative() || value.isZero()) {
                throw new IllegalArgumentException(name + " must be positive");
            }
        }
    }
}
