/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Immutable session configuration with optional providers, unified {@link TurnHandlingOptions},
 * and agent-level overrides.
 *
 * <p>Provider presence is validated against the effective agent and resolved turn mode when a
 * session starts, rather than requiring every provider for manual or text-only configurations.
 */
public final class SessionOptions {
    private final Vad vad;
    private final Stt stt;
    private final Llm llm;
    private final Tts tts;
    private final TurnHandlingOptions turnHandling;
    private final SttOptions sttOptions;
    private final TtsOptions ttsOptions;
    private final Duration userAwayTimeout;
    private final Duration sessionCloseTimeout;
    private final Clock clock;

    private SessionOptions(Builder builder) {
        this.vad = builder.vad;
        this.stt = builder.stt;
        this.llm = builder.llm;
        this.tts = builder.tts;
        this.turnHandling = builder.turnHandling;
        this.sttOptions = builder.sttOptions;
        this.ttsOptions = builder.ttsOptions;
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

    /** Returns unified turn detection, endpointing, interruption, and pre-generation settings. */
    public TurnHandlingOptions turnHandling() {
        return turnHandling;
    }

    /** Returns the default STT options; an agent may override them per activity. */
    public SttOptions sttOptions() {
        return sttOptions;
    }

    /** Returns the default TTS options; an agent may override them per activity. */
    public TtsOptions ttsOptions() {
        return ttsOptions;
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
                .turnHandling(turnHandling)
                .sttOptions(sttOptions)
                .ttsOptions(ttsOptions)
                .userAwayTimeout(userAwayTimeout)
                .sessionCloseTimeout(sessionCloseTimeout)
                .clock(clock);
    }

    public static final class Builder {
        private Vad vad;
        private Stt stt;
        private Llm llm;
        private Tts tts;
        private TurnHandlingOptions turnHandling = TurnHandlingOptions.defaults();
        private SttOptions sttOptions = SttOptions.defaults();
        private TtsOptions ttsOptions = TtsOptions.defaults();
        private Duration userAwayTimeout = Duration.ofSeconds(15);
        private Duration sessionCloseTimeout = Duration.ofSeconds(5);
        private Clock clock = Clock.systemUTC();

        private Builder() {
        }

        public Builder vad(Vad vad) {
            this.vad = vad;
            return this;
        }

        public Builder stt(Stt stt) {
            this.stt = stt;
            return this;
        }

        public Builder llm(Llm llm) {
            this.llm = llm;
            return this;
        }

        public Builder tts(Tts tts) {
            this.tts = tts;
            return this;
        }

        /** Sets unified turn handling options. */
        public Builder turnHandling(TurnHandlingOptions turnHandling) {
            this.turnHandling = Objects.requireNonNull(turnHandling, "turnHandling");
            return this;
        }

        public Builder sttOptions(SttOptions sttOptions) {
            this.sttOptions = Objects.requireNonNull(sttOptions, "sttOptions");
            return this;
        }

        public Builder ttsOptions(TtsOptions ttsOptions) {
            this.ttsOptions = Objects.requireNonNull(ttsOptions, "ttsOptions");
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

        Builder clock(Clock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return this;
        }

        public SessionOptions build() {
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
