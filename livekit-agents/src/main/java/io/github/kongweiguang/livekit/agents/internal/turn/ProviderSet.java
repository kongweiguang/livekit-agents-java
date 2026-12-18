/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.util.Objects;

/** Single source for effective agent-over-session provider and configuration values. */
public record ProviderSet(
        Vad vad,
        Stt stt,
        Llm llm,
        Tts tts,
        TurnMode mode,
        EndpointingOptions endpointing,
        SttOptions sttOptions,
        TtsOptions ttsOptions,
        TurnDetector turnDetector) {

    public ProviderSet {
        Objects.requireNonNull(mode, "mode");
        Objects.requireNonNull(endpointing, "endpointing");
        Objects.requireNonNull(sttOptions, "sttOptions");
        Objects.requireNonNull(ttsOptions, "ttsOptions");
    }

    /** Resolves overrides once so input and speech workers cannot observe different policies. */
    public static ProviderSet from(Agent agent, SessionOptions options) {
        Objects.requireNonNull(agent, "agent");
        Objects.requireNonNull(options, "options");
        return new ProviderSet(
                agent.vad().or(options::vad).orElse(null),
                agent.stt().or(options::stt).orElse(null),
                agent.llm().or(options::llm).orElse(null),
                agent.tts().or(options::tts).orElse(null),
                agent.turnMode().orElse(options.turnMode()),
                agent.endpointing().orElse(options.endpointing()),
                agent.sttOptions().orElse(options.sttOptions()),
                agent.ttsOptions().orElse(options.ttsOptions()),
                agent.turnDetector().or(options::turnDetector).orElse(null));
    }
}
