/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentConfigurationException;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.util.Objects;

/** Single source for effective agent-over-session provider and turn-handling configuration. */
public record ProviderSet(
        Vad vad,
        Stt stt,
        Llm llm,
        Tts tts,
        TurnHandlingOptions turnHandling,
        TurnMode mode,
        EndpointingOptions endpointing,
        InterruptionOptions interruption,
        SttOptions sttOptions,
        TtsOptions ttsOptions,
        TurnDetector turnDetector) {

    public ProviderSet {
        Objects.requireNonNull(turnHandling, "turnHandling");
        Objects.requireNonNull(mode, "mode");
        Objects.requireNonNull(endpointing, "endpointing");
        Objects.requireNonNull(interruption, "interruption");
        Objects.requireNonNull(sttOptions, "sttOptions");
        Objects.requireNonNull(ttsOptions, "ttsOptions");
        if (mode == TurnMode.AUTO) {
            throw new IllegalArgumentException("Resolved TurnMode must not be AUTO");
        }
    }

    /** Resolves overrides once so input and speech workers cannot observe different policies. */
    public static ProviderSet from(Agent agent, SessionOptions options) {
        Objects.requireNonNull(agent, "agent");
        Objects.requireNonNull(options, "options");
        Vad vad = agent.vad().or(options::vad).orElse(null);
        Stt stt = agent.stt().or(options::stt).orElse(null);
        Llm llm = agent.llm().or(options::llm).orElse(null);
        Tts tts = agent.tts().or(options::tts).orElse(null);
        TurnHandlingOptions handling = agent.turnHandling().orElse(options.turnHandling());
        TurnDetector detector = handling.turnDetector().orElse(null);
        TurnMode resolvedMode = resolveTurnMode(handling.turnMode(), detector, vad, stt);
        if (resolvedMode == TurnMode.EOT && detector == null) {
            throw new AgentConfigurationException("turnDetector is required for TurnMode.EOT");
        }
        EndpointingOptions endpointing = handling.resolveEndpointing(resolvedMode);
        return new ProviderSet(
                vad,
                stt,
                llm,
                tts,
                handling,
                resolvedMode,
                endpointing,
                handling.interruption(),
                agent.sttOptions().orElse(options.sttOptions()),
                agent.ttsOptions().orElse(options.ttsOptions()),
                detector);
    }

    /** Resolves {@link TurnMode#AUTO} to the richest available turn-detection mode. */
    public static TurnMode resolveTurnMode(
            TurnMode configured, TurnDetector detector, Vad vad, Stt stt) {
        Objects.requireNonNull(configured, "configured");
        if (configured != TurnMode.AUTO) {
            return configured;
        }
        if (detector != null && vad != null) {
            return TurnMode.EOT;
        }
        if (vad != null) {
            return TurnMode.VAD;
        }
        if (stt != null) {
            return TurnMode.STT;
        }
        return TurnMode.MANUAL;
    }
}
