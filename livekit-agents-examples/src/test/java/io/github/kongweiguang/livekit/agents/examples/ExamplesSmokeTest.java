/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.examples;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentContext;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.SynthesizedAudio;
import io.github.kongweiguang.livekit.agents.model.Tts.TimedText;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsEvent;
import io.github.kongweiguang.livekit.agents.tools.Tool;
import io.github.kongweiguang.livekit.agents.tools.ToolArguments;
import io.github.kongweiguang.livekit.agents.tools.ToolContext;
import io.github.kongweiguang.livekit.agents.tools.ToolResult;
import io.github.kongweiguang.livekit.agents.tools.ToolSchema;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class ExamplesSmokeTest {
    private static final Pattern NBF = Pattern.compile("\"nbf\":(\\d+)");
    private static final Pattern EXP = Pattern.compile("\"exp\":(\\d+)");

    @Test
    void devAccessTokenHasValidStructureSignatureAndClaims() throws Exception {
        String token = DevAccessToken.generate(
                "devkey", "secret", "room-1", "alice", "Alice", 120);

        String[] parts = token.split("\\.");
        assertThat(parts).hasSize(3);
        assertThat(token).doesNotContain("=");
        assertThat(header(parts)).isEqualTo("{\"alg\":\"HS256\",\"typ\":\"JWT\"}");
        String payload = payload(parts);
        assertThat(payload)
                .contains("\"iss\":\"devkey\"")
                .contains("\"sub\":\"alice\"")
                .contains("\"name\":\"Alice\"")
                .contains("\"room\":\"room-1\"")
                .contains("\"roomJoin\":true")
                .contains("\"canPublish\":true")
                .contains("\"canSubscribe\":true")
                .contains("\"canPublishData\":true")
                .contains("\"canUpdateOwnMetadata\":true");
        assertThat(longValue(EXP, payload) - longValue(NBF, payload)).isEqualTo(125);
        assertThat(parts[2]).isEqualTo(sign(parts[0] + "." + parts[1], "secret"));
    }

    @Test
    void devAccessTokenValidatesInputsEscapesJsonAndSupportsExplicitGrants() {
        assertThatIllegalArgumentException()
                .isThrownBy(() -> DevAccessToken.generate(null, "secret", "room", "id"))
                .withMessage("apiKey must not be blank");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> DevAccessToken.generate("key", " ", "room", "id"))
                .withMessage("apiSecret must not be blank");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> DevAccessToken.generate("key", "secret", "", "id"))
                .withMessage("room must not be blank");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> DevAccessToken.generate("key", "secret", "room", null))
                .withMessage("identity must not be blank");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> DevAccessToken.generate("key", "secret", "room", "id", 0))
                .withMessage("ttlSeconds must be positive");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> DevAccessToken.generate(
                        "key", "secret", "room", "id", Long.MAX_VALUE))
                .withMessageContaining("ttlSeconds is too large");

        String escaped = DevAccessToken.generate(
                "key\"\\", "secret", "room\n", "identity\t", 30);
        String escapedPayload = payload(escaped.split("\\."));
        assertThat(escapedPayload)
                .contains("\"iss\":\"key\\\"\\\\\"")
                .contains("\"room\":\"room\\n\"")
                .contains("\"sub\":\"identity\\t\"");

        String restrictedPayload = payload(DevAccessToken.generate(
                "key", "secret", "room", "id", null, false, true, false, 60)
                .split("\\."));
        assertThat(restrictedPayload)
                .doesNotContain("\"name\"")
                .contains("\"canPublish\":false")
                .contains("\"canSubscribe\":true")
                .contains("\"canPublishData\":false");
        assertThat(longValue(EXP, restrictedPayload)
                - longValue(NBF, restrictedPayload)).isEqualTo(65);
    }

    @Test
    void echoDemoCliParsesDevFlagsAndRedactsToken() {
        EchoVoiceAgentDemo.DemoOptions options = EchoVoiceAgentDemo.DemoOptions.parse(
                new String[] {"--dev", "--room", "room-x", "--identity", "alice"},
                Map.of());

        assertThat(options.url()).isEqualTo("ws://localhost:7880");
        assertThat(options.room()).isEqualTo("room-x");
        assertThat(options.identity()).isEqualTo("alice");
        assertThat(options.devMode()).isTrue();
        assertThat(options.help()).isFalse();
        assertThat(options.token().split("\\.")).hasSize(3);
        assertThat(options.toString()).contains("token=<redacted>")
                .doesNotContain(options.token());
    }

    @Test
    void echoDemoCliPrefersEnvironmentCredentialsAndValidatesBadFlags() {
        Map<String, String> env = new LinkedHashMap<>();
        env.put("LIVEKIT_URL", "wss://example.livekit.cloud");
        env.put("LIVEKIT_TOKEN", "env-token");
        EchoVoiceAgentDemo.DemoOptions envOptions = EchoVoiceAgentDemo.DemoOptions.parse(
                new String[] {"--dev", "--room", "prod-room"}, env);
        assertThat(envOptions.devMode()).isFalse();
        assertThat(envOptions.url()).isEqualTo("wss://example.livekit.cloud");
        assertThat(envOptions.token()).isEqualTo("env-token");
        assertThat(envOptions.room()).isEqualTo("prod-room");

        assertThatIllegalArgumentException()
                .isThrownBy(() -> EchoVoiceAgentDemo.DemoOptions.parse(
                        new String[] {}, Map.of()))
                .withMessageContaining("LIVEKIT_URL and LIVEKIT_TOKEN");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> EchoVoiceAgentDemo.DemoOptions.parse(
                        new String[] {}, Map.of("LIVEKIT_TOKEN", "token")))
                .withMessageContaining("LIVEKIT_URL");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> EchoVoiceAgentDemo.DemoOptions.parse(
                        new String[] {"--dev", "--room"}, Map.of()))
                .withMessageContaining("Missing value");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> EchoVoiceAgentDemo.DemoOptions.parse(
                        new String[] {"--dev", "--identity", "  "}, Map.of()))
                .withMessageContaining("identity must not be blank");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> EchoVoiceAgentDemo.DemoOptions.parse(
                        new String[] {"--bogus"}, Map.of()))
                .withMessageContaining("Unknown argument");

        EchoVoiceAgentDemo.DemoOptions help = EchoVoiceAgentDemo.DemoOptions.parse(
                new String[] {"--help"}, Map.of());
        assertThat(help.help()).isTrue();
        assertThat(help.token()).isNull();
    }

    @Test
    void echoDemoSessionAndToneTtsRunHeadlessly() throws Exception {
        SessionOptions options = EchoVoiceAgentDemo.buildSessionOptions();
        assertThat(options.turnMode()).isEqualTo(TurnMode.VAD);
        assertThat(options.vad()).isPresent();
        assertThat(options.stt()).isPresent();
        assertThat(options.llm()).isPresent();
        assertThat(options.tts()).isPresent();
        Agent agent = EchoVoiceAgentDemo.buildAgent();
        assertThat(agent.onEnter()).isPresent();

        try (AgentSession session = new AgentSession(options)) {
            session.start(agent, null, null, null).get(5, TimeUnit.SECONDS);
            session.close();
            session.closed().get(5, TimeUnit.SECONDS);
            assertThat(session.state()).isEqualTo(AgentState.CLOSED);
        }

        Tts tts = EchoVoiceAgentDemo.echoToneTts();
        assertThat(tts.sampleRate()).isEqualTo(24_000);
        assertThat(tts.numChannels()).isEqualTo(1);
        List<TtsEvent> events = new ArrayList<>();
        try (Tts.TtsStream stream = tts.openStream(
                Tts.TtsOptions.defaults(), CancellationToken.none())) {
            stream.pushText("Hello echo demo.");
            stream.endInput();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (true) {
                Optional<TtsEvent> next = stream.events().poll(Duration.ofMillis(20));
                if (next.isPresent()) {
                    events.add(next.get());
                    continue;
                }
                if (stream.events().isEnded()) {
                    break;
                }
                if (System.nanoTime() > deadline) {
                    throw new AssertionError("Timed out draining echo TTS events");
                }
            }
        }
        List<SynthesizedAudio> audio = events.stream()
                .filter(SynthesizedAudio.class::isInstance)
                .map(SynthesizedAudio.class::cast)
                .toList();
        List<TimedText> timed = events.stream()
                .filter(TimedText.class::isInstance)
                .map(TimedText.class::cast)
                .toList();
        assertThat(audio).isNotEmpty();
        assertThat(timed).isNotEmpty();
        assertThat(timed.getFirst().text()).isEqualTo("Hello echo demo.");
        SynthesizedAudio synthesized = audio.getFirst();
        assertThat(synthesized.frame().sampleRate()).isEqualTo(24_000);
        assertThat(synthesized.frame().numChannels()).isEqualTo(1);
        assertThat(synthesized.lastFrame()).isTrue();
        int peak = 0;
        for (short sample : synthesized.frame().pcm16()) {
            peak = Math.max(peak, Math.abs(sample));
        }
        assertThat(peak).isGreaterThan(1_000);
    }

    @Test
    void customHttpExampleCompilesWiringAndExposesToolHandoff() throws Exception {
        CustomHttpAgentExample example = new CustomHttpAgentExample(
                URI.create("http://127.0.0.1:9/asr"),
                URI.create("http://127.0.0.1:9/llm"),
                URI.create("http://127.0.0.1:9/tts"),
                null);
        SessionOptions options = example.sessionOptions();
        assertThat(options.turnMode()).isEqualTo(TurnMode.EOU);
        assertThat(options.vad()).isPresent();
        assertThat(options.stt()).isPresent();
        assertThat(options.llm()).isPresent();
        assertThat(options.tts()).isPresent();
        assertThat(options.turnDetector()).isPresent();
        assertThat(options.stt().orElseThrow()).isInstanceOf(Stt.class);

        Agent agent = example.agent();
        assertThat(agent.id()).isEqualTo("http-triage-agent");
        assertThat(agent.tools()).containsKeys("lookupOrder", "escalateToSpecialist");
        assertThat(agent.onEnter()).isPresent();
        assertThat(agent.onUserTurnCompleted()).isPresent();
        assertThat(agent.llmNode()).isPresent();

        Tool escalate = agent.tools().get("escalateToSpecialist");
        ToolSchema schema = escalate.schema();
        assertThat(schema.toJsonSchema())
                .contains("\"required\":[\"reason\"]")
                .contains("\"additionalProperties\":false");

        try (AgentSession session = new AgentSession(options)) {
            session.start(agent, null, null, null).get(5, TimeUnit.SECONDS);
            ToolContext context = new ToolContext() {
                @Override
                public String callId() {
                    return "call-1";
                }

                @Override
                public String toolName() {
                    return escalate.name();
                }

                @Override
                public AgentSession session() {
                    return session;
                }

                @Override
                public CancellationToken cancellationToken() {
                    return CancellationToken.none();
                }

                @Override
                public Map<String, Object> userdata() {
                    return session.userdata();
                }
            };
            ToolResult result = escalate.execute(
                    ToolArguments.of("{\"reason\":\"billing question\"}"), context);
            assertThat(result).isInstanceOf(ToolResult.Handoff.class);
            ToolResult.Handoff handoff = (ToolResult.Handoff) result;
            assertThat(handoff.nextAgent().id()).isEqualTo("billing-specialist");
            assertThat(handoff.message()).contains("billing question");
            assertThat(session.userdata()).containsEntry("handoffReason", "billing question");
            assertThatThrownBy(() -> escalate.execute(ToolArguments.empty(), context))
                    .isInstanceOf(java.util.NoSuchElementException.class);

            AgentContext hookContext = new AgentContext() {
                @Override
                public Agent agent() {
                    return agent;
                }

                @Override
                public AgentSession session() {
                    return session;
                }

                @Override
                public ChatContext chatContext() {
                    return ChatContext.empty();
                }

                @Override
                public Map<String, Tool> tools() {
                    return agent.tools();
                }

                @Override
                public Map<String, Object> userdata() {
                    return session.userdata();
                }
            };
            assertThatThrownBy(() -> agent.onUserTurnCompleted().orElseThrow()
                    .onUserTurnCompleted(
                            hookContext, ChatContext.empty(), ChatMessage.user("/stop")))
                    .isInstanceOf(StopResponseException.class);
            agent.onUserTurnCompleted().orElseThrow().onUserTurnCompleted(
                    hookContext, ChatContext.empty(), ChatMessage.user("track my order"));
            assertThat(session.userdata()).containsEntry("lastUserText", "track my order");

            session.close();
            session.closed().get(5, TimeUnit.SECONDS);
            assertThat(session.state()).isEqualTo(AgentState.CLOSED);
        }
    }

    @Test
    void heuristicTurnDetectorPrefersPunctuationAndHonorsCancellation() {
        CustomHttpAgentExample.HeuristicTurnDetector detector =
                new CustomHttpAgentExample.HeuristicTurnDetector();
        ChatContext incomplete = ChatContext.of(List.of(
                ChatMessage.system("sys"), ChatMessage.user("I need to check and")));
        ChatContext complete = ChatContext.of(List.of(
                ChatMessage.system("sys"), ChatMessage.user("I need to check.")));
        assertThat(detector.predictEndOfTurn(
                incomplete, "en", CancellationToken.none())).isLessThan(0.5);
        assertThat(detector.predictEndOfTurn(
                complete, "en", CancellationToken.none())).isGreaterThan(0.5);
        assertThat(detector.predictEndOfTurn(
                ChatContext.empty(), "en", CancellationToken.none())).isEqualTo(0.5);
        assertThat(detector.supportsLanguage("zh")).isTrue();
        assertThat(detector.supportsLanguage(" ")).isFalse();

        CancellationToken.Source source = CancellationToken.source();
        source.cancel();
        assertThatThrownBy(() -> detector.predictEndOfTurn(
                complete, "en", source.token()))
                .isInstanceOf(CancellationException.class);
    }

    private static String header(String[] parts) {
        return new String(Base64.getUrlDecoder().decode(parts[0]), StandardCharsets.UTF_8);
    }

    private static String payload(String[] parts) {
        return new String(Base64.getUrlDecoder().decode(parts[1]), StandardCharsets.UTF_8);
    }

    private static long longValue(Pattern pattern, String payload) {
        Matcher matcher = pattern.matcher(payload);
        assertThat(matcher.find()).as("pattern %s in %s", pattern, payload).isTrue();
        return Long.parseLong(matcher.group(1));
    }

    private static String sign(String signingInput, String secret) throws Exception {
        Mac mac = Mac.getInstance("HmacSHA256");
        mac.init(new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
        return Base64.getUrlEncoder().withoutPadding().encodeToString(
                mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8)));
    }
}
