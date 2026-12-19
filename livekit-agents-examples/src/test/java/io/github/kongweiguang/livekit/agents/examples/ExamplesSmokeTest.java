/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.examples;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentConfigurationException;
import io.github.kongweiguang.livekit.agents.AgentContext;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.SpeechHandle;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.SpeculativeLlm;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.SynthesizedAudio;
import io.github.kongweiguang.livekit.agents.model.Tts.TimedText;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsEvent;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadStream;
import io.github.kongweiguang.livekit.agents.vad.silero.SileroVad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class ExamplesSmokeTest {
    private static final Pattern NBF = Pattern.compile("\"nbf\":(\\d+)");
    private static final Pattern EXP = Pattern.compile("\"exp\":(\\d+)");

    private HttpServer server;
    private ExecutorService serverExecutor;

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
            server = null;
        }
        if (serverExecutor != null) {
            serverExecutor.shutdownNow();
            serverExecutor = null;
        }
    }

    /** Starts a loopback-only JDK server so example HTTP tests never touch external networks. */
    private void startServer(HttpHandler handler) throws IOException {
        server = HttpServer.create(
                new InetSocketAddress(InetAddress.getByName("127.0.0.1"), 0), 0);
        serverExecutor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(serverExecutor);
        server.createContext("/", handler);
        server.start();
    }

    private String serverUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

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
        assertThat(options.turnHandling().turnMode()).isEqualTo(TurnMode.AUTO);
        assertThat(options.turnHandling().turnDetector()).isEmpty();
        assertThat(options.turnHandling().interruption().resumeFalseInterruption()).isTrue();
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
    void customHttpExampleCompilesWiringAndHooks() throws Exception {
        CustomHttpAgentExample example = new CustomHttpAgentExample(
                URI.create("http://127.0.0.1:9/asr"),
                URI.create("http://127.0.0.1:9/llm"),
                URI.create("http://127.0.0.1:9/tts"),
                null);
        SessionOptions options = example.sessionOptions();
        assertThat(options.turnHandling().turnMode()).isEqualTo(TurnMode.AUTO);
        assertThat(options.turnHandling().turnDetector()).isEmpty();
        assertThat(options.turnHandling().endpointing().mode())
                .isEqualTo(EndpointingOptions.Mode.DYNAMIC);
        assertThat(options.turnHandling().endpointing().minDelay())
                .isEqualTo(Duration.ofMillis(300));
        assertThat(options.turnHandling().endpointing().maxDelay())
                .isEqualTo(Duration.ofMillis(2500));
        assertThat(options.turnHandling().interruption().resumeFalseInterruption()).isTrue();
        assertThat(options.vad()).isPresent();
        assertThat(options.stt()).isPresent();
        assertThat(options.llm()).isPresent();
        assertThat(options.tts()).isPresent();
        assertThat(options.stt().orElseThrow()).isInstanceOf(Stt.class);

        Agent agent = example.agent();
        assertThat(agent.id()).isEqualTo("http-triage-agent");
        assertThat(agent.onEnter()).isPresent();
        assertThat(agent.onUserTurnCompleted()).isPresent();
        assertThat(agent.llmNode()).isPresent();
        assertThat(agent.llm()).isEmpty();

        try (AgentSession session = new AgentSession(options)) {
            session.start(agent, null, null, null).get(5, TimeUnit.SECONDS);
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
    void customHttpExampleStreamsOkHttpSseAndUsesJacksonForRequestJson() throws Exception {
        AtomicReference<String> requestBody = new AtomicReference<>();
        startServer(exchange -> {
            requestBody.set(new String(
                    exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            exchange.getResponseHeaders().add("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(("data: {\"delta\":\"Hel\"}\n\n"
                        + ": keepalive\n"
                        + "data: {\"content\":\"lo\"}\n\n"
                        + "data: [DONE]\n\n").getBytes(StandardCharsets.UTF_8));
                output.flush();
            }
        });
        CustomHttpAgentExample example = new CustomHttpAgentExample(
                URI.create(serverUrl() + "/asr"),
                URI.create(serverUrl() + "/chat"),
                URI.create(serverUrl() + "/tts"),
                null);
        Llm llm = example.sessionOptions().llm().orElseThrow();
        String textWithControlCharacters = "line1\nline2\u0001\"quoted\"";
        ChatContext context = ChatContext.of(List.of(ChatMessage.user(textWithControlCharacters)));
        List<String> deltas = new ArrayList<>();
        try (AsyncStream<LlmChunk> stream = llm.chat(new LlmRequest(context))) {
            Optional<LlmChunk> next;
            while ((next = stream.next()).isPresent()) {
                deltas.add(next.get().text());
            }
        }

        assertThat(String.join("", deltas)).isEqualTo("Hello");
        JsonNode requestJson = new ObjectMapper().readTree(requestBody.get());
        assertThat(requestJson.get("messages").get(0).get("role").textValue())
                .isEqualTo("user");
        assertThat(requestJson.get("messages").get(0).get("content").textValue())
                .isEqualTo(textWithControlCharacters);
    }

    @Test
    void customHttpSseCancellationCancelsTheActiveOkHttpCallImmediately() throws Exception {
        CountDownLatch releaseServer = new CountDownLatch(1);
        startServer(exchange -> {
            exchange.getResponseHeaders().add("Content-Type", "text/event-stream");
            exchange.sendResponseHeaders(200, 0);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write("data: {\"delta\":\"first\"}\n\n"
                        .getBytes(StandardCharsets.UTF_8));
                output.flush();
                releaseServer.await(5, TimeUnit.SECONDS);
                try {
                    output.write("data: {\"delta\":\"second\"}\n\n"
                            .getBytes(StandardCharsets.UTF_8));
                    output.flush();
                } catch (IOException ignored) {
                    // Expected when Call.cancel() closes the client socket.
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        CustomHttpAgentExample example = new CustomHttpAgentExample(
                URI.create(serverUrl() + "/asr"),
                URI.create(serverUrl() + "/chat"),
                URI.create(serverUrl() + "/tts"),
                null);
        Llm llm = example.sessionOptions().llm().orElseThrow();
        CancellationToken.Source source = CancellationToken.source();
        ChatContext context = ChatContext.of(List.of(ChatMessage.user("hi")));
        AsyncStream<LlmChunk> stream = llm.chat(
                new LlmRequest(context, source.token()), source.token());
        try {
            Optional<LlmChunk> first = stream.poll(Duration.ofSeconds(2));
            assertThat(first).isPresent();
            assertThat(first.orElseThrow().text()).isEqualTo("first");
            long started = System.nanoTime();
            source.cancel();
            CompletableFuture<String> terminal = new CompletableFuture<>();
            Thread.ofVirtual().name("sse-cancellation-observer").start(() -> {
                try {
                    Optional<LlmChunk> next = stream.next();
                    terminal.complete(next.map(LlmChunk::text).orElse("<ended>"));
                } catch (CancellationException cancelled) {
                    terminal.complete("<cancelled>");
                } catch (Throwable failure) {
                    terminal.completeExceptionally(failure);
                }
            });

            assertThat(terminal.get(2, TimeUnit.SECONDS)).isEqualTo("<cancelled>");
            assertThat(Duration.ofNanos(System.nanoTime() - started))
                    .isLessThan(Duration.ofSeconds(2));
        } finally {
            stream.close();
            source.cancel();
            releaseServer.countDown();
        }
    }

    @Test
    void customHttpConnectionUsesLiveKitRoomWhenMintingDevTokens() {
        CustomHttpAgentExample.Connection dev = CustomHttpAgentExample.resolveConnection(Map.of(
                "LIVEKIT_URL", "ws://localhost:7880",
                "LIVEKIT_ROOM", "custom-http-room"));
        assertThat(dev.devToken()).isTrue();
        assertThat(dev.room()).isEqualTo("custom-http-room");
        String devPayload = payload(dev.token().split("\\."));
        assertThat(devPayload)
                .contains("\"room\":\"custom-http-room\"")
                .contains("\"sub\":\"java-agent\"");

        CustomHttpAgentExample.Connection supplied = CustomHttpAgentExample.resolveConnection(
                Map.of(
                        "LIVEKIT_URL", "wss://example.livekit.cloud",
                        "LIVEKIT_TOKEN", "token-from-env",
                        "LIVEKIT_ROOM", "label-only"));
        assertThat(supplied.devToken()).isFalse();
        assertThat(supplied.token()).isEqualTo("token-from-env");
        assertThat(supplied.room()).isEqualTo("label-only");
        assertThat(CustomHttpAgentExample.resolveConnection(Map.of(
                "LIVEKIT_URL", "ws://localhost:7880",
                "LIVEKIT_TOKEN", "token-from-env")).room()).isNull();
    }

    @Test
    void agentScopeBridgeStreamsExternalTokensAndVoiceControlsThroughSession() throws Exception {
        AgentScopeBridgeExample.ExternalAgent externalAgent = (chatContext, token) -> {
            AsyncStream.Channel<String> out = AsyncStream.channel(8);
            Thread.ofVirtual().name("test-external-agent").start(() -> {
                try {
                    out.send("Hello ", token);
                    out.send("from AgentScope.", token);
                    out.complete();
                } catch (Throwable failure) {
                    if (token.isCancelled()) {
                        out.close();
                    } else {
                        out.fail(failure);
                    }
                }
            });
            return out;
        };
        try (AgentScopeBridgeExample example = new AgentScopeBridgeExample(externalAgent)) {
            SessionOptions options = example.sessionOptions();
            assertThat(options.turnHandling().turnMode()).isEqualTo(TurnMode.AUTO);
            assertThat(options.vad().orElseThrow()).isInstanceOf(SileroVad.class);
            assertThat(options.llm().orElseThrow()).isNotInstanceOf(SpeculativeLlm.class);
            assertThat(options.turnHandling().endpointing().mode())
                    .isEqualTo(EndpointingOptions.Mode.DYNAMIC);
            assertThat(options.turnHandling().interruption().resumeFalseInterruption()).isTrue();
            AgentScopeBridgeExample.VoiceControls controls =
                    new AgentScopeBridgeExample.VoiceControls();
            AgentSession session = new AgentSession(options);
            try {
                session.start(Agent.builder().id("bridge-test").build(), null, null, null)
                        .get(5, TimeUnit.SECONDS);
                controls.attach(session);

                SpeechHandle reply = session.generateReply("hi");
                reply.awaitDone().get(5, TimeUnit.SECONDS);
                reply.awaitPlayout().get(5, TimeUnit.SECONDS);
                assertThat(assistantTexts(session.chatContext()))
                        .contains("Hello from AgentScope.");

                SpeechHandle announcement = controls.say(
                        AgentScopeBridgeExample.streamTokens(List.of("progress ", "update")));
                announcement.awaitDone().get(5, TimeUnit.SECONDS);
                assertThat(assistantTexts(session.chatContext())).contains("progress update");

                controls.interrupt().get(5, TimeUnit.SECONDS);
                controls.close();
                session.closed().get(5, TimeUnit.SECONDS);
                assertThat(session.state()).isEqualTo(AgentState.CLOSED);
            } finally {
                session.close();
            }
        }
    }

    @Test
    void agentScopeExampleWiresSileroVadAndAutoTurnHandling() throws Exception {
        try (AgentScopeBridgeExample example = new AgentScopeBridgeExample(
                (chatContext, token) -> AsyncStream.of(List.of("ok")))) {
            SessionOptions options = example.sessionOptions();
            Vad vad = options.vad().orElseThrow();
            assertThat(vad).isInstanceOf(SileroVad.class);
            assertThat(((SileroVad) vad).options().minSilenceDuration())
                    .isEqualTo(Duration.ofMillis(250));
            assertThat(options.turnHandling().turnMode()).isEqualTo(TurnMode.AUTO);
            assertThat(options.turnHandling().turnDetector()).isEmpty();
            try (VadStream stream = vad.openStream(CancellationToken.none())) {
                stream.pushFrame(AudioFrame.create(16_000, 1, 1_024));
                stream.endInput();
                List<VadEvent> events = new ArrayList<>();
                Optional<VadEvent> next;
                while ((next = stream.events().next()).isPresent()) {
                    events.add(next.get());
                }
                assertThat(stream.events().isEnded()).isTrue();
                assertThat(events).noneMatch(event ->
                        event.type() == VadEvent.Type.START_OF_SPEECH
                                || event.type() == VadEvent.Type.END_OF_SPEECH);
            }
        }
    }

    @Test
    void optionalSmartTurnLoaderReturnsNullWhenUnsetAndTurnModeEotRequiresDetector()
            throws Exception {
        assertThat(CustomHttpAgentExample.loadTurnDetector(Map.of())).isNull();
        assertThat(CustomHttpAgentExample.loadTurnDetector(Map.of("SMART_TURN_MODEL_DIR", "  ")))
                .isNull();
        assertThat(AgentScopeBridgeExample.loadTurnDetector(Map.of())).isNull();
        assertThat(AgentScopeBridgeExample.loadTurnDetector(Map.of("SMART_TURN_MODEL_DIR", "")))
                .isNull();

        assertThatThrownBy(() -> TurnHandlingOptions.builder()
                .turnMode(TurnMode.EOT)
                .build())
                .isInstanceOf(AgentConfigurationException.class)
                .hasMessageContaining("turnDetector");

        TurnDetector stubDetector = stubStreamingTurnDetector();
        TurnHandlingOptions eotHandling = TurnHandlingOptions.builder()
                .turnMode(TurnMode.EOT)
                .turnDetector(stubDetector)
                .build();
        assertThat(eotHandling.turnMode()).isEqualTo(TurnMode.EOT);
        assertThat(eotHandling.turnDetector()).containsSame(stubDetector);
        assertThat(eotHandling.endpointing().minDelay()).isEqualTo(Duration.ofMillis(300));
        assertThat(eotHandling.endpointing().maxDelay()).isEqualTo(Duration.ofMillis(2500));

        CustomHttpAgentExample customWithEot = new CustomHttpAgentExample(
                URI.create("http://127.0.0.1:9/asr"),
                URI.create("http://127.0.0.1:9/llm"),
                URI.create("http://127.0.0.1:9/tts"),
                null,
                new EnergyVad(),
                stubDetector);
        assertThat(customWithEot.sessionOptions().turnHandling().turnDetector())
                .containsSame(stubDetector);
    }

    @Test
    void agentScopeBridgeIsPlainLlmForSideEffectIsolation() {
        Llm bridged = AgentScopeBridgeExample.bridge(
                (chatContext, token) -> AsyncStream.of(List.of("hi")));
        assertThat(bridged).isNotInstanceOf(SpeculativeLlm.class);
    }

    @Test
    void agentScopeFallsBackToVadModeForMissingOrInvalidModelDirAndClosesVadOnError() {
        // 1. Missing SMART_TURN_MODEL_DIR falls back cleanly to VAD mode (no turnDetector)
        try (AgentScopeBridgeExample missing = new AgentScopeBridgeExample(
                (chatContext, token) -> AsyncStream.of(List.of("ok")),
                Map.of("SMART_TURN_MODEL_DIR", "nonexistent-smart-turn-dir-for-test"),
                SileroVad::load,
                AgentScopeBridgeExample::loadTurnDetector)) {
            assertThat(missing.sessionOptions().turnHandling().turnDetector()).isEmpty();
            assertThat(missing.sessionOptions().vad().orElseThrow()).isInstanceOf(SileroVad.class);
        }

        // 2. Invalid path (InvalidPathException, unchecked) also falls back cleanly to VAD mode
        try (AgentScopeBridgeExample invalidPath = new AgentScopeBridgeExample(
                (chatContext, token) -> AsyncStream.of(List.of("ok")),
                Map.of("SMART_TURN_MODEL_DIR", "invalid\u0000path"),
                SileroVad::load,
                AgentScopeBridgeExample::loadTurnDetector)) {
            assertThat(invalidPath.sessionOptions().turnHandling().turnDetector()).isEmpty();
            assertThat(invalidPath.sessionOptions().vad().orElseThrow()).isInstanceOf(SileroVad.class);
        }

        // 3. Unexpected Error closes loaded SileroVad before propagating
        SileroVad vad = SileroVad.load();
        AssertionError boom = new AssertionError("unexpected init error");
        assertThatThrownBy(() -> new AgentScopeBridgeExample(
                (chatContext, token) -> AsyncStream.of(List.of("ok")),
                Map.of(),
                () -> vad,
                env -> {
                    throw boom;
                }))
                .isSameAs(boom);
        assertThatThrownBy(() -> vad.openStream(CancellationToken.none()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");

        // 4. Static loadTurnDetector remains strict for direct callers
        assertThatThrownBy(() -> AgentScopeBridgeExample.loadTurnDetector(
                Map.of("SMART_TURN_MODEL_DIR", "nonexistent-smart-turn-dir-for-test")))
                .isInstanceOf(IOException.class);
    }

    private static TurnDetector stubStreamingTurnDetector() {
        return new TurnDetector() {
            @Override
            public Capabilities capabilities() {
                return new Capabilities(true, false, false, 16_000);
            }

            @Override
            public Stream openStream(StreamOptions options, CancellationToken cancellationToken) {
                return new Stream() {
                    @Override
                    public void pushAudio(AudioFrame frame) {
                    }

                    @Override
                    public void onUserSpeechStart(SpeechBoundary boundary) {
                    }

                    @Override
                    public void onUserSpeechEnd(SpeechBoundary boundary) {
                    }

                    @Override
                    public CompletableFuture<Prediction> predict(
                            PredictionRequest request, CancellationToken token) {
                        return CompletableFuture.completedFuture(new Prediction(
                                request.requestId(),
                                request.turnId(),
                                request.speechRevision(),
                                0.9,
                                OptionalDouble.empty(),
                                0.5,
                                Duration.ofMillis(12),
                                "stub-eot"));
                    }

                    @Override
                    public void cancelPrediction(long requestId) {
                    }

                    @Override
                    public void reset(long turnId) {
                    }

                    @Override
                    public void close() {
                    }
                };
            }
        };
    }

    private static List<String> assistantTexts(ChatContext context) {
        return context.items().stream()
                .filter(ChatMessage.class::isInstance)
                .map(ChatMessage.class::cast)
                .filter(message -> message.role() == ChatRole.ASSISTANT)
                .map(ChatMessage::content)
                .toList();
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
