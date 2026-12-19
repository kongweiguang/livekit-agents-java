/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.examples;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import io.agentscope.core.ReActAgent;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.SpeculativeLlm;
import io.github.kongweiguang.livekit.agents.model.Tts;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import okhttp3.OkHttpClient;
import org.junit.jupiter.api.Test;

/** Unit tests for the live AgentScope Java + xiaoya speech demo helpers. */
class AgentScopeLiveVoiceDemoTest {

    @Test
    void devAccessTokenGenerateAgentMarksKindAndVideoAgentGrant() {
        String token = DevAccessToken.generateAgent(
                "devkey", "secret", "voice-demo", "java-agent");
        String[] parts = token.split("\\.");
        assertThat(parts).hasSize(3);
        String payload = new String(
                Base64.getUrlDecoder().decode(parts[1]), StandardCharsets.UTF_8);
        assertThat(payload)
                .contains("\"kind\":\"agent\"")
                .contains("\"agent\":true")
                .contains("\"room\":\"voice-demo\"")
                .contains("\"sub\":\"java-agent\"");
    }

    @Test
    void pcmSlicerHandlesOddByteCarryoverWithoutLosingSamples() {
        XiaoyaSpeechProviders.XiaoyaStreamingTts.ByteHolder carry =
                new XiaoyaSpeechProviders.XiaoyaStreamingTts.ByteHolder();
        byte[] first = XiaoyaSpeechProviders.XiaoyaStreamingTts.appendAndSliceAligned(
                carry.bytes, new byte[] {1, 2, 3}, 3, carry);
        assertThat(first).containsExactly(1, 2);
        assertThat(carry.bytes).containsExactly(3);

        byte[] second = XiaoyaSpeechProviders.XiaoyaStreamingTts.appendAndSliceAligned(
                carry.bytes, new byte[] {4, 5, 6, 7}, 4, carry);
        assertThat(second).containsExactly(3, 4, 5, 6);
        assertThat(carry.bytes).containsExactly(7);
    }

    @Test
    void normalizeUrlsAcceptRootAndV1Forms() {
        assertThat(XiaoyaSpeechProviders.normalizeBaseUrl("http://127.0.0.1:8001"))
                .isEqualTo("http://127.0.0.1:8001/v1");
        assertThat(XiaoyaSpeechProviders.normalizeBaseUrl("http://127.0.0.1:8001/v1/"))
                .isEqualTo("http://127.0.0.1:8001/v1");
        assertThat(AgentScopeLiveVoiceDemo.normalizeMagpieRoot("http://127.0.0.1:3425/v1"))
                .isEqualTo("http://127.0.0.1:3425");
        assertThat(AgentScopeLiveVoiceDemo.normalizeMagpieRoot(
                "http://127.0.0.1:3425/v1/chat/completions"))
                .isEqualTo("http://127.0.0.1:3425");
    }

    @Test
    void assistantToolsCalculateAndRejectZeroDivisor() {
        AgentScopeLiveVoiceDemo.AssistantTools tools =
                new AgentScopeLiveVoiceDemo.AssistantTools();
        assertThat(tools.calculate(123, "*", 456)).isEqualTo("56088");
        assertThat(tools.calculate(10, "/", 4)).isEqualTo("2.5");
        assertThat(tools.getCurrentTime()).contains("年").contains("月").contains("日");
        assertThatThrownBy(() -> tools.calculate(1, "/", 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void agentScopeBridgeIsPlainLlmAndSkipsDuplicateSystemMessages() {
        try (ReActAgent agent = AgentScopeLiveVoiceDemo.buildReActAgent(
                "http://127.0.0.1:3425", "auto/deepseek-v4.1-flash", "not-required")) {
            Llm bridged = AgentScopeLiveVoiceDemo.bridgeReActAgent(agent);
            assertThat(bridged).isNotInstanceOf(SpeculativeLlm.class);
            assertThat(agent.getToolkit().getToolNames())
                    .containsExactlyInAnyOrder("get_current_time", "calculate");
        }
        ChatContext context = new ChatContext(List.of(
                ChatMessage.system("ignore duplicate"),
                ChatMessage.user("你好"),
                ChatMessage.assistant("你好呀")));
        assertThat(AgentScopeLiveVoiceDemo.toAgentScopeMessages(context))
                .hasSize(2)
                .extracting(m -> m.getTextContent())
                .containsExactly("你好", "你好呀");
    }

    @Test
    void xiaoyaStreamingTtsDecodesRawPcmChunksWithCorrectAudioFrameGeometry() throws Exception {
        byte[] pcm = new byte[1920 + 961];
        for (int i = 0; i < pcm.length; i++) {
            pcm[i] = (byte) (i & 0x7f);
        }
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/audio/speech", exchange -> {
            byte[] reqBody = exchange.getRequestBody().readAllBytes();
            assertThat(new String(reqBody, StandardCharsets.UTF_8)).contains("cosyvoice3-0.5b");
            exchange.getResponseHeaders().add("Content-Type", "application/octet-stream");
            exchange.sendResponseHeaders(200, pcm.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(pcm, 0, 1920);
                os.flush();
                os.write(pcm, 1920, pcm.length - 1920);
            }
        });
        server.start();
        OkHttpClient client = XiaoyaSpeechProviders.defaultHttpClient();
        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort() + "/v1";
            XiaoyaSpeechProviders.XiaoyaStreamingTts tts =
                    new XiaoyaSpeechProviders.XiaoyaStreamingTts(client, baseUrl, "key");
            try (Tts.TtsStream stream = tts.openStream(
                    Tts.TtsOptions.defaults(), CancellationToken.none())) {
                stream.pushText("你好。");
                stream.endInput();
                List<Tts.SynthesizedAudio> chunks = new ArrayList<>();
                for (Tts.TtsEvent event : stream.events()) {
                    if (event instanceof Tts.SynthesizedAudio audio) {
                        chunks.add(audio);
                    }
                }
                assertThat(chunks).isNotEmpty();
                int totalSamples = chunks.stream()
                        .mapToInt(c -> c.frame().samplesPerChannel())
                        .sum();
                assertThat(totalSamples).isEqualTo(pcm.length / 2);
                assertThat(chunks).allSatisfy(c -> {
                    assertThat(c.frame().sampleRate())
                            .isEqualTo(XiaoyaSpeechProviders.TTS_SAMPLE_RATE);
                    assertThat(c.frame().numChannels())
                            .isEqualTo(XiaoyaSpeechProviders.TTS_CHANNELS);
                });
                assertThat(chunks.getLast().lastFrame()).isTrue();
            }
        } finally {
            server.stop(0);
            client.dispatcher().executorService().shutdown();
            client.connectionPool().evictAll();
        }
    }
}
