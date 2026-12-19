/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.AgentHandoffItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsEvent;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsStream;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioInput;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedStt;
import io.github.kongweiguang.livekit.agents.testing.ScriptedVad;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Deterministic tests for handoff lifecycle, validation rollback, and provider reuse. */
@Timeout(20)
class PipelineToolsAndHandoffTest {
    private final List<AgentSession> sessions = new CopyOnWriteArrayList<>();
    private FakeClock clock;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
    }

    @AfterEach
    void tearDown() throws Exception {
        for (AgentSession session : sessions) {
            session.close();
            session.closed().get(3, TimeUnit.SECONDS);
        }
    }

    @Test
    void handoffReusesUnchangedSttAndVadStreamsAndReopensOverrides() throws Exception {
        ScriptedVad vad = new ScriptedVad(clock);
        ScriptedStt stt1 = new ScriptedStt(clock);
        StubTts tts = new StubTts();
        Llm llm = (request, token) -> AsyncStream.of(List.of(LlmChunk.text("ok")));
        FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);
        AgentSession session = PipelineEngineTestSupport.session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.VAD).build())
                .vad(vad)
                .stt(stt1)
                .llm(llm)
                .tts(tts)
                .clock(clock)
                .build(), clock, sessions);
        session.start(Agent.builder().id("a").build(), input,
                new PipelineEngineTestSupport.ImmediateAudioOutput(),
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();
        awaitCondition(() -> vad.streams().size() == 1 && stt1.streams().size() == 1);

        session.updateAgent(Agent.builder().id("b").build()).join();
        assertThat(vad.streams()).hasSize(1);
        // P0-07: STT streams are never reused across handoff; Agent B gets a fresh fenced stream.
        awaitCondition(() -> stt1.streams().size() == 2);

        ScriptedStt stt2 = new ScriptedStt(clock);
        session.updateAgent(Agent.builder().id("c").stt(stt2).build()).join();
        awaitCondition(() -> stt2.streams().size() == 1);
        assertThat(vad.streams()).hasSize(1);
        assertThat(stt1.streams()).hasSize(2);

        Agent agentD = Agent.builder()
                .id("d")
                .stt(stt2)
                .sttNode((delegate, options, token) -> delegate.openStream(options, token))
                .build();
        session.updateAgent(agentD).join();
        awaitCondition(() -> stt2.streams().size() == 2);
        assertThat(vad.streams()).hasSize(1);
        assertThat(stt1.streams()).hasSize(2);
    }

    @Test
    void failedHandoffValidationRollsBackLeavingAgentAWorking() {
        AtomicReference<LlmRequest> lastRequest = new AtomicReference<>();
        Llm llm = (request, token) -> {
            lastRequest.set(request);
            return AsyncStream.of(List.of(LlmChunk.text("reply")));
        };
        Agent agentA = Agent.builder().id("agent-a").instructions("A").build();
        AgentSession session = PipelineEngineTestSupport.session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .llm(llm)
                .clock(clock)
                .build(), clock, sessions);
        session.start(agentA, null, null,
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();
        assertThat(session.generateReply("first").awaitDone().join()).isNull();

        assertThatThrownBy(() -> Agent.builder().id("agent-b")
                        .turnHandling(TurnHandlingOptions.builder()
                                .turnMode(TurnMode.EOT)
                                .build())
                        .build())
                .isInstanceOf(AgentConfigurationException.class)
                .hasMessageContaining("turnDetector");

        SpeechHandle stillA = session.generateReply("still-a");
        stillA.awaitDone().join();
        assertThat(stillA.isInterrupted()).isFalse();
        assertThat(session.chatContext().items())
                .noneMatch(AgentHandoffItem.class::isInstance);
        assertThat(lastRequest.get().chatContext().items())
                .contains(ChatMessage.system("A"), ChatMessage.user("still-a"));
    }

    private static void awaitCondition(Condition condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.evaluate() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(condition.evaluate()).isTrue();
    }

    @FunctionalInterface
    private interface Condition {
        boolean evaluate();
    }

    /** Minimal TTS provider with observable open count and immediate end-of-events. */
    private static final class StubTts implements Tts {
        private final AtomicInteger openCount = new AtomicInteger();

        @Override
        public TtsStream openStream(TtsOptions options, CancellationToken cancellationToken) {
            openCount.incrementAndGet();
            return new TtsStream() {
                @Override
                public void pushText(String text) {
                }

                @Override
                public void flush() {
                }

                @Override
                public void endInput() {
                }

                @Override
                public AsyncStream<TtsEvent> events() {
                    return AsyncStream.empty();
                }

                @Override
                public void close() {
                }
            };
        }

        @Override
        public int sampleRate() {
            return 24_000;
        }

        @Override
        public int numChannels() {
            return 1;
        }
    }
}
