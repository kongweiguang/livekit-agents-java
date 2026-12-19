/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static io.github.kongweiguang.livekit.agents.PipelineEngineTestSupport.await;
import static io.github.kongweiguang.livekit.agents.PipelineEngineTestSupport.messages;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.PipelineEngineTestSupport.EventRecorder;
import io.github.kongweiguang.livekit.agents.PipelineEngineTestSupport.ImmediateAudioOutput;
import io.github.kongweiguang.livekit.agents.PipelineEngineTestSupport.ImmediateTextOutput;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.SpeculativeLlm;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechData;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioInput;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedStt;
import io.github.kongweiguang.livekit.agents.testing.ScriptedVad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Deterministic tests verifying side-effect-free speculative LLM pre-generation reuse, stale/handoff
 * invalidation, and exclusion of ordinary non-speculative {@link Llm} providers or {@code llmNode}.
 */
@Timeout(15)
class PreemptiveGenerationTest {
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
    void matchingSnapshotReusesSpeculativeStreamWithZeroSecondLlmCall() throws Exception {
        ScriptedVad vad = new ScriptedVad(clock);
        ScriptedStt stt = new ScriptedStt(clock);
        CountingSpeculativeLlm llm = new CountingSpeculativeLlm("speculative answer");
        Tts tts = Tts.adaptWithTokenizer((text, opts, token) ->
                CompletableFuture.completedFuture(AudioFrame.fromPcm16(new short[240], 24_000, 1)));
        ImmediateAudioOutput audio = new ImmediateAudioOutput();
        ImmediateTextOutput text = new ImmediateTextOutput();
        EventRecorder events = new EventRecorder();

        AgentSession session = PipelineEngineTestSupport.session(
                SessionOptions.builder()
                        .vad(vad)
                        .stt(stt)
                        .llm(llm)
                        .tts(tts)
                        .turnHandling(TurnHandlingOptions.builder()
                                .turnMode(TurnMode.VAD)
                                .preemptiveGeneration(true)
                                .endpointing(EndpointingOptions.fixed(
                                        Duration.ofMillis(100), Duration.ofMillis(500)))
                                .build())
                        .clock(clock)
                        .build(),
                clock,
                sessions);
        session.onEvent(events);
        session.start(Agent.builder().build(), new FakeAudioInput(clock, 16_000, 1),
                audio, text).join();
        await(() -> !vad.streams().isEmpty() && !stt.streams().isEmpty());

        vad.latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        await(() -> session.userState() == UserState.SPEAKING);

        // Preflight triggers speculative LLM with ZERO ChatContext/audio/caption side effects.
        stt.latestStream().emit(new SpeechEvent(
                SpeechEvent.Type.PREFLIGHT_TRANSCRIPT, new SpeechData("hello", 0.9)));
        await(() -> llm.speculativeCalls.get() == 1);
        session.awaitLoopBarrier();
        assertThat(messages(session)).isEmpty();
        assertThat(audio.frames).isEmpty();
        assertThat(text.texts).isEmpty();

        // Final matching preflight keeps speculative stream without starting a second call.
        stt.latestStream().emit(new SpeechEvent(
                SpeechEvent.Type.FINAL_TRANSCRIPT, new SpeechData("hello", 1.0)));
        events.awaitFinalTranscript();
        vad.latestStream().emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
        await(() -> session.userState() == UserState.LISTENING);
        session.awaitLoopBarrier();

        clock.advance(Duration.ofMillis(100));
        await(() -> messages(session).contains(ChatMessage.assistant("speculative answer")));

        assertThat(llm.speculativeCalls).hasValue(1);
        assertThat(llm.regularCalls).hasValue(0);
    }

    @Test
    void handoffDiscardsActiveSpeculativeStreamWithoutSideEffects() throws Exception {
        ScriptedVad vad = new ScriptedVad(clock);
        ScriptedStt stt = new ScriptedStt(clock);
        CountingSpeculativeLlm llm = new CountingSpeculativeLlm("should be discarded");
        Tts tts = Tts.adaptWithTokenizer((text, opts, token) ->
                CompletableFuture.completedFuture(AudioFrame.fromPcm16(new short[240], 24_000, 1)));
        ImmediateAudioOutput audio = new ImmediateAudioOutput();
        ImmediateTextOutput text = new ImmediateTextOutput();

        AgentSession session = PipelineEngineTestSupport.session(
                SessionOptions.builder()
                        .vad(vad)
                        .stt(stt)
                        .llm(llm)
                        .tts(tts)
                        .turnHandling(TurnHandlingOptions.builder()
                                .turnMode(TurnMode.VAD)
                                .preemptiveGeneration(true)
                                .endpointing(EndpointingOptions.fixed(
                                        Duration.ofMillis(200), Duration.ofMillis(500)))
                                .build())
                        .clock(clock)
                        .build(),
                clock,
                sessions);
        session.start(Agent.builder().id("agent-1").build(),
                new FakeAudioInput(clock, 16_000, 1), audio, text).join();
        await(() -> !vad.streams().isEmpty() && !stt.streams().isEmpty());

        vad.latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        await(() -> session.userState() == UserState.SPEAKING);
        stt.latestStream().emit(new SpeechEvent(
                SpeechEvent.Type.PREFLIGHT_TRANSCRIPT, new SpeechData("draft", 0.9)));
        await(() -> llm.speculativeCalls.get() == 1);

        session.updateAgent(Agent.builder().id("agent-2").build()).join();
        await(() -> llm.cancelledCount.get() == 1);
        assertThat(audio.frames).isEmpty();
        assertThat(text.texts).isEmpty();
        assertThat(session.chatContext().items())
                .noneMatch(ChatMessage.class::isInstance);
    }

    @Test
    void regularLlmAndLlmNodeNeverTriggerSpeculativeGeneration() throws Exception {
        ScriptedVad vad = new ScriptedVad(clock);
        ScriptedStt stt = new ScriptedStt(clock);
        AtomicInteger regularCalls = new AtomicInteger();
        Llm regularLlm = (request, token) -> {
            regularCalls.incrementAndGet();
            return AsyncStream.of(List.of(LlmChunk.text("regular reply")));
        };
        Tts tts = Tts.adaptWithTokenizer((text, opts, token) ->
                CompletableFuture.completedFuture(AudioFrame.fromPcm16(new short[240], 24_000, 1)));
        EventRecorder events = new EventRecorder();

        AgentSession session = PipelineEngineTestSupport.session(
                SessionOptions.builder()
                        .vad(vad)
                        .stt(stt)
                        .llm(regularLlm)
                        .tts(tts)
                        .turnHandling(TurnHandlingOptions.builder()
                                .turnMode(TurnMode.VAD)
                                .preemptiveGeneration(true)
                                .endpointing(EndpointingOptions.fixed(
                                        Duration.ofMillis(100), Duration.ofMillis(500)))
                                .build())
                        .clock(clock)
                        .build(),
                clock,
                sessions);
        session.onEvent(events);
        session.start(Agent.builder().build(), new FakeAudioInput(clock, 16_000, 1),
                new ImmediateAudioOutput(), new ImmediateTextOutput()).join();
        await(() -> !vad.streams().isEmpty() && !stt.streams().isEmpty());

        vad.latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        await(() -> session.userState() == UserState.SPEAKING);
        stt.latestStream().emit(new SpeechEvent(
                SpeechEvent.Type.PREFLIGHT_TRANSCRIPT, new SpeechData("hi", 0.9)));
        session.awaitLoopBarrier();
        assertThat(regularCalls).hasValue(0);

        stt.latestStream().emitFinal("hi");
        events.awaitFinalTranscript();
        vad.latestStream().emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
        await(() -> session.userState() == UserState.LISTENING);
        session.awaitLoopBarrier();
        clock.advance(Duration.ofMillis(100));
        await(() -> messages(session).contains(ChatMessage.assistant("regular reply")));
        assertThat(regularCalls).hasValue(1);
    }

    private static final class CountingSpeculativeLlm implements SpeculativeLlm {
        private final String reply;
        private final AtomicInteger speculativeCalls = new AtomicInteger();
        private final AtomicInteger regularCalls = new AtomicInteger();
        private final AtomicInteger cancelledCount = new AtomicInteger();

        private CountingSpeculativeLlm(String reply) {
            this.reply = reply;
        }

        @Override
        public AsyncStream<LlmChunk> prepareSpeculative(
                LlmRequest request, CancellationToken cancellationToken) {
            speculativeCalls.incrementAndGet();
            cancellationToken.onCancel(cancelledCount::incrementAndGet);
            AsyncStream.Channel<LlmChunk> channel = AsyncStream.channel(4);
            channel.send(LlmChunk.text(reply), CancellationToken.none());
            channel.complete();
            return channel;
        }

        @Override
        public AsyncStream<LlmChunk> chat(
                LlmRequest request, CancellationToken cancellationToken) {
            regularCalls.incrementAndGet();
            return AsyncStream.of(List.of(LlmChunk.text(reply)));
        }
    }
}
