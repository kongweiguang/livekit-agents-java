/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static org.assertj.core.api.Assertions.assertThat;
import static io.github.kongweiguang.livekit.agents.PipelineEngineTestSupport.*;

import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioInput;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedStt;
import io.github.kongweiguang.livekit.agents.testing.ScriptedVad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(15)
class PipelineEngineBoundaryTest {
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
    void explicitStopResponseSuppressesReplyWithoutErrorOrSpeechCreated() throws Exception {
        AtomicInteger llmCalls = new AtomicInteger();
        Llm llm = (request, token) -> {
            llmCalls.incrementAndGet();
            return AsyncStream.of(List.of(LlmChunk.text("unexpected")));
        };
        CountDownLatch hookCalled = new CountDownLatch(1);
        AtomicReference<Thread> hookThread = new AtomicReference<>();
        AtomicReference<List<ChatMessage>> hookMessages = new AtomicReference<>();
        EventRecorder events = new EventRecorder();
        AgentSession session = PipelineEngineTestSupport.session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).llm(llm).clock(clock).build(), clock, sessions);
        session.onEvent(events);
        session.start(Agent.builder().onUserTurnCompleted((context, chat, message) -> {
            hookThread.set(Thread.currentThread());
            hookMessages.set(chat.items().stream().map(ChatMessage.class::cast).toList());
            hookCalled.countDown();
            throw new StopResponseException("stop");
        }).build(), null, null, new ImmediateTextOutput()).join();
        SpeechHandle handle = session.generateReply("question");
        handle.awaitDone().get(3, TimeUnit.SECONDS);
        await(hookCalled);
        assertThat(handle.isInterrupted()).isTrue();
        assertThat(hookThread.get().isVirtual()).isTrue();
        assertThat(hookMessages.get()).containsExactly(ChatMessage.user("question"));
        assertThat(llmCalls).hasValue(0);
        assertThat(messages(session)).containsExactly(ChatMessage.user("question"));
        assertThat(events.all).noneMatch(SessionEvent.ErrorOccurred.class::isInstance);
        assertThat(events.all).noneMatch(SessionEvent.SpeechCreated.class::isInstance);
    }

    @Test
    void sttFailureRestartsInputAndNextTurnSucceeds() throws Exception {
        ScriptedStt stt = new ScriptedStt(clock);
        IllegalStateException failure = new IllegalStateException("expected stt failure");
        AtomicInteger opens = new AtomicInteger();
        CountDownLatch firstOpened = new CountDownLatch(1);
        CountDownLatch secondOpened = new CountDownLatch(1);
        CountDownLatch speechCreated = new CountDownLatch(1);
        AtomicReference<SpeechHandle> speech = new AtomicReference<>();
        EventRecorder events = new EventRecorder();
        Llm llm = (request, token) -> AsyncStream.of(List.of(LlmChunk.text("recovered reply")));
        Tts tts = Tts.adaptWithTokenizer((text, options, token) ->
                CompletableFuture.completedFuture(audioFrame()));
        AgentSession session = PipelineEngineTestSupport.session(SessionOptions.builder()
                .stt(stt).llm(llm).tts(tts)
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.STT)
                        .endpointing(EndpointingOptions.fixed(Duration.ofMillis(20),
                                Duration.ofMillis(500), Duration.ofMillis(100)))
                        .build())
                .clock(clock).build(), clock, sessions);
        session.onEvent(event -> {
            events.accept(event);
            if (event instanceof SessionEvent.SpeechCreated created) {
                speech.set(created.speech());
                speechCreated.countDown();
            }
        });
        session.start(Agent.builder().sttNode((delegate, options, token) -> {
            var stream = delegate.openStream(options, token);
            if (opens.incrementAndGet() == 1) {
                firstOpened.countDown();
            } else {
                secondOpened.countDown();
            }
            return stream;
        }).build(), new FakeAudioInput(clock, 16_000, 1),
                new ImmediateAudioOutput(), new ImmediateTextOutput()).join();
        await(firstOpened);
        stt.latestStream().fail(failure);
        assertThat(events.await(SessionEvent.ErrorOccurred.class).error()).isSameAs(failure);
        await(() -> clock.pendingTaskCount() > 0);
        clock.advance(Duration.ofMillis(100));
        await(secondOpened);

        stt.latestStream().emitFinal("next question");
        SessionEvent.UserStateChanged state;
        do {
            state = events.await(SessionEvent.UserStateChanged.class);
        } while (state.state() != UserState.LISTENING);
        session.awaitLoopBarrier();
        clock.advance(Duration.ofMillis(20));
        await(speechCreated);
        speech.get().awaitDone().get(3, TimeUnit.SECONDS);
        assertThat(opens).hasValue(2);
        assertThat(messages(session)).containsExactly(
                ChatMessage.user("next question"), ChatMessage.assistant("recovered reply"));
        session.close();
        events.await(SessionEvent.SessionClosed.class);
        assertThat(events.all.stream().filter(SessionEvent.ErrorOccurred.class::isInstance))
                .hasSize(1);
    }

    @Test
    void audioEosDrainsEveryTailFrameBeforeEndingProviders() throws Exception {
        ScriptedVad vad = new ScriptedVad(clock);
        ScriptedStt stt = new ScriptedStt(clock);
        CountDownLatch vadOpened = new CountDownLatch(1);
        CountDownLatch sttOpened = new CountDownLatch(1);
        CountDownLatch vadPushed = new CountDownLatch(2);
        CountDownLatch sttPushed = new CountDownLatch(2);
        FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);
        EventRecorder events = new EventRecorder();
        AgentSession session = PipelineEngineTestSupport.session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .vad(observeVad(vad, vadOpened, vadPushed)).stt(stt).clock(clock).build(),
                clock, sessions);
        session.onEvent(events);
        session.start(Agent.builder().sttNode(observeStt(sttOpened, sttPushed)).build(),
                input, null, null).join();
        await(vadOpened);
        await(sttOpened);
        input.emit(AudioFrame.fromPcm16(new short[320], 16_000, 1));
        input.emit(AudioFrame.fromPcm16(new short[320], 16_000, 1));
        input.endInput();
        await(vadPushed);
        await(sttPushed);
        await(() -> vad.latestStream().inputEnded() && stt.latestStream().inputEnded());
        vad.latestStream().complete();
        stt.latestStream().complete();
        session.close();
        events.await(SessionEvent.SessionClosed.class);
        assertThat(vad.latestStream().frames()).hasSize(2);
        assertThat(stt.latestStream().frames()).hasSize(2);
        assertThat(vad.latestStream().flushCount()).isEqualTo(1);
        assertThat(stt.latestStream().flushCount()).isEqualTo(1);
        assertThat(events.all).noneMatch(SessionEvent.ErrorOccurred.class::isInstance);
    }
}
