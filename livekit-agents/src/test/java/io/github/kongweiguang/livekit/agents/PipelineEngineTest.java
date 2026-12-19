/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static io.github.kongweiguang.livekit.agents.PipelineEngineTestProviders.*;
import static io.github.kongweiguang.livekit.agents.PipelineEngineTestSupport.*;

import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioInput;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedLlm;
import io.github.kongweiguang.livekit.agents.testing.ScriptedStt;
import io.github.kongweiguang.livekit.agents.testing.ScriptedTts;
import io.github.kongweiguang.livekit.agents.testing.ScriptedVad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayList;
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
class PipelineEngineTest {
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
    void sayStreamsDirectTextThroughTtsAndBothOutputs() throws Exception {
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        CountDownLatch opened = new CountDownLatch(1);
        CountDownLatch pushed = new CountDownLatch(1);
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).tts(tts).clock(clock).build());
        ImmediateAudioOutput audio = new ImmediateAudioOutput();
        ImmediateTextOutput text = new ImmediateTextOutput();
        session.start(Agent.builder().ttsNode(observeTts(opened, pushed)).build(),
                null, audio, text).join();
        SpeechHandle handle = session.say("hello");
        await(opened);
        await(pushed);
        ScriptedTts.ScriptedTtsStream stream = tts.latestStream();
        stream.emitAudio(audioFrame(), 0, true);
        stream.complete();
        handle.awaitDone().get(3, TimeUnit.SECONDS);
        assertThat(handle.isInterrupted()).isFalse();
        assertThat(audio.frames).hasSize(1);
        assertThat(audio.flushCount).hasValue(1);
        assertThat(text.texts).containsExactly("hello");
        assertThat(text.flushCount).hasValue(1);
        assertThat(messages(session)).containsExactly(ChatMessage.assistant("hello"));
    }

    @Test
    void llmDeltasReachTtsBeforeLlmEosAndRequestContainsInstructions() throws Exception {
        ScriptedLlm llm = new ScriptedLlm(clock);
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        CountDownLatch llmOpened = new CountDownLatch(1);
        CountDownLatch ttsOpened = new CountDownLatch(1);
        CountDownLatch pushed = new CountDownLatch(2);
        AtomicReference<LlmRequest> request = new AtomicReference<>();
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).llm(llm).tts(tts).clock(clock).build());
        ImmediateAudioOutput audio = new ImmediateAudioOutput();
        ImmediateTextOutput text = new ImmediateTextOutput();
        Agent agent = Agent.builder().instructions("system-rule")
                .llmNode((delegate, llmRequest, token) -> {
                    request.set(llmRequest);
                    AsyncStream<LlmChunk> stream = delegate.chat(llmRequest, token);
                    llmOpened.countDown();
                    return stream;
                })
                .ttsNode(observeTts(ttsOpened, pushed)).build();
        session.start(agent, null, audio, text).join();
        SpeechHandle handle = session.generateReply("question");
        await(llmOpened);
        await(ttsOpened);
        assertThat(request.get().chatContext().items()).containsExactly(
                ChatMessage.system("system-rule"), ChatMessage.user("question"));
        assertThat(request.get().cancellationToken()).isNotNull();
        ScriptedLlm.Call call = llm.latestCall();
        call.emit(LlmChunk.text("Hello"));
        await(() -> pushed.getCount() == 1);
        assertThat(call.stream().isEnded()).isFalse();
        assertThat(tts.latestStream().texts()).containsExactly("Hello");
        assertThat(text.transcriptions).contains(new Transcription("Hello", false));
        call.emit(LlmChunk.text(" world"));
        await(pushed);
        tts.latestStream().emitAudio(audioFrame(), 0, true);
        tts.latestStream().complete();
        call.complete();
        handle.awaitDone().get(3, TimeUnit.SECONDS);
        assertThat(messages(session)).containsExactly(
                ChatMessage.user("question"), ChatMessage.assistant("Hello world"));
        assertThat(text.transcriptions).contains(
                new Transcription("Hello", false),
                new Transcription(" world", false),
                new Transcription("", true));
    }

    @Test
    void scriptedAudioVadSttLlmTtsConversationCommitsExactlyOneReply() throws Exception {
        ScriptedVad vad = new ScriptedVad(clock);
        ScriptedStt stt = new ScriptedStt(clock);
        ScriptedLlm llm = new ScriptedLlm(clock);
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        CountDownLatch vadOpened = new CountDownLatch(1);
        CountDownLatch vadPushed = new CountDownLatch(1);
        CountDownLatch sttOpened = new CountDownLatch(1);
        CountDownLatch sttPushed = new CountDownLatch(1);
        CountDownLatch llmOpened = new CountDownLatch(1);
        CountDownLatch ttsPushed = new CountDownLatch(1);
        CountDownLatch speechCreated = new CountDownLatch(1);
        AtomicReference<SpeechHandle> speech = new AtomicReference<>();
        FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);
        ImmediateAudioOutput audio = new ImmediateAudioOutput();
        ImmediateTextOutput text = new ImmediateTextOutput();
        EventRecorder events = new EventRecorder();
        AgentSession session = session(SessionOptions.builder()
                .vad(observeVad(vad, vadOpened, vadPushed)).stt(stt).llm(llm).tts(tts)
                .turnHandling(TurnHandlingOptions.builder()
                        .endpointing(EndpointingOptions.fixed(Duration.ofMillis(50),
                                Duration.ofMillis(500), Duration.ofMillis(100)))
                        .build())
                .clock(clock).build());
        session.onEvent(event -> {
            events.accept(event);
            if (event instanceof SessionEvent.SpeechCreated created) {
                speech.set(created.speech());
                speechCreated.countDown();
            }
        });
        Agent agent = Agent.builder().sttNode(observeStt(sttOpened, sttPushed))
                .llmNode((delegate, request, token) -> {
                    AsyncStream<LlmChunk> stream = delegate.chat(request, token);
                    llmOpened.countDown();
                    return stream;
                })
                .ttsNode(observeTts(new CountDownLatch(0), ttsPushed)).build();
        session.start(agent, input, audio, text).join();
        await(vadOpened);
        await(sttOpened);
        input.emit(AudioFrame.fromPcm16(new short[320], 16_000, 1));
        await(vadPushed);
        await(sttPushed);
        vad.latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        assertThat(events.await(SessionEvent.UserStateChanged.class).state())
                .isEqualTo(UserState.SPEAKING);
        stt.latestStream().emitInterim("hel");
        stt.latestStream().emitFinal("hello");
        SessionEvent.UserInputTranscribed transcribed = events.awaitFinalTranscript();
        assertThat(transcribed.text()).isEqualTo("hello");
        assertThat(transcribed.language()).isEqualTo("auto");
        vad.latestStream().emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
        assertThat(events.await(SessionEvent.UserStateChanged.class).state())
                .isEqualTo(UserState.LISTENING);
        session.awaitLoopBarrier();
        clock.advance(Duration.ofMillis(50));
        await(llmOpened);
        await(speechCreated);
        ScriptedLlm.Call call = llm.latestCall();
        call.emit(LlmChunk.text("reply"));
        await(ttsPushed);
        tts.latestStream().emitAudio(audioFrame(), 0, true);
        tts.latestStream().complete();
        call.complete();
        speech.get().awaitDone().get(3, TimeUnit.SECONDS);
        clock.advance(Duration.ofSeconds(1));
        assertThat(llm.calls()).hasSize(1);
        assertThat(messages(session)).containsExactly(
                ChatMessage.user("hello"), ChatMessage.assistant("reply"));
        assertThat(vad.latestStream().frames()).hasSize(1);
        assertThat(stt.latestStream().frames()).hasSize(1);
        assertThat(audio.frames).hasSize(1);
    }

    @Test
    void batchAdaptersRunInsideRealAgentSession() throws Exception {
        ScriptedVad vad = new ScriptedVad(clock);
        CountDownLatch vadOpened = new CountDownLatch(1);
        CountDownLatch vadPushed = new CountDownLatch(1);
        AtomicInteger transcriptions = new AtomicInteger();
        List<String> synthesized = new CopyOnWriteArrayList<>();
        Stt stt = Stt.adaptWithVad((audio, options, token) -> {
            transcriptions.incrementAndGet();
            return CompletableFuture.completedFuture(new Stt.SpeechData("adapted question"));
        }, observeVad(vad, vadOpened, vadPushed));
        Llm llm = (request, token) -> AsyncStream.of(List.of(LlmChunk.text("adapted reply")));
        Tts tts = Tts.adaptWithTokenizer((text, options, token) -> {
            synthesized.add(text);
            return CompletableFuture.completedFuture(audioFrame());
        });
        FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);
        ImmediateAudioOutput audio = new ImmediateAudioOutput();
        ImmediateTextOutput text = new ImmediateTextOutput();
        EventRecorder events = new EventRecorder();
        CountDownLatch speechCreated = new CountDownLatch(1);
        AtomicReference<SpeechHandle> speech = new AtomicReference<>();
        AgentSession session = session(SessionOptions.builder()
                .stt(stt).llm(llm).tts(tts)
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.STT)
                        .endpointing(EndpointingOptions.fixed(Duration.ofMillis(20),
                                Duration.ofMillis(500), Duration.ofMillis(100)))
                        .build())
                .clock(clock).build());
        session.onEvent(event -> {
            events.accept(event);
            if (event instanceof SessionEvent.SpeechCreated created) {
                speech.set(created.speech());
                speechCreated.countDown();
            }
        });
        session.start(Agent.builder().build(), input, audio, text).join();
        await(vadOpened);
        input.emit(AudioFrame.fromPcm16(new short[320], 16_000, 1));
        await(vadPushed);
        vad.latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        vad.latestStream().emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
        assertThat(events.awaitFinalTranscript().text()).isEqualTo("adapted question");
        session.awaitLoopBarrier();
        clock.advance(Duration.ofMillis(20));
        await(speechCreated);
        speech.get().awaitDone().get(3, TimeUnit.SECONDS);
        assertThat(transcriptions).hasValue(1);
        assertThat(synthesized).containsExactly("adapted reply");
        assertThat(messages(session)).containsExactly(
                ChatMessage.user("adapted question"), ChatMessage.assistant("adapted reply"));
        assertThat(audio.frames).isNotEmpty();
    }

    @Test
    void providerFailureFailsOneHandleAndNextTurnRecovers() throws Exception {
        IllegalStateException failure = new IllegalStateException("expected llm failure");
        AtomicInteger calls = new AtomicInteger();
        Llm llm = (request, token) -> {
            if (calls.getAndIncrement() == 0) {
                io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel<LlmChunk> failed =
                        new io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel<>(1);
                failed.fail(failure);
                return failed;
            }
            return AsyncStream.of(List.of(LlmChunk.text("recovered")));
        };
        Tts tts = Tts.adaptWithTokenizer((text, options, token) ->
                CompletableFuture.completedFuture(audioFrame()));
        EventRecorder events = new EventRecorder();
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).llm(llm).tts(tts).clock(clock).build());
        session.onEvent(events);
        session.start(Agent.builder().build(), null,
                new ImmediateAudioOutput(), new ImmediateTextOutput()).join();
        SpeechHandle first = session.generateReply("first");
        assertThatThrownBy(() -> first.awaitDone().get(3, TimeUnit.SECONDS)).hasCause(failure);
        assertThat(events.await(SessionEvent.ErrorOccurred.class).error()).isSameAs(failure);
        SpeechHandle second = session.generateReply("second");
        second.awaitDone().get(3, TimeUnit.SECONDS);
        assertThat(second.isInterrupted()).isFalse();
        assertThat(calls).hasValue(2);
        assertThat(messages(session)).contains(ChatMessage.user("first"),
                ChatMessage.user("second"), ChatMessage.assistant("recovered"));
    }

    @Test
    void staleDirectSpeechCannotCommitAfterPreemption() throws Exception {
        Llm unused = (request, token) -> AsyncStream.empty();
        BlockingFirstTextOutput text = new BlockingFirstTextOutput("old");
        EventRecorder events = new EventRecorder();
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).llm(unused).clock(clock).build());
        session.onEvent(events);
        session.start(Agent.builder().build(), null, null, text).join();
        SpeechHandle old = session.say("old");
        await(text.oldEntered);
        SpeechHandle newer = session.say("new", 10, true);
        newer.awaitDone().get(3, TimeUnit.SECONDS);
        old.awaitDone().get(3, TimeUnit.SECONDS);
        text.releaseOld();
        assertThat(old.isInterrupted()).isTrue();
        assertThat(newer.isInterrupted()).isFalse();
        assertThat(messages(session)).containsExactly(ChatMessage.assistant("new"));
        assertThat(events.all).noneMatch(SessionEvent.ErrorOccurred.class::isInstance);
    }

    @Test
    void slowTtsBoundsLlmProductionWithoutSleeping() throws Exception {
        List<LlmChunk> chunks = new ArrayList<>();
        for (int index = 0; index < 100; index++) {
            chunks.add(LlmChunk.text("d" + index));
        }
        CountingLlmStream llmStream = new CountingLlmStream(chunks, 10);
        Llm llm = (request, token) -> llmStream;
        BlockingTts tts = new BlockingTts();
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).llm(llm).tts(tts).clock(clock).build());
        session.start(Agent.builder().build(), null,
                new ImmediateAudioOutput(), new ImmediateTextOutput()).join();
        SpeechHandle handle = session.generateReply("go");
        await(tts.firstPush);
        await(llmStream.tenthRead);
        // Capacity eight + one blocked feeder item + one producer item is the hard upper bound.
        assertThat(llmStream.reads).hasValue(10);
        tts.release();
        handle.awaitDone().get(3, TimeUnit.SECONDS);
        assertThat(llmStream.reads).hasValue(101);
        assertThat(messages(session).getLast()).isEqualTo(ChatMessage.assistant(
                chunks.stream().map(LlmChunk::deltaText).reduce("", String::concat)));
    }

    @Test
    void automaticStopResponseSuppressesReplyAndEmitsNoError() throws Exception {
        ScriptedStt stt = new ScriptedStt(clock);
        ScriptedLlm llm = new ScriptedLlm(clock);
        Tts tts = Tts.adaptWithTokenizer((text, options, token) ->
                CompletableFuture.completedFuture(audioFrame()));
        CountDownLatch sttOpened = new CountDownLatch(1);
        CountDownLatch hookCalled = new CountDownLatch(1);
        AtomicReference<Thread> hookThread = new AtomicReference<>();
        EventRecorder events = new EventRecorder();
        FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);
        AgentSession session = session(SessionOptions.builder()
                .stt(stt).llm(llm).tts(tts)
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.STT)
                        .endpointing(EndpointingOptions.fixed(Duration.ofMillis(20),
                                Duration.ofMillis(500), Duration.ofMillis(100)))
                        .build())
                .clock(clock).build());
        session.onEvent(events);
        session.start(Agent.builder().sttNode(observeStt(sttOpened, new CountDownLatch(0)))
                .onUserTurnCompleted((context, chat, message) -> {
                    hookThread.set(Thread.currentThread());
                    hookCalled.countDown();
                    throw new StopResponseException("stop automatic reply");
                }).build(), input, new ImmediateAudioOutput(), new ImmediateTextOutput()).join();
        await(sttOpened);
        stt.latestStream().emitFinal("question");
        SessionEvent.UserStateChanged state;
        do {
            state = events.await(SessionEvent.UserStateChanged.class);
        } while (state.state() != UserState.LISTENING);
        session.awaitLoopBarrier();
        clock.advance(Duration.ofMillis(20));
        await(hookCalled);
        hookThread.get().join(TimeUnit.SECONDS.toMillis(3));
        assertThat(hookThread.get().isAlive()).isFalse();
        session.close();
        events.await(SessionEvent.SessionClosed.class);
        assertThat(llm.calls()).isEmpty();
        assertThat(messages(session)).containsExactly(ChatMessage.user("question"));
        assertThat(events.all).noneMatch(SessionEvent.SpeechCreated.class::isInstance);
        assertThat(events.all).noneMatch(SessionEvent.ErrorOccurred.class::isInstance);
    }

    private AgentSession session(SessionOptions options) {
        return PipelineEngineTestSupport.session(options, clock, sessions);
    }
}
