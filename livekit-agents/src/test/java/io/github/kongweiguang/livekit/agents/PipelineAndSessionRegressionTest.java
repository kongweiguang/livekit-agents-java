/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static io.github.kongweiguang.livekit.agents.PipelineEngineTestSupport.await;
import static io.github.kongweiguang.livekit.agents.PipelineEngineTestSupport.messages;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.PipelineEngineTestSupport.EventRecorder;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.AgentHandoffItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioInput;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioOutput;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedLlm;
import io.github.kongweiguang.livekit.agents.testing.ScriptedStt;
import io.github.kongweiguang.livekit.agents.testing.ScriptedTts;
import io.github.kongweiguang.livekit.agents.testing.ScriptedVad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Root-cause regression coverage for unified engine lifecycle, handoff, and playout contracts. */
@Timeout(15)
class PipelineAndSessionRegressionTest {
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
    void earlyInterruptionBeforeSegmentStartDoesNotBrickScheduler() throws Exception {
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        FakeAudioOutput audio = new FakeAudioOutput(
                clock, 24_000, 1, Duration.ZERO, false, CancellationToken.none());
        SegmentGateTextOutput text = new SegmentGateTextOutput();
        EventRecorder events = new EventRecorder();
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).tts(tts).clock(clock).build());
        session.onEvent(events::accept);
        session.start(Agent.builder().build(), null, audio, text).join();

        SpeechHandle early = session.say("early");
        await(text.firstSegmentEntered);
        session.interrupt().get(3, TimeUnit.SECONDS);
        assertThat(early.isInterrupted()).isTrue();
        text.releaseGate();

        SpeechHandle replacement = session.say("replacement");
        await(() -> !tts.streams().isEmpty()
                && tts.latestStream().texts().contains("replacement"));
        tts.latestStream().emitAudio(frame(240), 0, true);
        tts.latestStream().complete();
        await(() -> audio.inFlightCount() == 1);
        audio.completeAllInFlight();
        replacement.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(replacement.isInterrupted()).isFalse();
        assertThat(messages(session)).containsExactly(ChatMessage.assistant("replacement"));
        assertThat(events.all).noneMatch(SessionEvent.ErrorOccurred.class::isInstance);
    }

    @Test
    void awaitPlayoutWaitsForInterruptionOutputBarrier() throws Exception {
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        FakeAudioOutput audio = new FakeAudioOutput(
                clock, 24_000, 1, Duration.ZERO, false, CancellationToken.none());
        RecordingTextOutput text = new RecordingTextOutput();
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).tts(tts).clock(clock).build());
        session.start(Agent.builder().build(), null, audio, text).join();

        SpeechHandle old = session.say("old");
        await(() -> !tts.streams().isEmpty() && tts.latestStream().texts().contains("old"));
        tts.latestStream().emitAudio(frame(240), 0, false);
        await(() -> audio.inFlightCount() == 1);
        CompletableFuture<Void> interruption = session.interrupt();
        await(() -> audio.clearQueueCount() >= 1);

        assertThat(old.awaitPlayout()).isNotDone();
        assertThat(interruption).isNotDone();

        audio.completeAllInFlight();
        interruption.get(3, TimeUnit.SECONDS);
        old.awaitPlayout().get(3, TimeUnit.SECONDS);
        assertThat(old.isInterrupted()).isTrue();
        assertThat(old.awaitPlayout()).isDone();
    }

    @Test
    void queuedGenerateReplyResolvesFreshContextAtExecution() throws Exception {
        ScriptedLlm llm = new ScriptedLlm(clock);
        BlockingFirstTextOutput text = new BlockingFirstTextOutput("first");
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).llm(llm).clock(clock).build());
        session.start(Agent.builder().build(), null, null, text).join();

        SpeechHandle direct = session.say("first");
        await(text.oldEntered);
        SpeechHandle reply = session.generateReply("question");
        text.releaseOld();
        direct.awaitDone().get(3, TimeUnit.SECONDS);
        await(() -> llm.calls().size() == 1);

        assertThat(llm.latestCall().request().chatContext().items())
                .contains(ChatMessage.user("question"), ChatMessage.assistant("first"));
        llm.latestCall().emit(LlmChunk.text("answer"));
        llm.latestCall().complete();
        reply.awaitDone().get(3, TimeUnit.SECONDS);
        assertThat(messages(session)).contains(ChatMessage.assistant("answer"));
    }

    @Test
    void queuedGenerateReplyAfterReplySeesCommittedAssistant() throws Exception {
        ScriptedLlm llm = new ScriptedLlm(clock);
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).llm(llm).clock(clock).build());
        session.start(Agent.builder().build(), null, null,
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();

        SpeechHandle first = session.generateReply("q1");
        await(() -> llm.calls().size() == 1);
        SpeechHandle second = session.generateReply("q2");
        llm.latestCall().emit(LlmChunk.text("a1"));
        llm.latestCall().complete();
        first.awaitDone().get(3, TimeUnit.SECONDS);
        await(() -> llm.calls().size() == 2);

        assertThat(llm.latestCall().request().chatContext().items())
                .contains(ChatMessage.user("q2"), ChatMessage.assistant("a1"));
        llm.latestCall().emit(LlmChunk.text("a2"));
        llm.latestCall().complete();
        second.awaitDone().get(3, TimeUnit.SECONDS);
        assertThat(messages(session)).contains(
                ChatMessage.user("q1"),
                ChatMessage.user("q2"),
                ChatMessage.assistant("a1"),
                ChatMessage.assistant("a2"));
    }

    @Test
    void stopResponseWorksInProviderFreeManualMode() throws Exception {
        EventRecorder events = new EventRecorder();
        PipelineEngineTestSupport.ImmediateTextOutput output =
                new PipelineEngineTestSupport.ImmediateTextOutput();
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).clock(clock).build());
        session.onEvent(events::accept);
        session.start(Agent.builder()
                .onUserTurnCompleted((context, chat, message) -> {
                    throw new StopResponseException("stop manual echo");
                })
                .build(), null, null, output).join();

        SpeechHandle stopped = session.generateReply("hello");
        stopped.awaitDone().join();
        keptNoError(events);
        assertThat(stopped.isInterrupted()).isTrue();
        assertThat(stopped.awaitPlayout()).isDone();
        assertThat(output.texts).isEmpty();
        assertThat(messages(session)).containsExactly(ChatMessage.user("hello"));
        assertThat(events.all).noneMatch(SessionEvent.SpeechCreated.class::isInstance);
    }

    @Test
    void handoffFromProviderFreeManualToVoicePipelineWorks() throws Exception {
        ScriptedVad vad = new ScriptedVad(clock);
        ScriptedStt stt = new ScriptedStt(clock);
        Llm llm = (request, token) -> io.github.kongweiguang.livekit.agents.model.AsyncStream.of(
                List.of(LlmChunk.text("speech reply")));
        Tts tts = Tts.adaptWithTokenizer((text, options, token) ->
                CompletableFuture.completedFuture(frame(240)));
        FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);
        EventRecorder events = new EventRecorder();
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.MANUAL)
                        .endpointing(EndpointingOptions.fixed(
                                Duration.ofMillis(20), Duration.ofMillis(500),
                                Duration.ofMillis(100)))
                        .build())
                .clock(clock)
                .build());
        session.onEvent(events::accept);
        session.start(Agent.builder().id("manual").build(), input,
                new PipelineEngineTestSupport.ImmediateAudioOutput(),
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();

        SpeechHandle echo = session.generateReply("echo before");
        echo.awaitDone().get(3, TimeUnit.SECONDS);
        assertThat(echo.isInterrupted()).isFalse();
        assertThat(messages(session)).containsExactly(
                ChatMessage.user("echo before"), ChatMessage.assistant("echo before"));

        Agent voice = Agent.builder()
                .id("voice")
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.VAD)
                        .endpointing(EndpointingOptions.fixed(
                                Duration.ofMillis(20), Duration.ofMillis(500),
                                Duration.ofMillis(100)))
                        .build())
                .vad(vad)
                .stt(stt)
                .llm(llm)
                .tts(tts)
                .build();
        session.updateAgent(voice).join();
        await(() -> !vad.streams().isEmpty() && !stt.streams().isEmpty());
        input.emit(AudioFrame.fromPcm16(new short[160], 16_000, 1));
        await(() -> !vad.latestStream().frames().isEmpty()
                && !stt.latestStream().frames().isEmpty());
        vad.latestStream().emit(new io.github.kongweiguang.livekit.agents.model.Vad.VadEvent(
                io.github.kongweiguang.livekit.agents.model.Vad.VadEvent.Type.START_OF_SPEECH));
        await(() -> session.userState() == UserState.SPEAKING);
        stt.latestStream().emitFinal("voice question");
        await(() -> events.all.stream().anyMatch(event ->
                event instanceof SessionEvent.UserInputTranscribed transcript
                        && transcript.finalTranscript()
                        && transcript.text().equals("voice question")));
        vad.latestStream().emit(new io.github.kongweiguang.livekit.agents.model.Vad.VadEvent(
                io.github.kongweiguang.livekit.agents.model.Vad.VadEvent.Type.END_OF_SPEECH));
        await(() -> session.userState() == UserState.LISTENING);
        session.awaitLoopBarrier();
        clock.advance(Duration.ofMillis(20));
        await(() -> hasMessage(session, ChatMessage.assistant("speech reply")));
        assertThat(events.all).noneMatch(SessionEvent.ErrorOccurred.class::isInstance);
    }

    @Test
    void updateAgentRollsBackOnExitFailureAndStaysUsable() throws Exception {
        EventRecorder events = new EventRecorder();
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).clock(clock).build());
        session.onEvent(events::accept);
        java.util.concurrent.atomic.AtomicInteger exitCalls =
                new java.util.concurrent.atomic.AtomicInteger();
        Agent oldAgent = Agent.builder()
                .id("agent-a")
                .onExit(context -> {
                    if (exitCalls.incrementAndGet() == 1) {
                        throw new IllegalStateException("expected exit failure");
                    }
                })
                .build();
        session.start(oldAgent, null, null,
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();

        CompletableFuture<Void> failed = session.updateAgent(
                Agent.builder().id("agent-b").build());
        assertThatThrownBy(failed::join)
                .isInstanceOf(CompletionException.class)
                .hasRootCauseInstanceOf(IllegalStateException.class);
        assertThat(messages(session)).noneMatch(AgentHandoffItem.class::isInstance);

        SpeechHandle alive = session.say("alive");
        alive.awaitDone().get(3, TimeUnit.SECONDS);
        assertThat(alive.isInterrupted()).isFalse();

        session.updateAgent(Agent.builder().id("agent-c").build()).get(3, TimeUnit.SECONDS);
        AgentHandoffItem handoff = session.chatContext().items().stream()
                .filter(AgentHandoffItem.class::isInstance)
                .map(AgentHandoffItem.class::cast)
                .findFirst()
                .orElseThrow();
        assertThat(handoff.fromAgentId()).isEqualTo("agent-a");
        assertThat(handoff.toAgentId()).isEqualTo("agent-c");
        assertThat(events.all).anyMatch(event -> event instanceof SessionEvent.ErrorOccurred error
                && error.error().getMessage().contains("expected exit failure"));
    }

    @Test
    void updateAgentRollsBackOnEnterFailureAndStaysUsable() throws Exception {
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).clock(clock).build());
        Agent oldAgent = Agent.builder().id("agent-a").build();
        session.start(oldAgent, null, null,
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();
        Agent failing = Agent.builder()
                .id("agent-b")
                .onEnter(context -> {
                    throw new IllegalStateException("expected enter failure");
                })
                .build();

        assertThatThrownBy(() -> session.updateAgent(failing).join())
                .isInstanceOf(CompletionException.class)
                .hasRootCauseInstanceOf(IllegalStateException.class);
        assertThat(session.chatContext().items())
                .noneMatch(AgentHandoffItem.class::isInstance);
        assertThat(session.say("still alive").awaitDone().join()).isNull();

        session.updateAgent(Agent.builder().id("agent-c").build()).get(3, TimeUnit.SECONDS);
        AgentHandoffItem handoff = session.chatContext().items().stream()
                .filter(AgentHandoffItem.class::isInstance)
                .map(AgentHandoffItem.class::cast)
                .findFirst()
                .orElseThrow();
        assertThat(handoff.fromAgentId()).isEqualTo("agent-a");
    }

    @Test
    void updateAgentFromOnExitIsRejectedWithoutDeadlock() throws Exception {
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).clock(clock).build());
        Agent agentA = Agent.builder()
                .id("agent-a")
                .onExit(context -> context.session().updateAgent(
                        Agent.builder().id("agent-c").build()))
                .build();
        session.start(agentA, null, null,
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();

        CompletableFuture<Void> failed = session.updateAgent(
                Agent.builder().id("agent-b").build());
        assertThatThrownBy(failed::join)
                .isInstanceOf(CompletionException.class)
                .hasRootCauseInstanceOf(IllegalStateException.class)
                .hasRootCauseMessage("Agent handoff is already in progress");
        assertThat(session.chatContext().items())
                .noneMatch(AgentHandoffItem.class::isInstance);
        assertThat(session.say("still alive").awaitDone().join()).isNull();
    }

    @Test
    void commitUserTurnHonorsSilentStopResponseAndDoesNotScheduleReply() throws Exception {
        ScriptedStt stt = new ScriptedStt(clock);
        EventRecorder events = new EventRecorder();
        PipelineEngineTestSupport.ImmediateTextOutput output =
                new PipelineEngineTestSupport.ImmediateTextOutput();
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).stt(stt).clock(clock).build());
        session.onEvent(events::accept);
        Agent agent = Agent.builder()
                .onUserTurnCompleted((context, chat, message) -> {
                    throw new StopResponseException("stop committed turn reply");
                })
                .build();
        session.start(agent, new FakeAudioInput(clock, 16_000, 1), null, output).join();
        await(() -> !stt.streams().isEmpty());
        stt.latestStream().emitFinal("manual spoken input");
        await(() -> session.userState() == UserState.SPEAKING);

        session.commitUserTurn().get(3, TimeUnit.SECONDS);

        assertThat(messages(session)).containsExactly(ChatMessage.user("manual spoken input"));
        assertThat(output.texts).isEmpty();
        keptNoError(events);
        assertThat(events.all).noneMatch(SessionEvent.SpeechCreated.class::isInstance);
    }

    @Test
    void updateAgentFromOnEnterDoesNotDeadlock() throws Exception {
        List<String> order = new CopyOnWriteArrayList<>();
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()).clock(clock).build());
        Agent agentC = Agent.builder()
                .id("agent-c")
                .onEnter(context -> order.add("C-enter"))
                .build();
        Agent agentB = Agent.builder()
                .id("agent-b")
                .onEnter(context -> {
                    order.add("B-enter-start");
                    try {
                        context.session().updateAgent(agentC).get(3, TimeUnit.SECONDS);
                    } catch (Exception failure) {
                        throw new AssertionError(failure);
                    }
                    order.add("B-enter-end");
                })
                .build();
        Agent agentA = Agent.builder()
                .id("agent-a")
                .onEnter(context -> order.add("A-enter"))
                .build();
        session.start(agentA, null, null,
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();

        session.updateAgent(agentB).get(3, TimeUnit.SECONDS);
        assertThat(order).containsExactly("A-enter", "B-enter-start", "C-enter", "B-enter-end");
        List<AgentHandoffItem> handoffs = session.chatContext().items().stream()
                .filter(AgentHandoffItem.class::isInstance)
                .map(AgentHandoffItem.class::cast)
                .toList();
        assertThat(handoffs).extracting(AgentHandoffItem::toAgentId)
                .containsExactly("agent-b", "agent-c");
        assertThat(session.say("after nested").awaitDone().join()).isNull();
    }

    private AgentSession session(SessionOptions options) {
        return PipelineEngineTestSupport.session(options, clock, sessions);
    }

    private static boolean hasMessage(AgentSession session, ChatMessage expected) {
        return session.chatContext().items().stream()
                .anyMatch(item -> item instanceof ChatMessage message && message.equals(expected));
    }

    private static AudioFrame frame(int samples) {
        return AudioFrame.fromPcm16(new short[samples], 24_000, 1);
    }

    private static void keptNoError(EventRecorder events) {
        assertThat(events.all).noneMatch(SessionEvent.ErrorOccurred.class::isInstance);
    }

    /** Text output that holds the first synchronizer segment start until released. */
    private static final class SegmentGateTextOutput implements TextOutput {
        private final CountDownLatch firstSegmentEntered = new CountDownLatch(1);
        private final CompletableFuture<Void> firstGate = new CompletableFuture<>();
        private final AtomicInteger segmentCalls = new AtomicInteger();
        private final List<String> transcriptions = new CopyOnWriteArrayList<>();

        @Override
        public CompletableFuture<Void> sendText(String text) {
            transcriptions.add(text);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
            transcriptions.add(text);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> startSegment() {
            if (segmentCalls.getAndIncrement() == 0) {
                firstSegmentEntered.countDown();
                return firstGate;
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> flush() {
            return CompletableFuture.completedFuture(null);
        }

        void releaseGate() {
            firstGate.complete(null);
        }

        @Override
        public void close() {
            firstGate.complete(null);
        }
    }

    /** Text output that blocks only the first direct send until released. */
    private static final class BlockingFirstTextOutput
            extends PipelineEngineTestSupport.ImmediateTextOutput {
        private final String blockedText;
        final CountDownLatch oldEntered = new CountDownLatch(1);
        private final CompletableFuture<Void> blocked = new CompletableFuture<>();
        private final AtomicInteger blockedOnce = new AtomicInteger();

        private BlockingFirstTextOutput(String blockedText) {
            this.blockedText = blockedText;
        }

        @Override
        public CompletableFuture<Void> sendText(String text) {
            if (text.equals(blockedText) && blockedOnce.getAndIncrement() == 0) {
                super.sendText(text);
                oldEntered.countDown();
                return blocked;
            }
            return super.sendText(text);
        }

        void releaseOld() {
            blocked.complete(null);
        }

        @Override
        public void close() {
            blocked.completeExceptionally(new IllegalStateException("Output closed"));
            super.close();
        }
    }
}
