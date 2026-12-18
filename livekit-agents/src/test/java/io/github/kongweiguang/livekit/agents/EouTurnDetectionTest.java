/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioInput;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedStt;
import io.github.kongweiguang.livekit.agents.testing.ScriptedTurnDetector;
import io.github.kongweiguang.livekit.agents.testing.ScriptedVad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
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

/** Deterministic semantic endpointing tests using fake time and explicit barriers only. */
@Timeout(15)
class EouTurnDetectionTest {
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
    void highProbabilityCommitsPromptlyAtMinDelay() throws Exception {
        ScriptedTurnDetector detector = new ScriptedTurnDetector(clock);
        detector.enqueue(0.9);
        Harness harness = start(clock, detector, endpointing(100, 500, 200),
                new CopyOnWriteArrayList<>());

        emitUserTurn(harness, "hello");
        awaitCondition(() -> detector.calls().size() == 1);
        awaitCondition(() -> clock.pendingTaskCount() >= 4);

        clock.advance(Duration.ofMillis(99));
        assertThat(userMessages(harness.session())).isEmpty();

        clock.advance(Duration.ofMillis(1));
        awaitCondition(() -> userMessages(harness.session()).contains("hello"));
        assertThat(detector.calls().getFirst().chatContext().items())
                .contains(ChatMessage.user("hello"));
    }

    @Test
    void lowProbabilityExtendsWaitUntilMaxDelay() throws Exception {
        ScriptedTurnDetector detector = new ScriptedTurnDetector(clock);
        detector.enqueue(0.1);
        Harness harness = start(clock, detector, endpointing(100, 500, 200),
                new CopyOnWriteArrayList<>());

        emitUserTurn(harness, "not finished");
        awaitCondition(() -> detector.calls().size() == 1);
        awaitCondition(() -> clock.pendingTaskCount() >= 4);

        clock.advance(Duration.ofMillis(100));
        assertThat(userMessages(harness.session())).isEmpty();

        clock.advance(Duration.ofMillis(399));
        assertThat(userMessages(harness.session())).isEmpty();

        clock.advance(Duration.ofMillis(1));
        awaitCondition(() -> userMessages(harness.session()).contains("not finished"));
    }

    @Test
    void lowProbabilityResumeCancelsMaxTimerAndMergesFragments() throws Exception {
        ScriptedTurnDetector detector = new ScriptedTurnDetector(clock);
        detector.enqueue(0.1);
        detector.enqueue(0.9);
        Harness harness = start(clock, detector, endpointing(100, 500, 200),
                new CopyOnWriteArrayList<>());

        harness.vad().latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        harness.stt().latestStream().emitFinal("hello");
        awaitFinalTranscript(harness, "hello");
        harness.vad().latestStream().emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
        awaitCondition(() -> detector.calls().size() == 1);
        awaitCondition(() -> clock.pendingTaskCount() >= 4);
        clock.advance(Duration.ofMillis(100));
        assertThat(userMessages(harness.session())).isEmpty();

        harness.vad().latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        awaitCondition(() -> harness.session().userState() == UserState.SPEAKING);
        harness.stt().latestStream().emitFinal("world");
        awaitFinalTranscript(harness, "world");
        harness.vad().latestStream().emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
        awaitCondition(() -> detector.calls().size() == 2);
        awaitCondition(() -> clock.pendingTaskCount() >= 4);

        clock.advance(Duration.ofMillis(100));
        awaitCondition(() -> userMessages(harness.session()).contains("hello world"));
        assertThat(harness.events()).noneMatch(SessionEvent.ErrorOccurred.class::isInstance);
    }

    @Test
    void timeoutFallsBackAtHardMaxBoundWithoutLosingTurn() throws Exception {
        ScriptedTurnDetector detector = new ScriptedTurnDetector(clock);
        detector.enqueueDelayed(Duration.ofHours(1), 0.9);
        List<SessionEvent> events = new CopyOnWriteArrayList<>();
        Harness harness = start(clock, detector, endpointing(100, 500, 200), events);

        emitUserTurn(harness, "hello");
        awaitCondition(() -> detector.calls().size() == 1);
        awaitCondition(() -> clock.pendingTaskCount() >= 2);

        clock.advance(Duration.ofMillis(500));
        awaitCondition(() -> userMessages(harness.session()).contains("hello"));
        awaitCondition(() -> events.stream().anyMatch(event ->
                event instanceof SessionEvent.ErrorOccurred error
                        && error.error() instanceof java.util.concurrent.TimeoutException));
        assertThat(events.stream()
                .filter(SessionEvent.ErrorOccurred.class::isInstance)
                .count()).isEqualTo(1);
    }

    @Test
    void exceptionFallsBackToFixedEndpointingWithRecoverableError() throws Exception {
        ScriptedTurnDetector detector = new ScriptedTurnDetector(clock);
        IllegalStateException failure = new IllegalStateException("detector unavailable");
        detector.enqueueError(failure);
        List<SessionEvent> events = new CopyOnWriteArrayList<>();
        Harness harness = start(clock, detector, endpointing(100, 500, 200), events);

        emitUserTurn(harness, "hello");
        awaitCondition(() -> detector.calls().size() == 1);
        awaitCondition(() -> clock.pendingTaskCount() >= 4);
        awaitCondition(() -> events.stream().anyMatch(event ->
                event instanceof SessionEvent.ErrorOccurred error
                        && error.error() == failure));

        clock.advance(Duration.ofMillis(100));
        awaitCondition(() -> userMessages(harness.session()).contains("hello"));
    }

    @Test
    void invalidProbabilityFallsBackWithRecoverableError() throws Exception {
        for (double invalid : new double[] {Double.NaN, 1.5, -0.1}) {
            FakeClock iterationClock = new FakeClock();
            AtomicInteger calls = new AtomicInteger();
            TurnDetector detector = new TurnDetector() {
                @Override
                public double predictEndOfTurn(
                        ChatContext chatContext,
                        String language,
                        io.github.kongweiguang.livekit.agents.CancellationToken token) {
                    calls.incrementAndGet();
                    return invalid;
                }
            };
            List<SessionEvent> events = new CopyOnWriteArrayList<>();
            Harness harness = start(
                    iterationClock, detector, endpointing(100, 500, 200), events);
            emitUserTurn(harness, "value-" + invalid);
            awaitCondition(() -> calls.get() == 1);
            awaitCondition(() -> events.stream().anyMatch(
                    SessionEvent.ErrorOccurred.class::isInstance));
            awaitCondition(() -> iterationClock.pendingTaskCount() >= 4);
            iterationClock.advance(Duration.ofMillis(100));
            awaitCondition(() -> userMessages(harness.session()).contains("value-" + invalid));
        }
    }

    @Test
    void unsupportedLanguageFallsBackImmediatelyWithoutCallingPredictor() throws Exception {
        AtomicInteger predictions = new AtomicInteger();
        TurnDetector detector = new TurnDetector() {
            @Override
            public double predictEndOfTurn(
                    ChatContext chatContext,
                    String language,
                    io.github.kongweiguang.livekit.agents.CancellationToken token) {
                predictions.incrementAndGet();
                throw new AssertionError("predictor must not run for unsupported languages");
            }

            @Override
            public boolean supportsLanguage(String language) {
                return false;
            }
        };
        List<SessionEvent> events = new CopyOnWriteArrayList<>();
        Harness harness = start(clock, detector, endpointing(100, 500, 200), events);

        emitUserTurn(harness, "hello");
        awaitCondition(() -> clock.pendingTaskCount() >= 4);
        clock.advance(Duration.ofMillis(100));
        awaitCondition(() -> userMessages(harness.session()).contains("hello"));
        assertThat(predictions).hasValue(0);
        assertThat(events).noneMatch(SessionEvent.ErrorOccurred.class::isInstance);
    }

    @Test
    void resumedSpeechCancelsOwnedEouWorkerTaskAndToken() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        java.util.concurrent.atomic.AtomicBoolean tokenCancelled =
                new java.util.concurrent.atomic.AtomicBoolean();
        TurnDetector detector = new TurnDetector() {
            @Override
            public double predictEndOfTurn(
                    ChatContext chatContext,
                    String language,
                    io.github.kongweiguang.livekit.agents.CancellationToken token) {
                token.onCancel(() -> tokenCancelled.set(true));
                entered.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException cancelled) {
                    interrupted.countDown();
                    Thread.currentThread().interrupt();
                }
                return 0.05;
            }
        };
        Harness harness = start(clock, detector, endpointing(100, 500, 200),
                new CopyOnWriteArrayList<>());
        harness.vad().latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        harness.stt().latestStream().emitFinal("hello");
        awaitFinalTranscript(harness, "hello");
        harness.vad().latestStream().emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
        awaitCondition(() -> entered.getCount() == 0);

        harness.vad().latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        awaitCondition(() -> harness.session().userState() == UserState.SPEAKING);

        assertThat(interrupted.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(tokenCancelled).isTrue();
    }

    @Test
    void stalePredictionAfterResumedSpeechIsDiscardedByGenerationFence() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        CountDownLatch releaseFirst = new CountDownLatch(1);
        TurnDetector detector = new TurnDetector() {
            @Override
            public double predictEndOfTurn(
                    ChatContext chatContext,
                    String language,
                    io.github.kongweiguang.livekit.agents.CancellationToken token) {
                int call = calls.incrementAndGet();
                if (call == 1) {
                    awaitUninterruptibly(releaseFirst);
                    return 0.05;
                }
                return 0.95;
            }
        };
        Harness harness = start(clock, detector, endpointing(100, 500, 200),
                new CopyOnWriteArrayList<>());
        harness.vad().latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        harness.stt().latestStream().emitFinal("hello");
        awaitFinalTranscript(harness, "hello");
        harness.vad().latestStream().emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
        awaitCondition(() -> calls.get() == 1);

        harness.vad().latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        awaitCondition(() -> harness.session().userState() == UserState.SPEAKING);
        harness.stt().latestStream().emitFinal("world");
        awaitFinalTranscript(harness, "world");
        harness.vad().latestStream().emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
        awaitCondition(() -> calls.get() == 2);
        awaitCondition(() -> clock.pendingTaskCount() >= 4);

        releaseFirst.countDown();
        clock.advance(Duration.ofMillis(100));
        awaitCondition(() -> userMessages(harness.session()).contains("hello world"));
    }

    private Harness start(
            FakeClock clock,
            TurnDetector detector,
            EndpointingOptions endpointing,
            List<SessionEvent> events) throws InterruptedException {
        ScriptedVad vad = new ScriptedVad(clock);
        ScriptedStt stt = new ScriptedStt(clock);
        FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);
        Llm llm = (request, token) -> AsyncStream.of(List.of(LlmChunk.text("ok")));
        Tts tts = Tts.adaptWithTokenizer((text, options, token) ->
                CompletableFuture.completedFuture(AudioFrame.fromPcm16(new short[240], 24_000, 1)));
        AgentSession session = PipelineEngineTestSupport.session(SessionOptions.builder()
                .turnMode(TurnMode.EOU)
                .vad(vad)
                .stt(stt)
                .llm(llm)
                .tts(tts)
                .turnDetector(detector)
                .endpointing(endpointing)
                .clock(clock)
                .build(), clock, sessions);
        session.onEvent(events::add);
        session.start(Agent.builder().build(), input, null,
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();
        awaitCondition(() -> !vad.streams().isEmpty() && !stt.streams().isEmpty());
        return new Harness(session, vad, stt, events);
    }

    private static void emitUserTurn(Harness harness, String transcript)
            throws InterruptedException {
        harness.vad().latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        harness.stt().latestStream().emitFinal(transcript);
        awaitFinalTranscript(harness, transcript);
        harness.vad().latestStream().emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
    }

    private static void awaitFinalTranscript(Harness harness, String text)
            throws InterruptedException {
        awaitCondition(() -> harness.events().stream().anyMatch(event ->
                event instanceof SessionEvent.UserInputTranscribed transcript
                        && transcript.finalTranscript()
                        && transcript.text().equals(text)));
    }

    private static List<String> userMessages(AgentSession session) {
        return session.chatContext().items().stream()
                .filter(ChatMessage.class::isInstance)
                .map(ChatMessage.class::cast)
                .filter(message -> message.role() == ChatRole.USER)
                .map(ChatMessage::content)
                .toList();
    }

    private static EndpointingOptions endpointing(long min, long max, long sttFinal) {
        return EndpointingOptions.fixed(
                Duration.ofMillis(min), Duration.ofMillis(max), Duration.ofMillis(sttFinal));
    }

    private static void awaitCondition(Condition condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.evaluate() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(condition.evaluate()).isTrue();
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean waiting = true;
        while (waiting) {
            try {
                latch.await();
                waiting = false;
            } catch (InterruptedException interrupted) {
                Thread.interrupted();
            }
        }
    }

    private static final class Harness {
        private final AgentSession session;
        private final ScriptedVad vad;
        private final ScriptedStt stt;
        private final List<SessionEvent> events;

        private Harness(
                AgentSession session,
                ScriptedVad vad,
                ScriptedStt stt,
                List<SessionEvent> events) {
            this.session = session;
            this.vad = vad;
            this.stt = stt;
            this.events = events;
        }

        private AgentSession session() {
            return session;
        }

        private ScriptedVad vad() {
            return vad;
        }

        private ScriptedStt stt() {
            return stt;
        }

        private List<SessionEvent> events() {
            return events;
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean evaluate();
    }
}
