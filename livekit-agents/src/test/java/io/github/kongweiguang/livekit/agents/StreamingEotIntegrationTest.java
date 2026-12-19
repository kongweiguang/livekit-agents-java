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
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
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
import java.util.OptionalDouble;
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

/**
 * End-to-end deterministic tests for streaming audio EOT: 200ms preemptive trigger before 250ms
 * EOS, resume cancellation, low-probability extension to maxDelay, timeout fallback, B01 auto
 * language execution, and B03 non-stacked silence waiting.
 */
@Timeout(15)
class StreamingEotIntegrationTest {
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
    void preemptiveEotFiresAt200msSilenceBefore250msEosAndDoesNotDoubleWait() throws Exception {
        FakeVad vad = new FakeVad();
        ScriptedStt stt = new ScriptedStt(clock);
        RecordingEot detector = new RecordingEot();
        CountDownLatch llmCalled = new CountDownLatch(1);
        Llm llm = (request, token) -> {
            llmCalled.countDown();
            return AsyncStream.of(List.of(LlmChunk.text("reply")));
        };
        Tts tts = Tts.adaptWithTokenizer((text, opts, token) ->
                CompletableFuture.completedFuture(AudioFrame.fromPcm16(new short[240], 24_000, 1)));
        EventRecorder events = new EventRecorder();
        FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);

        AgentSession session = PipelineEngineTestSupport.session(
                SessionOptions.builder()
                        .vad(vad)
                        .stt(stt)
                        .llm(llm)
                        .tts(tts)
                        .turnHandling(TurnHandlingOptions.builder()
                                .turnMode(TurnMode.EOT)
                                .turnDetector(detector)
                                .eotMinSilenceDuration(Duration.ofMillis(200))
                                .endpointing(EndpointingOptions.fixed(
                                        Duration.ofMillis(300),
                                        Duration.ofMillis(1_500),
                                        Duration.ofMillis(500)))
                                .build())
                        .clock(clock)
                        .build(),
                clock,
                sessions);
        session.onEvent(events);
        session.start(Agent.builder().build(), input,
                new ImmediateAudioOutput(), new ImmediateTextOutput()).join();
        await(() -> vad.stream != null && detector.stream != null && !stt.streams().isEmpty());

        input.emit(AudioFrame.fromPcm16(new short[320], 16_000, 1));
        vad.emit(new VadEvent(
                VadEvent.Type.START_OF_SPEECH, 3_200L, Duration.ofMillis(200), 0.9, true,
                Duration.ofMillis(200), Duration.ZERO, Duration.ofMillis(200), Duration.ZERO,
                Duration.ZERO));
        await(() -> session.userState() == UserState.SPEAKING);
        stt.latestStream().emitFinal("hello auto");
        events.awaitFinalTranscript();

        // 200ms raw silence triggers preemptive EOT BEFORE 250ms END_OF_SPEECH (B01: auto lang).
        vad.emit(new VadEvent(
                VadEvent.Type.INFERENCE_DONE, 6_400L, Duration.ofMillis(400), 0.1, false,
                Duration.ofMillis(200), Duration.ZERO, Duration.ZERO, Duration.ofMillis(200),
                Duration.ZERO));
        await(() -> detector.predictions.size() == 1);
        assertThat(detector.predictions.getFirst().language()).isNull();
        detector.completeNext(0.95, 0.5);
        await(() -> events.all.stream().anyMatch(SessionEvent.EotPredicted.class::isInstance));

        // B03: EOS reports 250ms already elapsed silence; only 50ms more is needed to hit 300ms min.
        vad.emit(new VadEvent(
                VadEvent.Type.END_OF_SPEECH, 7_200L, Duration.ofMillis(450), 0.05, false,
                Duration.ofMillis(200), Duration.ofMillis(250), Duration.ZERO,
                Duration.ofMillis(250), Duration.ZERO));
        await(() -> session.userState() == UserState.LISTENING);
        session.awaitLoopBarrier();

        assertThat(llmCalled.getCount()).isEqualTo(1);
        clock.advance(Duration.ofMillis(50));
        await(llmCalled);
        await(() -> messages(session).contains(ChatMessage.assistant("reply")));
        assertThat(detector.predictions).hasSize(1);
    }

    @Test
    void speechResumptionCancelsInFlightEotPredictionAndLowProbExtendsToMaxDelay()
            throws Exception {
        FakeVad vad = new FakeVad();
        ScriptedStt stt = new ScriptedStt(clock);
        RecordingEot detector = new RecordingEot();
        CountDownLatch llmCalled = new CountDownLatch(1);
        Llm llm = (request, token) -> {
            llmCalled.countDown();
            return AsyncStream.of(List.of(LlmChunk.text("done")));
        };
        Tts tts = Tts.adaptWithTokenizer((text, opts, token) ->
                CompletableFuture.completedFuture(AudioFrame.fromPcm16(new short[240], 24_000, 1)));
        EventRecorder events = new EventRecorder();
        FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);

        AgentSession session = PipelineEngineTestSupport.session(
                SessionOptions.builder()
                        .vad(vad)
                        .stt(stt)
                        .llm(llm)
                        .tts(tts)
                        .turnHandling(TurnHandlingOptions.builder()
                                .turnMode(TurnMode.EOT)
                                .turnDetector(detector)
                                .eotMinSilenceDuration(Duration.ofMillis(200))
                                .endpointing(EndpointingOptions.fixed(
                                        Duration.ofMillis(300),
                                        Duration.ofMillis(1_000),
                                        Duration.ofMillis(500)))
                                .build())
                        .clock(clock)
                        .build(),
                clock,
                sessions);
        session.onEvent(events);
        session.start(Agent.builder().build(), input,
                new ImmediateAudioOutput(), new ImmediateTextOutput()).join();
        await(() -> vad.stream != null && detector.stream != null && !stt.streams().isEmpty());

        vad.emit(new VadEvent(
                VadEvent.Type.START_OF_SPEECH, 1_600L, Duration.ofMillis(100), 0.9, true,
                Duration.ofMillis(100), Duration.ZERO, Duration.ofMillis(100), Duration.ZERO,
                Duration.ZERO));
        await(() -> session.userState() == UserState.SPEAKING);

        // First pause triggers prediction #1.
        vad.emit(new VadEvent(
                VadEvent.Type.INFERENCE_DONE, 4_800L, Duration.ofMillis(300), 0.1, false,
                Duration.ofMillis(100), Duration.ZERO, Duration.ZERO, Duration.ofMillis(200),
                Duration.ZERO));
        await(() -> detector.predictions.size() == 1);
        long firstRequestId = detector.predictions.getFirst().requestId();

        // Resuming speech cancels prediction #1 immediately.
        vad.emit(new VadEvent(
                VadEvent.Type.INFERENCE_DONE, 5_600L, Duration.ofMillis(350), 0.9, true,
                Duration.ofMillis(150), Duration.ZERO, Duration.ofMillis(50), Duration.ZERO,
                Duration.ZERO));
        await(() -> detector.cancelledIds.contains(firstRequestId));
        detector.completeAt(0, 0.99, 0.5); // stale late completion must be ignored

        stt.latestStream().emitFinal("actually wait");
        events.awaitFinalTranscript();

        // Second pause triggers prediction #2 returning low probability -> extend to maxDelay.
        vad.emit(new VadEvent(
                VadEvent.Type.INFERENCE_DONE, 8_800L, Duration.ofMillis(550), 0.1, false,
                Duration.ofMillis(150), Duration.ZERO, Duration.ZERO, Duration.ofMillis(200),
                Duration.ZERO));
        await(() -> detector.predictions.size() == 2);
        detector.completeAt(1, 0.15, 0.5);
        await(() -> events.all.stream().anyMatch(SessionEvent.EotPredicted.class::isInstance));

        vad.emit(new VadEvent(
                VadEvent.Type.END_OF_SPEECH, 9_600L, Duration.ofMillis(600), 0.05, false,
                Duration.ofMillis(150), Duration.ofMillis(250), Duration.ZERO,
                Duration.ofMillis(250), Duration.ZERO));
        await(() -> session.userState() == UserState.LISTENING);
        session.awaitLoopBarrier();

        // Advancing past minDelay (50ms remaining) must NOT commit yet due to low EOT probability.
        clock.advance(Duration.ofMillis(200));
        session.awaitLoopBarrier();
        assertThat(llmCalled.getCount()).isEqualTo(1);

        // Reaching hardDeadline (1000ms - 250ms = 750ms after EOS) commits the turn.
        clock.advance(Duration.ofMillis(550));
        await(llmCalled);
    }

    @Test
    void eotTimeoutFallsBackGracefullyAndEmitsSkippedEvent() throws Exception {
        FakeVad vad = new FakeVad();
        ScriptedStt stt = new ScriptedStt(clock);
        RecordingEot detector = new RecordingEot();
        CountDownLatch llmCalled = new CountDownLatch(1);
        Llm llm = (request, token) -> {
            llmCalled.countDown();
            return AsyncStream.of(List.of(LlmChunk.text("fallback")));
        };
        Tts tts = Tts.adaptWithTokenizer((text, opts, token) ->
                CompletableFuture.completedFuture(AudioFrame.fromPcm16(new short[240], 24_000, 1)));
        EventRecorder events = new EventRecorder();

        AgentSession session = PipelineEngineTestSupport.session(
                SessionOptions.builder()
                        .vad(vad)
                        .stt(stt)
                        .llm(llm)
                        .tts(tts)
                        .turnHandling(TurnHandlingOptions.builder()
                                .turnMode(TurnMode.EOT)
                                .turnDetector(detector)
                                .eotMinSilenceDuration(Duration.ofMillis(200))
                                .eotPredictionTimeout(Duration.ofMillis(120))
                                .endpointing(EndpointingOptions.fixed(
                                        Duration.ofMillis(300),
                                        Duration.ofMillis(1_000),
                                        Duration.ofMillis(500)))
                                .build())
                        .clock(clock)
                        .build(),
                clock,
                sessions);
        session.onEvent(events);
        session.start(Agent.builder().build(), new FakeAudioInput(clock, 16_000, 1),
                new ImmediateAudioOutput(), new ImmediateTextOutput()).join();
        await(() -> vad.stream != null && detector.stream != null && !stt.streams().isEmpty());

        vad.emit(new VadEvent(
                VadEvent.Type.START_OF_SPEECH, 1_600L, Duration.ofMillis(100), 0.9, true,
                Duration.ofMillis(100), Duration.ZERO, Duration.ofMillis(100), Duration.ZERO,
                Duration.ZERO));
        await(() -> session.userState() == UserState.SPEAKING);
        stt.latestStream().emitFinal("slow detector");
        events.awaitFinalTranscript();

        vad.emit(new VadEvent(
                VadEvent.Type.END_OF_SPEECH, 5_600L, Duration.ofMillis(350), 0.05, false,
                Duration.ofMillis(100), Duration.ofMillis(250), Duration.ZERO,
                Duration.ofMillis(250), Duration.ZERO));
        await(() -> detector.predictions.size() == 1);
        session.awaitLoopBarrier();

        clock.advance(Duration.ofMillis(120));
        await(() -> events.all.stream().anyMatch(e ->
                e instanceof SessionEvent.EotPredictionSkipped skipped
                        && "timeout".equals(skipped.reason())));
        await(llmCalled);
    }

    private static final class FakeVad implements Vad {
        private volatile FakeVadStream stream;

        @Override
        public Capabilities capabilities() {
            return new Capabilities(true, true, true);
        }

        @Override
        public VadStream openStream(CancellationToken cancellationToken) {
            stream = new FakeVadStream();
            return stream;
        }

        void emit(VadEvent event) {
            stream.events.send(event, CancellationToken.none());
        }
    }

    private static final class FakeVadStream implements Vad.VadStream {
        private final AsyncStream.Channel<VadEvent> events = AsyncStream.channel(32);

        @Override
        public void pushFrame(AudioFrame frame) {
        }

        @Override
        public void flush() {
        }

        @Override
        public void endInput() {
            events.complete();
        }

        @Override
        public AsyncStream<VadEvent> events() {
            return events;
        }

        @Override
        public void close() {
            events.close();
        }
    }

    private static final class RecordingEot implements TurnDetector {
        private final List<PredictionRequest> predictions = new CopyOnWriteArrayList<>();
        private final List<CompletableFuture<Prediction>> futures = new CopyOnWriteArrayList<>();
        private final List<Long> cancelledIds = new CopyOnWriteArrayList<>();
        private volatile Stream stream;

        @Override
        public Capabilities capabilities() {
            return new Capabilities(true, false, false, 16_000);
        }

        @Override
        public Stream openStream(StreamOptions options, CancellationToken cancellationToken) {
            stream = new Stream() {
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
                    CompletableFuture<Prediction> future = new CompletableFuture<>();
                    predictions.add(request);
                    futures.add(future);
                    return future;
                }

                @Override
                public void cancelPrediction(long requestId) {
                    cancelledIds.add(requestId);
                }

                @Override
                public void reset(long turnId) {
                }

                @Override
                public void close() {
                }
            };
            return stream;
        }

        void completeNext(double probability, double threshold) {
            completeAt(futures.size() - 1, probability, threshold);
        }

        void completeAt(int index, double probability, double threshold) {
            PredictionRequest req = predictions.get(index);
            futures.get(index).complete(new Prediction(
                    req.requestId(),
                    req.turnId(),
                    req.speechRevision(),
                    probability,
                    OptionalDouble.empty(),
                    threshold,
                    Duration.ofMillis(10),
                    "recording-eot"));
        }
    }
}
