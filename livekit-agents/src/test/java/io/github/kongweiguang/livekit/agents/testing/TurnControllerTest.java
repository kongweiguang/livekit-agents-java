/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController.EotOutcome;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController.EotPredictionRequest;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController.PreemptiveGenerationEvent;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController.PreemptiveStaleEvent;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnSnapshot;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechData;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent.Type;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class TurnControllerTest {
    private FakeClock clock;
    private SessionLoop loop;
    private Recorder recorder;
    private TurnController controller;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
        loop = new SessionLoop("turn-controller-test", SessionLoopTest.fakeTimers(clock));
        recorder = new Recorder();
    }

    @AfterEach
    void tearDown() {
        if (controller != null) {
            onLoop(() -> controller.close());
        }
        loop.close();
        loop.awaitTermination(Duration.ofSeconds(1));
    }

    @Test
    void vadCommitsOneFinalAtMinDelayWithLanguage() {
        controller = controller(TurnMode.VAD, endpointing(100, 500, 200), true, 10_000);

        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.finalTranscript(" hello "), "en");
            controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH));
        });
        advance(Duration.ofMillis(99));
        assertThat(recorder.commits).isEmpty();

        advance(Duration.ofMillis(1));
        advance(Duration.ofSeconds(1));

        assertThat(recorder.commits).containsExactly("hello");
        assertThat(recorder.transcripts).containsExactly(new Transcript("hello", true, "en"));
        assertThat(recorder.states).contains(UserState.SPEAKING, UserState.LISTENING);
    }

    @Test
    void resumedSpeechCancelsPendingEndpointAndKeepsTurnAttribution() {
        controller = controller(TurnMode.VAD, endpointing(100, 500, 200), true, 10_000);
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.finalTranscript("hello"), "auto");
            controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH));
        });
        advance(Duration.ofMillis(50));

        onLoop(() -> controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH)));
        advance(Duration.ofSeconds(1));
        assertThat(recorder.commits).isEmpty();

        onLoop(() -> controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH)));
        advance(Duration.ofMillis(100));
        assertThat(recorder.commits).containsExactly("hello");
    }

    @Test
    void lateFinalInsideSttWindowCommitsImmediatelyAndOnlyOnce() {
        controller = controller(TurnMode.VAD, endpointing(100, 500, 200), true, 10_000);
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH));
        });
        advance(Duration.ofMillis(100));
        assertThat(recorder.commits).isEmpty();

        onLoop(() -> controller.onSttEvent(SpeechEvent.finalTranscript("late"), "auto"));
        advance(Duration.ofSeconds(1));

        assertThat(recorder.commits).containsExactly("late");
    }

    @Test
    void emptySpeechAndFinalOutsideAttributionWindowDoNotCommit() {
        controller = controller(TurnMode.VAD, endpointing(100, 500, 200), true, 10_000);
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.finalTranscript("   "), "auto");
            controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH));
        });
        advance(Duration.ofMillis(301));
        assertThat(recorder.commits).isEmpty();

        onLoop(() -> controller.onSttEvent(SpeechEvent.finalTranscript("too-late"), "auto"));
        advance(Duration.ofSeconds(1));

        assertThat(recorder.commits).isEmpty();
        assertThat(recorder.transcripts)
                .containsExactly(new Transcript("too-late", true, "auto"));
    }

    @Test
    void interimFallbackIsBoundedBySttTimeoutAndMaxDelay() {
        controller = controller(TurnMode.VAD, endpointing(100, 500, 1_000), true, 10_000);
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.interim("draft"), "auto");
            controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH));
        });
        advance(Duration.ofMillis(499));
        assertThat(recorder.commits).isEmpty();

        advance(Duration.ofMillis(1));
        assertThat(recorder.commits).containsExactly("draft");
    }

    @Test
    void sttModeUsesSttBoundariesAndIgnoresIndependentVad() {
        controller = controller(TurnMode.STT, endpointing(100, 500, 200), true, 10_000);
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.startOfSpeech(), "en");
            controller.onSttEvent(SpeechEvent.interim("hel"), "en");
            controller.onSttEvent(SpeechEvent.endOfSpeech(), "en");
        });
        advance(Duration.ofMillis(100));
        assertThat(recorder.commits).isEmpty();

        onLoop(() -> controller.onSttEvent(SpeechEvent.finalTranscript("hello"), "en"));
        assertThat(recorder.commits).containsExactly("hello");
        assertThat(recorder.transcripts).containsExactly(
                new Transcript("hel", false, "en"),
                new Transcript("hello", true, "en"));
    }

    @Test
    void manualModeCommitsOnceAndClearDropsBufferedText() {
        controller = controller(TurnMode.MANUAL, endpointing(100, 500, 200), true, 10_000);
        onLoop(() -> controller.onManualTranscript("first", "auto"));
        advance(Duration.ofSeconds(1));
        assertThat(recorder.commits).isEmpty();

        Optional<String> committed = onLoop(() -> controller.commitUserTurn());
        assertThat(committed).contains("first");
        assertThat(onLoop(() -> controller.commitUserTurn())).isEmpty();
        assertThat(recorder.commits).isEmpty();

        onLoop(() -> {
            controller.onSttEvent(SpeechEvent.interim("discard"), "auto");
            controller.clearUserTurn();
        });
        assertThat(onLoop(() -> controller.commitUserTurn())).isEmpty();
    }

    @Test
    void userAwayTimeoutFiresWithoutSleeping() {
        controller = controller(TurnMode.MANUAL, endpointing(100, 500, 200), true, 500);
        onLoop(() -> controller.onManualTranscript("hello", "auto"));
        advance(Duration.ofMillis(499));
        assertThat(recorder.states).doesNotContain(UserState.AWAY);

        advance(Duration.ofMillis(1));
        assertThat(recorder.states).contains(UserState.SPEAKING, UserState.AWAY);
    }

    @Test
    void b01AutoBoundaryEventsNeverOverwriteDetectedLanguageAndSkippedEotIsReported() {
        AtomicReference<EotPredictionRequest> lastReq = new AtomicReference<>();
        controller = eotController(
                endpointing(100, 500, 200),
                (req, cb) -> {
                    lastReq.set(req);
                    cb.accept(EotOutcome.skipped("unsupported_language", req.language()));
                    return () -> { };
                });

        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(
                    new SpeechEvent(
                            SpeechEvent.Type.INTERIM_TRANSCRIPT,
                            new SpeechData("你好", 1.0, "zh")),
                    "zh");
            controller.onSttEvent(SpeechEvent.endOfSpeech(), "auto");
            controller.onSttEvent(SpeechEvent.finalTranscript("你好"), "auto");
        });

        TurnSnapshot snap = onLoop(() -> controller.snapshot());
        assertThat(snap.detectedLanguage()).isEqualTo("zh");

        onLoop(() -> controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH)));
        advance(Duration.ofMillis(100));

        assertThat(lastReq.get()).isNotNull();
        assertThat(lastReq.get().language()).isEqualTo("zh");
        assertThat(recorder.eotSkipped).containsExactly("unsupported_language:zh");
        assertThat(recorder.commits).containsExactly("你好");
    }

    @Test
    void b02NewInterimAfterFinalWaitsForSecondFinalOrSttTimeout() {
        controller = controller(TurnMode.VAD, endpointing(100, 1000, 300), true, 10_000);

        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.finalTranscript("hello"), "en");
            controller.onSttEvent(SpeechEvent.interim("wor"), "en");
            controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH));
        });

        // At minDelay (100ms): pending interim "wor" must NOT be prematurely committed
        advance(Duration.ofMillis(100));
        assertThat(recorder.commits).isEmpty();

        // Finalizing the second segment commits immediately
        onLoop(() -> controller.onSttEvent(SpeechEvent.finalTranscript("world"), "en"));
        assertThat(recorder.commits).containsExactly("hello world");
    }

    @Test
    void b03VadSilenceAndInferenceDurationAreSubtractedFromMinDelay() {
        controller = controller(TurnMode.VAD, endpointing(500, 2000, 500), true, 10_000);

        onLoop(() -> {
            controller.onVadEvent(new VadEvent(
                    Type.START_OF_SPEECH,
                    1024L,
                    Duration.ofMillis(64),
                    0.9,
                    true,
                    Duration.ofMillis(64),
                    Duration.ZERO,
                    Duration.ofMillis(64),
                    Duration.ZERO,
                    Duration.ofMillis(2)));
            controller.onSttEvent(SpeechEvent.finalTranscript("done"), "en");
        });
        advance(Duration.ofMillis(750));

        // VAD waited 250ms silence + 5ms inference -> only 245ms of the 500ms minDelay remains
        onLoop(() -> controller.onVadEvent(new VadEvent(
                Type.END_OF_SPEECH,
                16_000L,
                Duration.ofSeconds(1),
                0.1,
                false,
                Duration.ofMillis(500),
                Duration.ofMillis(250),
                Duration.ZERO,
                Duration.ofMillis(250),
                Duration.ofMillis(5))));

        advance(Duration.ofMillis(244));
        assertThat(recorder.commits).isEmpty();

        advance(Duration.ofMillis(1));
        assertThat(recorder.commits).containsExactly("done");
    }

    @Test
    void preemptive200msSilenceStartsEotCancelsOnResumeAndReusesCompletedPrediction() {
        AtomicInteger calls = new AtomicInteger();
        AtomicBoolean cancelledFirst = new AtomicBoolean();
        AtomicReference<Consumer<EotOutcome>> pendingCb = new AtomicReference<>();
        AtomicReference<EotPredictionRequest> secondReq = new AtomicReference<>();

        controller = eotController(
                endpointing(300, 2500, 300),
                (req, cb) -> {
                    int index = calls.incrementAndGet();
                    if (index == 1) {
                        pendingCb.set(cb);
                        return () -> cancelledFirst.set(true);
                    }
                    secondReq.set(req);
                    cb.accept(EotOutcome.completed(new TurnDetector.Prediction(
                            req.requestId(),
                            req.turnId(),
                            req.speechRevision(),
                            0.92,
                            OptionalDouble.empty(),
                            0.5,
                            Duration.ofMillis(15),
                            "smart-turn-v3")));
                    return () -> { };
                });

        // 1. Speech starts, then 200ms raw silence triggers PAUSING + first EOT prediction
        onLoop(() -> {
            controller.onVadEvent(vad(Type.START_OF_SPEECH, 1024, 64, 0, 64, 0, 0));
            controller.onVadEvent(vad(Type.INFERENCE_DONE, 4224, 64, 200, 0, 200, 0));
        });
        assertThat(onLoop(() -> controller.state())).isEqualTo(TurnController.State.PAUSING);
        assertThat(calls.get()).isEqualTo(1);
        long revAfterPause = onLoop(() -> controller.snapshot().speechRevision());

        // 2. User resumes speaking -> speechRevision increments, stale EOT cancelled, state SPEAKING
        onLoop(() -> controller.onVadEvent(vad(Type.INFERENCE_DONE, 4736, 96, 0, 32, 0, 0)));
        assertThat(onLoop(() -> controller.state())).isEqualTo(TurnController.State.SPEAKING);
        assertThat(cancelledFirst.get()).isTrue();
        long revAfterResume = onLoop(() -> controller.snapshot().speechRevision());
        assertThat(revAfterResume).isGreaterThan(revAfterPause);

        // Stale response for first request is silently dropped
        onLoop(() -> pendingCb.get().accept(EotOutcome.completed(new TurnDetector.Prediction(
                1L, 1L, revAfterPause, 0.1, OptionalDouble.empty(), 0.5, Duration.ZERO, "test"))));
        assertThat(recorder.eotPredicted).isEmpty();

        // 3. Second 200ms silence triggers second EOT prediction & completes before EOS
        onLoop(() -> {
            controller.onVadEvent(vad(Type.INFERENCE_DONE, 8000, 96, 200, 0, 200, 0));
            controller.onSttEvent(SpeechEvent.finalTranscript("finished"), "en");
        });
        assertThat(calls.get()).isEqualTo(2);
        assertThat(recorder.eotPredicted).hasSize(1);

        // 4. VAD EOS (with 250ms silence) transitions to ENDPOINTING and reuses cached prediction
        onLoop(() -> controller.onVadEvent(vad(Type.END_OF_SPEECH, 8800, 96, 250, 0, 250, 5)));
        assertThat(calls.get()).isEqualTo(2);

        advance(Duration.ofMillis(45));
        assertThat(recorder.commits).containsExactly("finished");
    }

    @Test
    void preflightAndDivergingInterimEmitPreemptiveGenerationAndStaleHooks() {
        controller = controller(TurnMode.VAD, endpointing(100, 500, 200), true, 10_000);
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.preflight("what is"), "en");
            controller.onSttEvent(SpeechEvent.interim("what is the weather"), "en");
        });

        assertThat(recorder.preemptiveGenerations)
                .extracting(PreemptiveGenerationEvent::transcript)
                .containsExactly("what is");
        assertThat(recorder.preemptiveStales)
                .extracting(PreemptiveStaleEvent::transcript)
                .containsExactly("what is the weather");
    }

    private TurnController controller(
            TurnMode mode,
            EndpointingOptions endpointing,
            boolean sttEnabled,
            long awayMillis) {
        return loop.submit(() -> new TurnController(
                loop,
                mode,
                endpointing,
                Duration.ofMillis(awayMillis),
                sttEnabled,
                recorder,
                () -> null,
                clock)).join();
    }

    private TurnController eotController(
            EndpointingOptions endpointing, TurnController.EotCoordinator coordinator) {
        TurnHandlingOptions handling = TurnHandlingOptions.builder()
                .turnMode(TurnMode.AUTO)
                .endpointing(endpointing)
                .eotMinSilenceDuration(Duration.ofMillis(200))
                .eotPredictionTimeout(Duration.ofSeconds(1))
                .build();
        return loop.submit(() -> new TurnController(
                loop,
                TurnMode.EOT,
                handling,
                Duration.ofSeconds(10),
                true,
                new Vad.Capabilities(true, true, true),
                16_000,
                "auto",
                recorder,
                () -> null,
                coordinator,
                clock)).join();
    }

    private static VadEvent vad(
            Type type,
            long sampleIndex,
            long speechMs,
            long silenceMs,
            long rawSpeechMs,
            long rawSilenceMs,
            long inferMs) {
        return new VadEvent(
                type,
                sampleIndex,
                Duration.ofMillis(sampleIndex / 16),
                type == Type.END_OF_SPEECH ? 0.1 : 0.9,
                type != Type.END_OF_SPEECH,
                Duration.ofMillis(speechMs),
                Duration.ofMillis(silenceMs),
                Duration.ofMillis(rawSpeechMs),
                Duration.ofMillis(rawSilenceMs),
                Duration.ofMillis(inferMs));
    }

    private static EndpointingOptions endpointing(
            long minMillis, long maxMillis, long finalMillis) {
        return EndpointingOptions.fixed(
                Duration.ofMillis(minMillis),
                Duration.ofMillis(maxMillis),
                Duration.ofMillis(finalMillis));
    }

    private void advance(Duration duration) {
        clock.advance(duration);
        for (int i = 0; i < 4; i++) {
            loop.submit(() -> null).join();
            clock.runDueTasks();
        }
        loop.submit(() -> null).join();
    }

    private void onLoop(Runnable action) {
        loop.submit(() -> {
            action.run();
            return null;
        }).join();
    }

    private <T> T onLoop(java.util.concurrent.Callable<T> action) {
        return loop.submit(action).join();
    }

    private record Transcript(String text, boolean finalTranscript, String language) {
    }

    private static final class Recorder implements TurnController.Callbacks {
        private final List<UserState> states = new CopyOnWriteArrayList<>();
        private final List<Transcript> transcripts = new CopyOnWriteArrayList<>();
        private final List<String> commits = new CopyOnWriteArrayList<>();
        private final List<TurnDetector.Prediction> eotPredicted = new CopyOnWriteArrayList<>();
        private final List<String> eotSkipped = new CopyOnWriteArrayList<>();
        private final List<PreemptiveGenerationEvent> preemptiveGenerations =
                new CopyOnWriteArrayList<>();
        private final List<PreemptiveStaleEvent> preemptiveStales = new CopyOnWriteArrayList<>();

        @Override
        public void onUserStateChanged(UserState state) {
            states.add(state);
        }

        @Override
        public void onTranscript(String text, boolean finalTranscript, String language) {
            transcripts.add(new Transcript(text, finalTranscript, language));
        }

        @Override
        public void onTurnCompleted(String text) {
            commits.add(text);
        }

        @Override
        public void onEotPredicted(TurnDetector.Prediction prediction) {
            eotPredicted.add(prediction);
        }

        @Override
        public void onEotSkipped(String reason, String language) {
            eotSkipped.add(reason + ":" + language);
        }

        @Override
        public void onPreemptiveGeneration(PreemptiveGenerationEvent event) {
            preemptiveGenerations.add(event);
        }

        @Override
        public void onPreemptiveStale(PreemptiveStaleEvent event) {
            preemptiveStales.add(event);
        }
    }
}
