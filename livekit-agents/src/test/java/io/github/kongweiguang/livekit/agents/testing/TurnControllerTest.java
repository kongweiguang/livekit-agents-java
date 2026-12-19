/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.turn.ReplySnapshot;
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
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;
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
    void resumedSpeechCancelsPendingEndpointAndWaitsForNewRevisionFinal() {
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
        assertThat(recorder.cancelSpeculativeCount.get()).isGreaterThanOrEqualTo(1);

        // EOS for resumed speech must NOT commit stale revision-1 "hello" at minDelay (100ms).
        onLoop(() -> controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH)));
        advance(Duration.ofMillis(100));
        assertThat(recorder.commits).isEmpty();

        // Once the bounded STT final timeout expires (100 + 200 = 300ms), commit proceeds.
        advance(Duration.ofMillis(200));
        assertThat(recorder.commits).containsExactly("hello");
    }

    @Test
    void p006BookAFlightPauseResumeToBeijingDoesNotCommitStalePrefixEarly() {
        controller = controller(TurnMode.VAD, endpointing(100, 1_000, 400), true, 10_000);

        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.finalTranscript("Book a flight"), "en");
            controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH));
        });
        advance(Duration.ofMillis(50));

        // User resumes and finishes speaking before STT produces any interim/final for segment B.
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH));
        });

        // At minDelay (100ms): stale "Book a flight" MUST NOT commit prematurely.
        advance(Duration.ofMillis(100));
        assertThat(recorder.commits).isEmpty();

        // Fresh final for the resumed speech revision commits the combined turn immediately.
        onLoop(() -> controller.onSttEvent(SpeechEvent.finalTranscript("to Beijing"), "en"));
        assertThat(recorder.commits).containsExactly("Book a flight to Beijing");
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
    void textInputCommitsWithoutSpeakingStateOrSyntheticTranscriptEcho() {
        controller = controller(TurnMode.AUTO, endpointing(100, 500, 200), true, 10_000);
        onLoop(() -> controller.onTextInput("hello from chat"));
        assertThat(recorder.transcripts).isEmpty();
        assertThat(recorder.states).doesNotContain(UserState.SPEAKING);

        Optional<String> committed = onLoop(() -> controller.commitUserTurn());
        assertThat(committed).contains("hello from chat");
        assertThat(recorder.transcripts).isEmpty();
        assertThat(recorder.states).doesNotContain(UserState.SPEAKING);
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

    @Test
    void p004ClearUserTurnAndEmptyCompletionAndCloseResolvePausedCandidate() {
        InterruptionOptions opts = InterruptionOptions.builder()
                .enabled(true)
                .minDuration(Duration.ofMillis(100))
                .resumeFalseInterruption(true)
                .falseInterruptionTimeout(Duration.ofSeconds(2))
                .build();
        controller = controllerWithOptions(
                TurnMode.VAD,
                endpointing(100, 500, 200),
                true,
                10_000,
                "auto",
                () -> new TurnController.ActiveInterruption(7L, opts, true),
                null);

        // Scenario A: pause candidate followed by clearUserTurn() must resume playback.
        onLoop(() -> {
            controller.onAgentSpeechStart();
            controller.onVadEvent(vad(Type.START_OF_SPEECH, 1024, 64, 0, 64, 0, 0));
            controller.onVadEvent(vad(Type.INFERENCE_DONE, 2048, 128, 0, 128, 0, 0));
            controller.clearUserTurn();
        });
        assertThat(recorder.resumedGenerations).containsExactly(7L);
        assertThat(recorder.cancelSpeculativeCount.get()).isGreaterThanOrEqualTo(1);

        // Scenario B: falseInterruptionTimeout (2s) > maxDelay (500ms) with empty transcript.
        onLoop(() -> {
            controller.onVadEvent(vad(Type.START_OF_SPEECH, 4096, 64, 0, 64, 0, 0));
            controller.onVadEvent(vad(Type.INFERENCE_DONE, 5120, 128, 0, 128, 0, 0));
            controller.onVadEvent(vad(Type.END_OF_SPEECH, 6144, 128, 0, 0, 0, 0));
        });
        advance(Duration.ofMillis(500));
        assertThat(recorder.resumedGenerations).containsExactly(7L, 7L);

        // Shutdown while paused must confirm/abort cleanly so output owner is never stranded.
        onLoop(() -> {
            controller.onVadEvent(vad(Type.START_OF_SPEECH, 8192, 64, 0, 64, 0, 0));
            controller.onVadEvent(vad(Type.INFERENCE_DONE, 9216, 128, 0, 128, 0, 0));
            controller.close();
        });
        assertThat(recorder.confirmedGenerations).containsExactly(7L);
        controller = null;
    }

    @Test
    void p103PreemptiveEotUsesRawSilenceForCanonicalLastSpeechSample() {
        AtomicReference<EotPredictionRequest> firstReq = new AtomicReference<>();
        controller = eotController(
                endpointing(300, 2500, 300),
                (req, cb) -> {
                    firstReq.set(req);
                    cb.accept(EotOutcome.completed(new TurnDetector.Prediction(
                            req.requestId(),
                            req.turnId(),
                            req.speechRevision(),
                            0.9,
                            OptionalDouble.empty(),
                            0.5,
                            Duration.ofMillis(10),
                            "test-eot")));
                    return () -> { };
                });

        // 500ms speech (samples 0..8000), then 224ms tentative silence where public silenceDuration == 0.
        onLoop(() -> {
            controller.onVadEvent(vad(Type.START_OF_SPEECH, 1024, 64, 0, 64, 0, 0));
            controller.onVadEvent(vad(Type.INFERENCE_DONE, 11_584, 500, 0, 0, 224, 0));
        });
        // 11584 - (224 * 16 = 3584) = 8000 samples (500ms), NOT 11584 (724ms).
        assertThat(firstReq.get()).isNotNull();
        assertThat(firstReq.get().turnSamples()).isEqualTo(8_000L);
        assertThat(onLoop(() -> controller.snapshot().lastSpeechEndSample())).isEqualTo(8_000L);

        // Confirmed EOS at 8000 + 256ms (4096 samples) = 12096 agrees on the exact same sample.
        onLoop(() -> controller.onVadEvent(vad(Type.END_OF_SPEECH, 12_096, 500, 256, 0, 256, 0)));
        assertThat(onLoop(() -> controller.snapshot().lastSpeechEndSample())).isEqualTo(8_000L);
    }

    @Test
    void p104SampleClockPreventsEndpointingDriftUnderLoopBacklog() {
        Instant origin = clock.instant();
        controller = controller(TurnMode.VAD, endpointing(500, 1_000, 500), true, 10_000);
        onLoop(() -> controller.setSampleClock(
                sampleIndex -> origin.plusMillis(sampleIndex / 16)));

        // Speech starts at sample 0, ends at sample 16000 (media time 1000ms).
        onLoop(() -> {
            controller.onVadEvent(vad(Type.START_OF_SPEECH, 1024, 64, 0, 64, 0, 0));
            controller.onSttEvent(SpeechEvent.finalTranscript("no drift"), "en");
        });
        // Simulate 200ms SessionLoop backlog: EOS at media 1256ms, loop processes at 1456ms.
        advance(Duration.ofMillis(1_456));
        onLoop(() -> controller.onVadEvent(vad(Type.END_OF_SPEECH, 20_096, 1_000, 256, 0, 256, 0)));

        // Anchored to media sample 1000ms -> minDeadline is exactly 1500ms (44ms remaining, NOT 244ms).
        TurnSnapshot snap = onLoop(() -> controller.snapshot());
        assertThat(snap.minDeadline()).isEqualTo(origin.plusMillis(1_500));
        assertThat(recorder.commits).isEmpty();

        advance(Duration.ofMillis(43));
        assertThat(recorder.commits).isEmpty();
        advance(Duration.ofMillis(1));
        assertThat(recorder.commits).containsExactly("no drift");
    }

    @Test
    void p104SampleClockCommitsImmediatelyWhenBacklogPassesDeadline() {
        Instant origin = clock.instant();
        controller = controller(TurnMode.VAD, endpointing(300, 1_000, 300), true, 10_000);
        onLoop(() -> controller.setSampleClock(
                sampleIndex -> origin.plusMillis(sampleIndex / 16)));

        onLoop(() -> {
            controller.onVadEvent(vad(Type.START_OF_SPEECH, 1024, 64, 0, 64, 0, 0));
            controller.onSttEvent(SpeechEvent.finalTranscript("instant"), "en");
        });
        // 400ms backlog puts arrival at 1656ms > 1300ms deadline -> commits immediately on EOS.
        advance(Duration.ofMillis(1_656));
        onLoop(() -> controller.onVadEvent(vad(Type.END_OF_SPEECH, 20_096, 1_000, 256, 0, 256, 0)));
        assertThat(recorder.commits).containsExactly("instant");
    }

    @Test
    void p105LateSttFinalInEotModeDoesNotOpenNewTurn() {
        controller = eotController(endpointing(100, 500, 200), (req, cb) -> () -> { });

        onLoop(() -> controller.onSttEvent(SpeechEvent.finalTranscript("stale final"), "en"));

        assertThat(onLoop(() -> controller.state())).isEqualTo(TurnController.State.IDLE);
        assertThat(recorder.commits).isEmpty();
    }

    @Test
    void p106LateBackchannelFinalDiscardsTurnAndResumesWithoutReopening() {
        InterruptionOptions opts = InterruptionOptions.builder()
                .enabled(true)
                .minDuration(Duration.ofMillis(200))
                .resumeFalseInterruption(true)
                .falseInterruptionTimeout(Duration.ofSeconds(2))
                .build();
        controller = controllerWithOptions(
                TurnMode.EOT,
                endpointing(200, 1_000, 500),
                true,
                10_000,
                "auto",
                () -> new TurnController.ActiveInterruption(9L, opts, true),
                (req, cb) -> () -> { });

        // User overlaps briefly -> pauses candidate -> EOS arrives before late STT final "嗯".
        onLoop(() -> {
            controller.onAgentSpeechStart();
            controller.onVadEvent(vad(Type.START_OF_SPEECH, 1024, 64, 0, 64, 0, 0));
            controller.onVadEvent(vad(Type.INFERENCE_DONE, 3584, 224, 0, 224, 0, 0));
            controller.onVadEvent(vad(Type.END_OF_SPEECH, 4096, 224, 256, 0, 256, 0));
            controller.onSttEvent(SpeechEvent.finalTranscript("嗯"), "zh");
        });

        assertThat(recorder.backchannels).containsExactly("嗯");
        assertThat(recorder.resumedGenerations).containsExactly(9L);
        assertThat(recorder.cancelSpeculativeCount.get()).isGreaterThanOrEqualTo(1);
        assertThat(onLoop(() -> controller.state())).isEqualTo(TurnController.State.IDLE);
        assertThat(recorder.transcripts).isEmpty();
        assertThat(recorder.commits).isEmpty();
    }

    @Test
    void p106BackchannelBelowMinDurationAndWordsIsDiscarded() {
        InterruptionOptions opts = InterruptionOptions.builder()
                .enabled(true)
                .minDuration(Duration.ofMillis(500))
                .minWords(2)
                .resumeFalseInterruption(false)
                .build();
        controller = controllerWithOptions(
                TurnMode.VAD,
                endpointing(100, 500, 300),
                true,
                10_000,
                "auto",
                () -> new TurnController.ActiveInterruption(3L, opts, true),
                null);

        onLoop(() -> {
            controller.onAgentSpeechStart();
            controller.onVadEvent(vad(Type.START_OF_SPEECH, 1024, 64, 0, 64, 0, 0));
            controller.onVadEvent(vad(Type.END_OF_SPEECH, 2048, 128, 256, 0, 256, 0));
            controller.onSttEvent(SpeechEvent.finalTranscript("嗯"), "zh");
        });

        assertThat(recorder.backchannels).containsExactly("嗯");
        assertThat(onLoop(() -> controller.state())).isEqualTo(TurnController.State.IDLE);
        assertThat(recorder.commits).isEmpty();
    }

    @Test
    void p204BackchannelBoundaryEndSuppressesSingleAmbiguousWord() {
        InterruptionOptions opts = InterruptionOptions.builder()
                .enabled(true)
                .minDuration(Duration.ofMillis(100))
                .resumeFalseInterruption(true)
                .falseInterruptionTimeout(Duration.ofSeconds(2))
                .backchannelBoundary(Duration.ofMillis(200), Duration.ofSeconds(1))
                .build();
        AtomicReference<Duration> remaining = new AtomicReference<>(Duration.ofMillis(500));
        controller = controllerWithOptions(
                TurnMode.VAD,
                endpointing(100, 500, 200),
                true,
                10_000,
                "auto",
                () -> new TurnController.ActiveInterruption(4L, opts, true),
                null);
        Supplier<Duration> supplier = remaining::get;
        onLoop(() -> controller.setRemainingAgentAudioSupplier(supplier));

        // Past start boundary (1s elapsed), but inside end boundary (500ms remaining <= 1s).
        onLoop(() -> controller.onAgentSpeechStart());
        advance(Duration.ofSeconds(1));
        onLoop(() -> {
            controller.onVadEvent(vad(Type.START_OF_SPEECH, 1024, 64, 0, 64, 0, 0));
            controller.onVadEvent(vad(Type.INFERENCE_DONE, 2048, 128, 0, 128, 0, 0));
            controller.onSttEvent(SpeechEvent.finalTranscript("weather"), "en");
        });
        assertThat(recorder.confirmedGenerations).isEmpty();

        // Once outside end boundary (5s remaining > 1s), the same ambiguous word confirms barge-in.
        remaining.set(Duration.ofSeconds(5));
        onLoop(() -> controller.onVadEvent(vad(Type.INFERENCE_DONE, 3072, 192, 0, 192, 0, 0)));
        assertThat(recorder.confirmedGenerations).containsExactly(4L);
    }

    @Test
    void p206DetectedLanguageClearsAcrossTurnsAndConfiguredFallbackStaysDistinct() {
        controller = controllerWithOptions(
                TurnMode.VAD,
                endpointing(100, 500, 200),
                true,
                10_000,
                "en",
                () -> null,
                null);

        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(
                    new SpeechEvent(
                            SpeechEvent.Type.INTERIM_TRANSCRIPT,
                            new SpeechData("你好", 0.9, "zh")),
                    "auto");
            controller.onSttEvent(SpeechEvent.finalTranscript("你好"), "auto");
        });
        assertThat(onLoop(() -> controller.snapshot().detectedLanguage())).isEqualTo("zh");

        onLoop(() -> controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH)));
        advance(Duration.ofMillis(100));
        assertThat(onLoop(() -> controller.snapshot().detectedLanguage())).isNull();

        // Next turn with no detected language emits configured fallback without setting detectedLanguage.
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.finalTranscript("hello"), "auto");
        });
        assertThat(onLoop(() -> controller.snapshot().detectedLanguage())).isNull();
        assertThat(recorder.transcripts.getLast()).isEqualTo(new Transcript("hello", true, "en"));
    }

    @Test
    void p111ReplySnapshotMatchesVerifiesAllFields() {
        ChatContext ctx = ChatContext.empty().withItem(ChatMessage.user("hi"));
        ChatContext otherCtx = ChatContext.empty().withItem(ChatMessage.user("different"));
        ReplySnapshot base = ReplySnapshot.of(1, 2, 3, 4, "agent-a", "be brief", "book", ctx);

        assertThat(base.matches(ReplySnapshot.of(1, 2, 3, 4, "agent-a", "be brief", "book", ctx)))
                .isTrue();
        assertThat(base.matches(ReplySnapshot.of(9, 2, 3, 4, "agent-a", "be brief", "book", ctx)))
                .isFalse();
        assertThat(base.matches(ReplySnapshot.of(1, 9, 3, 4, "agent-a", "be brief", "book", ctx)))
                .isFalse();
        assertThat(base.matches(ReplySnapshot.of(1, 2, 9, 4, "agent-a", "be brief", "book", ctx)))
                .isFalse();
        assertThat(base.matches(ReplySnapshot.of(1, 2, 3, 9, "agent-a", "be brief", "book", ctx)))
                .isFalse();
        assertThat(base.matches(ReplySnapshot.of(1, 2, 3, 4, "agent-b", "be brief", "book", ctx)))
                .isFalse();
        assertThat(base.matches(ReplySnapshot.of(1, 2, 3, 4, "agent-a", "other", "book", ctx)))
                .isFalse();
        assertThat(base.matches(ReplySnapshot.of(1, 2, 3, 4, "agent-a", "be brief", "cancel", ctx)))
                .isFalse();
        assertThat(base.matches(ReplySnapshot.of(1, 2, 3, 4, "agent-a", "be brief", "book", otherCtx)))
                .isFalse();
        assertThat(base.matchesGeneration(
                1, 2, 4, "agent-a", "be brief", "book", ctx.items())).isTrue();
    }

    @Test
    void p0cDelayedFinalFromEarlierUtteranceDoesNotFinalizeCurrentRevision() {
        controller = controller(TurnMode.VAD, endpointing(100, 1_000, 400), true, 10_000);

        // Utterance A: samples [1000, 16000]; ASR A is delayed.
        onLoop(() -> {
            controller.onVadEvent(vad(Type.START_OF_SPEECH, 1_000, 0, 0, 0, 0, 0));
            controller.onVadEvent(vad(Type.END_OF_SPEECH, 16_000, 500, 200, 0, 200, 0));
        });
        advance(Duration.ofMillis(50));

        // Utterance B begins at sample 32000 and ends at 48000 (advances speechRevision).
        onLoop(() -> {
            controller.onVadEvent(vad(Type.START_OF_SPEECH, 32_000, 0, 0, 0, 0, 0));
            controller.onVadEvent(vad(Type.END_OF_SPEECH, 48_000, 500, 200, 0, 200, 0));
        });
        advance(Duration.ofMillis(100));
        assertThat(recorder.commits).isEmpty();

        // Delayed final belonging to A (audioEndSample=16000 < B startSample=32000) MUST be dropped.
        onLoop(() -> controller.onSttEvent(
                new SpeechEvent(
                        SpeechEvent.Type.FINAL_TRANSCRIPT,
                        new SpeechData("stale-A", 0.9, "fr"),
                        16_000L),
                "fr"));
        assertThat(recorder.commits).isEmpty();
        assertThat(onLoop(() -> controller.snapshot().detectedLanguage())).isNull();
        assertThat(recorder.transcripts).isEmpty();

        // Fresh final belonging to B (audioEndSample=48000) commits cleanly.
        onLoop(() -> controller.onSttEvent(
                new SpeechEvent(
                        SpeechEvent.Type.FINAL_TRANSCRIPT,
                        new SpeechData("fresh-B", 0.9, "en"),
                        48_000L),
                "en"));
        assertThat(recorder.commits).containsExactly("fresh-B");
    }

    @Test
    void p2aFirstSttModeInterimLanguagePreservedAcrossBlankFinal() {
        controller = controllerWithOptions(
                TurnMode.STT,
                endpointing(100, 500, 200),
                true,
                10_000,
                "en",
                () -> null,
                null);

        onLoop(() -> {
            controller.onSttEvent(
                    new SpeechEvent(
                            SpeechEvent.Type.INTERIM_TRANSCRIPT,
                            new SpeechData("你好", 0.9, "zh")),
                    "zh");
            controller.onSttEvent(SpeechEvent.finalTranscript("你好"), null);
        });

        assertThat(onLoop(() -> controller.snapshot().detectedLanguage())).isEqualTo("zh");
        assertThat(recorder.transcripts.getLast()).isEqualTo(new Transcript("你好", true, "zh"));
    }

    private TurnController controller(
            TurnMode mode,
            EndpointingOptions endpointing,
            boolean sttEnabled,
            long awayMillis) {
        return controllerWithOptions(
                mode, endpointing, sttEnabled, awayMillis, "auto", () -> null, null);
    }

    private TurnController controllerWithOptions(
            TurnMode mode,
            EndpointingOptions endpointing,
            boolean sttEnabled,
            long awayMillis,
            String configuredLanguage,
            TurnController.InterruptionSource interruptionSource,
            TurnController.EotCoordinator coordinator) {
        TurnHandlingOptions handling = TurnHandlingOptions.builder()
                .turnMode(mode == TurnMode.EOT ? TurnMode.AUTO : mode)
                .endpointing(endpointing)
                .eotMinSilenceDuration(Duration.ofMillis(200))
                .eotPredictionTimeout(Duration.ofSeconds(1))
                .build();
        return loop.submit(() -> new TurnController(
                loop,
                mode,
                handling,
                Duration.ofMillis(awayMillis),
                sttEnabled,
                new Vad.Capabilities(mode != TurnMode.STT, true, true),
                16_000,
                configuredLanguage,
                recorder,
                interruptionSource,
                coordinator,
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
        private final List<Long> resumedGenerations = new CopyOnWriteArrayList<>();
        private final List<Long> confirmedGenerations = new CopyOnWriteArrayList<>();
        private final List<String> backchannels = new CopyOnWriteArrayList<>();
        private final AtomicInteger cancelSpeculativeCount = new AtomicInteger();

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
        public void onResumeFalseInterruption(long speechGeneration) {
            resumedGenerations.add(speechGeneration);
        }

        @Override
        public CompletableFuture<Void> onConfirmInterruption(long speechGeneration) {
            confirmedGenerations.add(speechGeneration);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void onBackchannelDetected(String text, OptionalDouble probability) {
            backchannels.add(text);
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

        @Override
        public void onCancelSpeculative() {
            cancelSpeculativeCount.incrementAndGet();
        }
    }
}
