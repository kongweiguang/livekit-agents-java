/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Duration;
import java.util.List;
import java.util.OptionalDouble;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Unit tests for {@link BargeInTracker} covering STT barrier ordering, B13 VAD speech duration
 * truth, and Phase 5 false-interruption pause/resume recovery with backchannels.
 */
@Timeout(5)
class BargeInTrackerTest {
    private FakeClock clock;
    private SessionLoop loop;
    private TurnController controller;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
        loop = new SessionLoop("barge-in-tracker-test", fakeTimers(clock));
    }

    @AfterEach
    void tearDown() {
        if (controller != null) {
            loop.submit(() -> {
                controller.close();
                return null;
            }).join();
        }
        loop.close();
        loop.awaitTermination(Duration.ofSeconds(1));
    }

    @Test
    void finalWordsTriggerBargeInBeforeZeroDelayEndpointAndTurnWaitsForBarrier() {
        CompletableFuture<Void> barrier = new CompletableFuture<>();
        List<String> calls = new CopyOnWriteArrayList<>();
        InterruptionOptions options = InterruptionOptions.builder()
                .minDuration(Duration.ZERO)
                .minWords(2)
                .build();
        controller = loop.submit(() -> new TurnController(
                loop,
                TurnMode.STT,
                TurnHandlingOptions.builder()
                        .turnMode(TurnMode.STT)
                        .endpointing(EndpointingOptions.fixed(
                                Duration.ZERO, Duration.ofMillis(500), Duration.ofMillis(100)))
                        .build(),
                Duration.ofSeconds(10),
                true,
                new Vad.Capabilities(true, true, true),
                16_000,
                "en",
                new TurnController.Callbacks() {
                    @Override
                    public void onUserStateChanged(UserState state) {
                    }

                    @Override
                    public void onTranscript(String text, boolean finalTranscript, String language) {
                    }

                    @Override
                    public void onTurnCompleted(String text) {
                        calls.add("turn:" + text);
                    }

                    @Override
                    public CompletableFuture<Void> onBargeInAsync(long speechGeneration) {
                        calls.add("barge:" + speechGeneration);
                        return barrier;
                    }
                },
                () -> new TurnController.ActiveInterruption(7, options, true),
                null,
                clock)).join();

        loop.submit(() -> {
            controller.onSttEvent(SpeechEvent.finalTranscript("hello world"), "en");
            return null;
        }).join();
        clock.runDueTasks();
        loop.submit(() -> null).join();

        assertThat(calls).containsExactly("barge:7");
        barrier.complete(null);
        loop.submit(() -> null).join();
        assertThat(calls).containsExactly("barge:7", "turn:hello world");
    }

    @Test
    void b13ShortSpeechPlusLongSilenceWithReliableVadNeverTriggers500msInterruption() {
        List<Long> bargeIns = new CopyOnWriteArrayList<>();
        InterruptionOptions options = InterruptionOptions.builder()
                .enabled(true)
                .minDuration(Duration.ofMillis(500))
                .build();
        BargeInTracker tracker = new BargeInTracker(
                loop,
                clock,
                () -> new TurnController.ActiveInterruption(11, options, true),
                new TurnController.Callbacks() {
                    @Override
                    public void onUserStateChanged(UserState state) {
                    }

                    @Override
                    public void onTranscript(String text, boolean finalTranscript, String language) {
                    }

                    @Override
                    public void onTurnCompleted(String text) {
                    }

                    @Override
                    public CompletableFuture<Void> onBargeInAsync(long speechGeneration) {
                        bargeIns.add(speechGeneration);
                        return CompletableFuture.completedFuture(null);
                    }
                },
                true,
                null);
        try {
            loop.submit(() -> {
                tracker.start(Duration.ofMillis(100));
                tracker.evaluate();
                return null;
            }).join();

            // Simulate 1 second of wall-clock silence while VAD keeps speechDuration at 100ms
            for (int i = 0; i < 10; i++) {
                advance(Duration.ofMillis(100));
                loop.submit(() -> {
                    tracker.updateFromVad(Duration.ofMillis(100), Duration.ZERO);
                    tracker.evaluate();
                    return null;
                }).join();
            }
            assertThat(bargeIns).isEmpty();

            // Real sustained VAD speech reaching 500ms triggers barge-in immediately
            loop.submit(() -> {
                tracker.updateFromVad(Duration.ofMillis(500), Duration.ofMillis(400));
                tracker.evaluate();
                return null;
            }).join();
            assertThat(bargeIns).containsExactly(11L);
        } finally {
            loop.submit(() -> {
                tracker.close();
                return null;
            }).join();
        }
    }

    @Test
    void falseInterruptionResumesOnBackchannelAndAllowsSubsequentRealInterruption() {
        List<String> events = new CopyOnWriteArrayList<>();
        InterruptionOptions options = InterruptionOptions.builder()
                .enabled(true)
                .minDuration(Duration.ofMillis(200))
                .resumeFalseInterruption(true)
                .falseInterruptionTimeout(Duration.ofSeconds(2))
                .build();
        controller = loop.submit(() -> new TurnController(
                loop,
                TurnMode.VAD,
                TurnHandlingOptions.builder()
                        .turnMode(TurnMode.VAD)
                        .endpointing(EndpointingOptions.fixed(
                                Duration.ofMillis(200),
                                Duration.ofMillis(1000),
                                Duration.ofMillis(200)))
                        .build(),
                Duration.ofSeconds(10),
                true,
                new Vad.Capabilities(true, true, true),
                16_000,
                "zh",
                new TurnController.Callbacks() {
                    @Override
                    public void onUserStateChanged(UserState state) {
                    }

                    @Override
                    public void onTranscript(String text, boolean finalTranscript, String language) {
                    }

                    @Override
                    public void onTurnCompleted(String text) {
                        events.add("turn:" + text);
                    }

                    @Override
                    public CompletableFuture<Void> onPauseCandidate(long speechGeneration) {
                        events.add("pause:" + speechGeneration);
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public void onResumeFalseInterruption(long speechGeneration) {
                        events.add("resume:" + speechGeneration);
                    }

                    @Override
                    public CompletableFuture<Void> onConfirmInterruption(long speechGeneration) {
                        events.add("confirm:" + speechGeneration);
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public void onBackchannelDetected(String text, OptionalDouble probability) {
                        events.add("backchannel:" + text);
                    }
                },
                () -> new TurnController.ActiveInterruption(5, options, true),
                null,
                clock)).join();

        // 1. User utters brief "嗯" -> candidate pause -> resumes & discards backchannel
        loop.submit(() -> {
            controller.onAgentSpeechStart();
            controller.onVadEvent(vadEvent(VadEvent.Type.START_OF_SPEECH, 64, 64, 0));
            controller.onVadEvent(vadEvent(VadEvent.Type.INFERENCE_DONE, 224, 224, 0));
            return null;
        }).join();
        assertThat(events).containsExactly("pause:5");

        loop.submit(() -> {
            controller.onSttEvent(SpeechEvent.finalTranscript("嗯"), "zh");
            controller.onVadEvent(vadEvent(VadEvent.Type.END_OF_SPEECH, 224, 0, 250));
            return null;
        }).join();
        advance(Duration.ofMillis(500));
        assertThat(events).containsExactly("pause:5", "backchannel:嗯", "resume:5");

        // 2. User now genuinely interrupts on the SAME speechGeneration=5
        loop.submit(() -> {
            controller.onVadEvent(vadEvent(VadEvent.Type.START_OF_SPEECH, 64, 64, 0));
            controller.onVadEvent(vadEvent(VadEvent.Type.INFERENCE_DONE, 224, 224, 0));
            controller.onSttEvent(SpeechEvent.finalTranscript("等一下请问"), "zh");
            return null;
        }).join();
        assertThat(events).containsExactly(
                "pause:5", "backchannel:嗯", "resume:5", "pause:5", "confirm:5");

        loop.submit(() -> {
            controller.onVadEvent(vadEvent(VadEvent.Type.END_OF_SPEECH, 300, 0, 250));
            return null;
        }).join();
        advance(Duration.ofMillis(200));
        assertThat(events).containsExactly(
                "pause:5", "backchannel:嗯", "resume:5", "pause:5", "confirm:5", "turn:等一下请问");
    }

    @Test
    void falseInterruptionTimeoutResumesSilentlyWhenNoSubstantiveSpeechFollows() {
        List<String> events = new CopyOnWriteArrayList<>();
        InterruptionOptions options = InterruptionOptions.builder()
                .enabled(true)
                .minDuration(Duration.ofMillis(100))
                .resumeFalseInterruption(true)
                .falseInterruptionTimeout(Duration.ofMillis(600))
                .build();
        BargeInTracker tracker = new BargeInTracker(
                loop,
                clock,
                () -> new TurnController.ActiveInterruption(3, options, true),
                new TurnController.Callbacks() {
                    @Override
                    public void onUserStateChanged(UserState state) {
                    }

                    @Override
                    public void onTranscript(String text, boolean finalTranscript, String language) {
                    }

                    @Override
                    public void onTurnCompleted(String text) {
                        events.add("turn:" + text);
                    }

                    @Override
                    public CompletableFuture<Void> onPauseCandidate(long speechGeneration) {
                        events.add("pause:" + speechGeneration);
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public void onResumeFalseInterruption(long speechGeneration) {
                        events.add("resume:" + speechGeneration);
                    }
                },
                true,
                () -> events.add("discarded"));
        try {
            loop.submit(() -> {
                tracker.start(Duration.ofMillis(120));
                tracker.evaluate();
                tracker.finishUtterance(Duration.ofMillis(120));
                return null;
            }).join();
            assertThat(events).containsExactly("pause:3");

            advance(Duration.ofMillis(599));
            assertThat(events).containsExactly("pause:3");

            advance(Duration.ofMillis(1));
            assertThat(events).containsExactly("pause:3", "discarded", "resume:3");
        } finally {
            loop.submit(() -> {
                tracker.close();
                return null;
            }).join();
        }
    }

    private void advance(Duration duration) {
        clock.advance(duration);
        for (int i = 0; i < 4; i++) {
            loop.submit(() -> null).join();
            clock.runDueTasks();
        }
        loop.submit(() -> null).join();
    }

    private static VadEvent vadEvent(
            VadEvent.Type type, long speechMs, long rawSpeechMs, long silenceMs) {
        return new VadEvent(
                type,
                1600L,
                Duration.ofMillis(100),
                0.9,
                type != VadEvent.Type.END_OF_SPEECH,
                Duration.ofMillis(speechMs),
                Duration.ofMillis(silenceMs),
                Duration.ofMillis(rawSpeechMs),
                Duration.ZERO,
                Duration.ZERO);
    }

    private static TimerScheduler fakeTimers(FakeClock clock) {
        return new TimerScheduler() {
            @Override
            public Cancellable schedule(Duration delay, Runnable action) {
                FakeClock.ScheduledTask task = clock.schedule(delay, action);
                return task::cancel;
            }

            @Override
            public void close() {
            }
        };
    }
}
