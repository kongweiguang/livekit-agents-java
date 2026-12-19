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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Focused regressions for barge-in attribution timing and turn-state boundary handling. */
@Timeout(10)
class TurnControllerAndBargeInRegressionTest {
    private FakeClock clock;
    private SessionLoop loop;
    private TurnController controller;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
        loop = new SessionLoop(
                "turn-regression-test", SessionLoopTestSupport.fakeTimers(clock));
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
    void minWordsBargeInWaitsForLaggingFinalAfterVadEnd() {
        Recorder recorder = new Recorder();
        InterruptionOptions options = InterruptionOptions.builder()
                .enabled(true)
                .minDuration(Duration.ofMillis(100))
                .minWords(2)
                .build();
        controller = controllerWithInterruption(
                TurnMode.VAD,
                EndpointingOptions.fixed(
                        Duration.ofMillis(100), Duration.ofMillis(500), Duration.ofMillis(500)),
                Duration.ofSeconds(10),
                recorder,
                () -> new TurnController.ActiveInterruption(7, options, true));
        onLoop(() -> controller.onVadEvent(new VadEvent(
                VadEvent.Type.START_OF_SPEECH, Duration.ZERO, 0.9, Duration.ofMillis(50))));
        advance(Duration.ofMillis(100));
        onLoop(() -> controller.onVadEvent(new VadEvent(
                VadEvent.Type.END_OF_SPEECH, Duration.ofMillis(100), 0.1, Duration.ofMillis(100))));
        assertThat(recorder.bargeIns).isEmpty();

        advance(Duration.ofMillis(150));
        assertThat(state()).isEqualTo(UserState.LISTENING);
        assertThat(recorder.bargeIns).isEmpty();

        onLoop(() -> controller.onSttEvent(SpeechEvent.finalTranscript("hello world"), "en"));
        assertThat(recorder.bargeIns).containsExactly(7L);
        assertThat(recorder.commits).containsExactly("hello world");
    }

    @Test
    void earlyTimerWakeupInSttModeReschedulesBargeInInsteadOfDroppingIt() {
        clock = new FakeClock();
        ManualTimerScheduler timers = new ManualTimerScheduler();
        loop.close();
        loop.awaitTermination(Duration.ofSeconds(1));
        loop = new SessionLoop("early-timer-test", timers);
        List<Long> bargeIns = new CopyOnWriteArrayList<>();
        InterruptionOptions options = InterruptionOptions.builder()
                .enabled(true)
                .minDuration(Duration.ofMillis(100))
                .minWords(0)
                .build();
        BargeInTracker tracker = new BargeInTracker(
                loop,
                clock,
                () -> new TurnController.ActiveInterruption(9, options, true),
                new TurnController.Callbacks() {
                    @Override
                    public void onUserStateChanged(UserState state) {
                    }

                    @Override
                    public void onTranscript(
                            String text, boolean finalTranscript, String language) {
                    }

                    @Override
                    public void onTurnCompleted(String text) {
                    }

                    @Override
                    public CompletableFuture<Void> onBargeInAsync(long speechGeneration) {
                        bargeIns.add(speechGeneration);
                        return CompletableFuture.completedFuture(null);
                    }
                });
        try {
            onLoop(() -> tracker.start(Duration.ZERO));
            assertThat(timers.pendingCount()).isEqualTo(1);

            timers.fireNext();
            loop.submit(() -> null).join();
            assertThat(bargeIns).isEmpty();
            assertThat(timers.pendingCount())
                    .as("early wakeup must reschedule for remaining duration")
                    .isEqualTo(1);

            clock.advance(Duration.ofMillis(100));
            timers.fireNext();
            loop.submit(() -> null).join();
            assertThat(bargeIns).containsExactly(9L);
        } finally {
            onLoop(tracker::close);
        }
    }

    @Test
    void lateInterimDuringEndpointPendingDoesNotFlipStateOrCancelAwayTimer() {
        Recorder recorder = new Recorder();
        controller = controllerWithInterruption(
                TurnMode.VAD,
                EndpointingOptions.fixed(
                        Duration.ofMillis(1000), Duration.ofMillis(2000), Duration.ofMillis(1000)),
                Duration.ofMillis(500),
                recorder,
                () -> null);
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(VadEvent.Type.START_OF_SPEECH));
            controller.onVadEvent(new VadEvent(VadEvent.Type.END_OF_SPEECH));
        });
        assertThat(state()).isEqualTo(UserState.LISTENING);

        advance(Duration.ofMillis(100));
        onLoop(() -> controller.onSttEvent(SpeechEvent.interim("late draft"), "auto"));
        assertThat(state()).isEqualTo(UserState.LISTENING);

        advance(Duration.ofMillis(400));
        assertThat(recorder.states).containsExactly(
                UserState.SPEAKING, UserState.LISTENING, UserState.AWAY);
    }

    @Test
    void eotEarlySttEndDoesNotCutOffActiveVadSpeech() {
        Recorder recorder = new Recorder();
        controller = controllerWithInterruption(
                TurnMode.EOT,
                EndpointingOptions.fixed(
                        Duration.ofMillis(100), Duration.ofMillis(500), Duration.ofMillis(200)),
                Duration.ofSeconds(10),
                recorder,
                () -> null);
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(VadEvent.Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.endOfSpeech(), "en");
            controller.onSttEvent(SpeechEvent.finalTranscript("hello"), "en");
        });
        assertThat(state()).isEqualTo(UserState.SPEAKING);
        advance(Duration.ofMillis(150));
        assertThat(recorder.commits).isEmpty();

        onLoop(() -> controller.onVadEvent(new VadEvent(VadEvent.Type.END_OF_SPEECH)));
        advance(Duration.ofMillis(100));
        assertThat(recorder.commits).containsExactly("hello");
    }

    @Test
    void finalOnlySttProviderCommitsBackToBackUtterances() {
        Recorder recorder = new Recorder();
        controller = controllerWithInterruption(
                TurnMode.STT,
                EndpointingOptions.fixed(
                        Duration.ofMillis(50), Duration.ofMillis(500), Duration.ofMillis(100)),
                Duration.ofSeconds(10),
                recorder,
                () -> null);
        onLoop(() -> controller.onSttEvent(SpeechEvent.finalTranscript("first"), "en"));
        advance(Duration.ofMillis(50));
        assertThat(recorder.commits).containsExactly("first");

        onLoop(() -> controller.onSttEvent(SpeechEvent.finalTranscript("second"), "en"));
        advance(Duration.ofMillis(50));
        assertThat(recorder.commits).containsExactly("first", "second");
    }

    @Test
    void strayVadEndWithoutOpenTurnEmitsNoStateTransition() {
        Recorder recorder = new Recorder();
        controller = controllerWithInterruption(
                TurnMode.VAD,
                EndpointingOptions.fixed(
                        Duration.ofMillis(100), Duration.ofMillis(500), Duration.ofMillis(200)),
                Duration.ofSeconds(10),
                recorder,
                () -> null);
        onLoop(() -> controller.onVadEvent(new VadEvent(VadEvent.Type.END_OF_SPEECH)));
        assertThat(recorder.states).isEmpty();
        assertThat(state()).isEqualTo(UserState.AWAY);
    }

    private UserState state() {
        return loop.submit(() -> controller.userState()).join();
    }

    private TurnController controllerWithInterruption(
            TurnMode mode,
            EndpointingOptions endpointing,
            Duration awayTimeout,
            TurnController.Callbacks callbacks,
            TurnController.InterruptionSource interruptionSource) {
        TurnHandlingOptions handling = TurnHandlingOptions.builder()
                .turnMode(mode == TurnMode.EOT ? TurnMode.AUTO : mode)
                .endpointing(endpointing)
                .build();
        return loop.submit(() -> new TurnController(
                loop,
                mode,
                handling,
                awayTimeout,
                true,
                new Vad.Capabilities(true, false, false),
                16_000,
                "en",
                callbacks,
                interruptionSource,
                null,
                clock)).join();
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

    private static final class Recorder implements TurnController.Callbacks {
        private final List<UserState> states = new CopyOnWriteArrayList<>();
        private final List<String> commits = new CopyOnWriteArrayList<>();
        private final List<Long> bargeIns = new CopyOnWriteArrayList<>();

        @Override
        public void onUserStateChanged(UserState state) {
            states.add(state);
        }

        @Override
        public void onTranscript(String text, boolean finalTranscript, String language) {
        }

        @Override
        public void onTurnCompleted(String text) {
            commits.add(text);
        }

        @Override
        public CompletableFuture<Void> onBargeInAsync(long speechGeneration) {
            bargeIns.add(speechGeneration);
            return CompletableFuture.completedFuture(null);
        }
    }

    /** Timer scheduler that fires entries only when the test asks, independent of clock time. */
    private static final class ManualTimerScheduler implements TimerScheduler {
        private final ReentrantLock lock = new ReentrantLock();
        private final List<Entry> entries = new java.util.ArrayList<>();

        @Override
        public Cancellable schedule(Duration delay, Runnable action) {
            Entry entry = new Entry(action);
            lock.lock();
            try {
                entries.add(entry);
            } finally {
                lock.unlock();
            }
            return () -> {
                lock.lock();
                try {
                    entries.remove(entry);
                } finally {
                    lock.unlock();
                }
            };
        }

        int pendingCount() {
            lock.lock();
            try {
                return entries.size();
            } finally {
                lock.unlock();
            }
        }

        void fireNext() {
            Entry next;
            lock.lock();
            try {
                if (entries.isEmpty()) {
                    throw new AssertionError("No timer entry to fire");
                }
                next = entries.remove(0);
            } finally {
                lock.unlock();
            }
            next.action.run();
        }

        @Override
        public void close() {
            lock.lock();
            try {
                entries.clear();
            } finally {
                lock.unlock();
            }
        }

        private static final class Entry {
            private final Runnable action;

            private Entry(Runnable action) {
                this.action = action;
            }
        }
    }

    /** Shared fake timer adapter mirroring existing deterministic test loops. */
    private static final class SessionLoopTestSupport {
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
}
