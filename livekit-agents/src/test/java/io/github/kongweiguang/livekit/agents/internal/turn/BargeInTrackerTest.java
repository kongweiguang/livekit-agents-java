/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Locks STT barge-in evaluation ahead of zero-delay endpointing and history dispatch. */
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
                EndpointingOptions.fixed(
                        Duration.ZERO, Duration.ofMillis(500), Duration.ofMillis(100)),
                Duration.ofSeconds(10),
                true,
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
