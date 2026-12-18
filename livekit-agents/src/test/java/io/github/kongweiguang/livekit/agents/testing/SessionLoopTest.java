/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class SessionLoopTest {

    @Test
    void executeSerializesStateAndSubmitProvidesABarrier() {
        SessionLoop loop = new SessionLoop("serial-loop", unusedTimers());
        AtomicInteger value = new AtomicInteger();
        List<String> threads = new ArrayList<>();
        List<CompletableFuture<Void>> submissions = new ArrayList<>();
        for (int i = 0; i < 100; i++) {
            loop.execute(() -> {
                threads.add(Thread.currentThread().getName());
                value.incrementAndGet();
            });
        }
        submissions.add(loop.submit(() -> null));

        submissions.get(0).join();

        assertThat(value).hasValue(100);
        assertThat(threads).hasSize(100).allMatch("serial-loop"::equals);
        assertThat(loop.submit(loop::isOnLoop).join()).isTrue();
        loop.close();
        assertThat(loop.awaitTermination(Duration.ofSeconds(1))).isTrue();
    }

    @Test
    void executeDefersWhenAlreadyOnLoopToPreventReentrantMutation() {
        SessionLoop loop = new SessionLoop("defer-loop", unusedTimers());
        AtomicInteger value = new AtomicInteger();

        int observed = loop.submit(() -> {
            loop.execute(value::incrementAndGet);
            return value.get();
        }).join();

        assertThat(observed).isZero();
        loop.submit(() -> null).join();
        assertThat(value).hasValue(1);
        loop.close();
    }

    @Test
    void fakeClockFiresAndCancelsTimersWithoutSleeping() {
        FakeClock clock = new FakeClock();
        SessionLoop loop = new SessionLoop("timer-loop", fakeTimers(clock));
        AtomicInteger fired = new AtomicInteger();
        loop.schedule(Duration.ofSeconds(1), fired::incrementAndGet);
        loop.schedule(Duration.ofSeconds(2), fired::incrementAndGet);
        TimerScheduler.Cancellable cancelled = loop.schedule(
                Duration.ofSeconds(3), fired::incrementAndGet);

        clock.advance(Duration.ofSeconds(1));
        loop.submit(() -> null).join();
        assertThat(fired).hasValue(1);

        cancelled.cancel();
        clock.advance(Duration.ofSeconds(2));
        loop.submit(() -> null).join();
        assertThat(fired).hasValue(2);
        loop.close();
    }

    @Test
    void scheduleAfterCloseOrTimerRejectionBecomesIllegalState() {
        SessionLoop loop = new SessionLoop("reject-loop", new TimerScheduler() {
            @Override
            public Cancellable schedule(Duration delay, Runnable action) {
                throw new java.util.concurrent.RejectedExecutionException("timer closed");
            }

            @Override
            public void close() {
            }
        });
        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> loop.schedule(Duration.ofMillis(1), () -> { }))
                .isInstanceOf(IllegalStateException.class)
                .hasCauseInstanceOf(java.util.concurrent.RejectedExecutionException.class);
        loop.close();
        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> loop.schedule(Duration.ofMillis(1), () -> { }))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void submittedFailureIsCapturedWithoutKillingTheLoop() {
        SessionLoop loop = new SessionLoop("failure-loop", unusedTimers());
        AtomicReference<Throwable> failure = new AtomicReference<>();

        CompletableFuture<Void> failed = loop.submit(() -> {
            throw new IllegalArgumentException("expected");
        });
        failed.whenComplete((ignored, thrown) -> failure.set(thrown));
        loop.submit(() -> null).join();

        assertThat(failed).isCompletedExceptionally();
        assertThat(failure.get()).hasMessageContaining("expected");
        assertThat(loop.submit(() -> "alive").join()).isEqualTo("alive");
        loop.close();
    }

    private static TimerScheduler unusedTimers() {
        return new TimerScheduler() {
            @Override
            public Cancellable schedule(Duration delay, Runnable action) {
                throw new AssertionError("No timer expected");
            }

            @Override
            public void close() {
            }
        };
    }

    /** Adapts the existing deterministic clock without putting test types in production code. */
    static TimerScheduler fakeTimers(FakeClock clock) {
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
