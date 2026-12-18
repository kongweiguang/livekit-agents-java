/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.concurrent;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * Timer port kept separate from the serial loop so tests can fire time deterministically.
 *
 * <p>The scheduler only receives callbacks; {@link SessionLoop} decides which thread executes the
 * actual state transition. Implementations must not run callbacks while holding internal locks.
 */
public interface TimerScheduler extends AutoCloseable {

    /** Schedules one callback and returns a handle whose cancellation is idempotent. */
    Cancellable schedule(Duration delay, Runnable action);

    /** Stops future callbacks; already running callbacks are allowed to finish. */
    @Override
    void close();

    /** Creates the production single-thread daemon scheduler. */
    static TimerScheduler daemon(String name) {
        return new DaemonTimerScheduler(name);
    }

    /** Cancellable timer registration. */
    @FunctionalInterface
    interface Cancellable {
        void cancel();
    }
}

/** Small daemon-backed production scheduler; no session state is mutated on this thread. */
final class DaemonTimerScheduler implements TimerScheduler {
    private final ScheduledExecutorService executor;

    DaemonTimerScheduler(String name) {
        Objects.requireNonNull(name, "name");
        this.executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, name);
            thread.setDaemon(true);
            return thread;
        });
    }

    /** Converts the duration once and leaves execution-order decisions to the caller. */
    @Override
    public Cancellable schedule(Duration delay, Runnable action) {
        Objects.requireNonNull(delay, "delay");
        Objects.requireNonNull(action, "action");
        if (delay.isNegative()) {
            throw new IllegalArgumentException("delay must not be negative");
        }
        ScheduledFuture<?> future = executor.schedule(
                action, delay.toNanos(), TimeUnit.NANOSECONDS);
        return () -> future.cancel(false);
    }

    /** Prevents new timer submissions and discards timers that have not started. */
    @Override
    public void close() {
        executor.shutdownNow();
    }
}
