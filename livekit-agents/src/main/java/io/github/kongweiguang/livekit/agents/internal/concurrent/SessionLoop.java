/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.concurrent;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Single-threaded owner for one session's authoritative state.
 *
 * <p>Callbacks always execute serially on the loop thread. {@link #execute(Runnable)} defers even
 * when called on the loop, preventing re-entrant state mutation; {@link #submit(Callable)} runs
 * inline only when already on the loop so synchronous queries cannot self-deadlock. Callers must
 * never submit blocking I/O or external hooks.
 */
public final class SessionLoop implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(SessionLoop.class);

    private final ExecutorService executor;
    private final TimerScheduler timers;
    private final AtomicReference<Thread> owner = new AtomicReference<>();
    private final AtomicBoolean closed = new AtomicBoolean();

    /** Creates a loop with the production daemon timer scheduler. */
    public SessionLoop(String name) {
        this(name, TimerScheduler.daemon(name + "-timer"));
    }

    /** Creates a loop with an injectable timer source for deterministic tests. */
    public SessionLoop(String name, TimerScheduler timers) {
        Objects.requireNonNull(name, "name");
        this.timers = Objects.requireNonNull(timers, "timers");
        this.executor = Executors.newSingleThreadExecutor(runnable -> Thread.ofVirtual()
                .name(name)
                .unstarted(() -> {
                    owner.set(Thread.currentThread());
                    runnable.run();
                }));
    }

    /** Enqueues non-blocking state work, always preserving serialization and avoiding re-entry. */
    public void execute(Runnable action) {
        Objects.requireNonNull(action, "action");
        ensureOpen();
        enqueue(() -> {
            try {
                action.run();
            } catch (Throwable failure) {
                LOGGER.error("Session loop callback failed; loop remains available", failure);
            }
        });
    }

    /**
     * Executes a non-blocking state query or mutation and returns its result.
     *
     * <p>Off-loop callers may wait on the returned future. On-loop callers execute inline to avoid
     * waiting for themselves; the callable still must not block or invoke external code.
     */
    public <T> CompletableFuture<T> submit(Callable<T> action) {
        Objects.requireNonNull(action, "action");
        ensureOpen();
        CompletableFuture<T> result = new CompletableFuture<>();
        if (isOnLoop()) {
            complete(result, action);
            return result;
        }
        enqueue(() -> complete(result, action));
        return result;
    }

    /** Returns whether the current thread owns this loop. */
    public boolean isOnLoop() {
        return owner.get() == Thread.currentThread();
    }

    /**
     * Schedules a state callback on this loop and returns its cancellable timer registration.
     *
     * <p>The timer thread only enqueues work; it never mutates session state itself.
     */
    public TimerScheduler.Cancellable schedule(Duration delay, Runnable action) {
        Objects.requireNonNull(delay, "delay");
        Objects.requireNonNull(action, "action");
        ensureOpen();
        try {
            return timers.schedule(delay, () -> {
                if (!closed.get()) {
                    try {
                        execute(action);
                    } catch (IllegalStateException ignored) {
                        // Close won the race; cancellation of the timer is best-effort at this point.
                    }
                }
            });
        } catch (RejectedExecutionException rejected) {
            throw new IllegalStateException("Session loop is closed", rejected);
        }
    }

    /** Stops timer production and gracefully drains work accepted before closure. */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            timers.close();
            executor.shutdown();
        }
    }

    /** Waits for accepted loop work to drain, returning false if the deadline expires. */
    public boolean awaitTermination(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        try {
            return executor.awaitTermination(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** Completes a submitted call without allowing user failures to escape the loop thread. */
    private static <T> void complete(CompletableFuture<T> result, Callable<T> action) {
        try {
            result.complete(action.call());
        } catch (Throwable failure) {
            result.completeExceptionally(failure);
        }
    }

    /** Converts executor rejection into the facade's consistent closed-state failure. */
    private void enqueue(Runnable action) {
        try {
            executor.execute(action);
        } catch (RejectedExecutionException rejected) {
            throw new IllegalStateException("Session loop is closed", rejected);
        }
    }

    /** Rejects new work as soon as close begins, while accepted work remains drainable. */
    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("Session loop is closed");
        }
    }
}
