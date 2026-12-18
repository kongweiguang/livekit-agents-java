/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Comparator;
import java.util.Objects;
import java.util.PriorityQueue;

/**
 * Deterministic wall/monotonic clock with manually triggered scheduled tasks.
 *
 * <p>Advancing time never sleeps. Due tasks run in due-time/sequence order outside the state lock,
 * so callbacks may schedule more work or inspect the clock without deadlocking other threads.
 */
public final class FakeClock extends Clock {
    private final State state;
    private final ZoneId zone;

    public FakeClock() {
        this(Instant.EPOCH, ZoneOffset.UTC);
    }

    public FakeClock(Instant initialInstant) {
        this(initialInstant, ZoneOffset.UTC);
    }

    public FakeClock(Instant initialInstant, ZoneId zone) {
        this(new State(Objects.requireNonNull(initialInstant, "initialInstant")),
                Objects.requireNonNull(zone, "zone"));
    }

    private FakeClock(State state, ZoneId zone) {
        this.state = state;
        this.zone = zone;
    }

    @Override
    public ZoneId getZone() {
        return zone;
    }

    /** Returns a view with another zone while sharing time and scheduled tasks. */
    @Override
    public FakeClock withZone(ZoneId zone) {
        return new FakeClock(state, Objects.requireNonNull(zone, "zone"));
    }

    @Override
    public Instant instant() {
        synchronized (state.lock) {
            return state.wallInstant;
        }
    }

    /** Monotonic nanoseconds, independent of wall-clock adjustments. */
    public long nanoTime() {
        synchronized (state.lock) {
            return state.monotonicNanos;
        }
    }

    /** Schedules a task at the current monotonic time plus {@code delay}. */
    public ScheduledTask schedule(Duration delay, Runnable action) {
        Objects.requireNonNull(delay, "delay");
        Objects.requireNonNull(action, "action");
        if (delay.isNegative()) {
            throw new IllegalArgumentException("delay must not be negative");
        }
        long delayNanos = delay.toNanos();
        synchronized (state.lock) {
            long due = Math.addExact(state.monotonicNanos, delayNanos);
            ScheduledTask task = new ScheduledTask(state, due, state.nextSequence++, action);
            state.tasks.add(task);
            return task;
        }
    }

    /**
     * Advances both clocks and runs every task due at the new time, including zero-delay work
     * scheduled by callbacks. Task failures are collected and rethrown after all due tasks run.
     */
    public void advance(Duration amount) {
        Objects.requireNonNull(amount, "amount");
        if (amount.isNegative()) {
            throw new IllegalArgumentException("amount must not be negative");
        }
        synchronized (state.advanceLock) {
            synchronized (state.lock) {
                long newMonotonic = Math.addExact(state.monotonicNanos, amount.toNanos());
                Instant newWall = state.wallInstant.plus(amount);
                state.monotonicNanos = newMonotonic;
                state.wallInstant = newWall;
            }

            Throwable firstFailure = null;
            while (true) {
                ScheduledTask task;
                synchronized (state.lock) {
                    task = state.tasks.peek();
                    if (task == null || task.dueNanos > state.monotonicNanos) {
                        break;
                    }
                    state.tasks.poll();
                    if (task.cancelled) {
                        continue;
                    }
                    task.done = true;
                }
                try {
                    task.action.run();
                } catch (Throwable failure) {
                    if (failure instanceof Error error && !(failure instanceof AssertionError)) {
                        throw error;
                    }
                    if (firstFailure == null) {
                        firstFailure = failure;
                    } else {
                        firstFailure.addSuppressed(failure);
                    }
                }
            }
            if (firstFailure instanceof RuntimeException exception) {
                throw exception;
            }
            if (firstFailure instanceof Error error) {
                throw error;
            }
        }
    }

    public void runDueTasks() {
        advance(Duration.ZERO);
    }

    public int pendingTaskCount() {
        synchronized (state.lock) {
            return state.tasks.size();
        }
    }

    /** A cancellable scheduled callback; completion and cancellation are observable. */
    public static final class ScheduledTask {
        private final State state;
        private final long dueNanos;
        private final long sequence;
        private final Runnable action;
        private boolean cancelled;
        private boolean done;

        private ScheduledTask(State state, long dueNanos, long sequence, Runnable action) {
            this.state = state;
            this.dueNanos = dueNanos;
            this.sequence = sequence;
            this.action = action;
        }

        public boolean cancel() {
            synchronized (state.lock) {
                if (done || cancelled) {
                    return false;
                }
                cancelled = true;
                state.tasks.remove(this);
                return true;
            }
        }

        public boolean isCancelled() {
            synchronized (state.lock) {
                return cancelled;
            }
        }

        public boolean isDone() {
            synchronized (state.lock) {
                return done;
            }
        }

        public Duration remainingDelay() {
            synchronized (state.lock) {
                return Duration.ofNanos(Math.max(0, dueNanos - state.monotonicNanos));
            }
        }
    }

    private static final class State {
        private final Object lock = new Object();
        private final Object advanceLock = new Object();
        private final PriorityQueue<ScheduledTask> tasks = new PriorityQueue<>(
                Comparator.comparingLong((ScheduledTask task) -> task.dueNanos)
                        .thenComparingLong(task -> task.sequence));
        private Instant wallInstant;
        private long monotonicNanos;
        private long nextSequence;

        private State(Instant wallInstant) {
            this.wallInstant = wallInstant;
        }
    }
}
