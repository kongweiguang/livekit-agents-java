/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.concurrent;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Owns the virtual threads and child cancellation sources for one session or activity scope.
 *
 * <p>Task removal and lifecycle waits use a {@link ReentrantLock}; cancellation callbacks and user
 * code always run outside that lock. Closing cancels and interrupts current tasks, then waits no
 * longer than the supplied deadline for cooperative tasks to exit.
 */
public final class TaskGroup implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(TaskGroup.class);

    private final String name;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition terminated = lock.newCondition();
    private final Map<Task, Boolean> tasks = new LinkedHashMap<>();
    private final Set<Thread> cancellationWorkers = new HashSet<>();
    private final CancellationToken.Registration parentRegistration;

    private long nextTaskId;
    private boolean closed;

    /** Creates an independent task scope. */
    public TaskGroup(String name) {
        this(name, CancellationToken.none());
    }

    /** Creates a scope whose current and future tasks are cancelled when the parent is cancelled. */
    public TaskGroup(String name, CancellationToken parent) {
        this.name = Objects.requireNonNull(name, "name");
        Objects.requireNonNull(parent, "parent");
        this.parentRegistration = parent.onCancel(this::close);
    }

    /**
     * Starts one named virtual thread with a fresh child cancellation source.

     * <p>The task is registered before its thread starts, closing the race with concurrent scope
     * shutdown. The returned handle exposes completion and cooperative cancellation.
     */
    public Task spawn(String taskName, Consumer<CancellationToken> action) {
        Objects.requireNonNull(taskName, "taskName");
        Objects.requireNonNull(action, "action");
        lock.lock();
        try {
            if (closed) {
                throw new IllegalStateException("Task group is closed");
            }
            CancellationToken.Source source = CancellationToken.source();
            Task task = new Task(source);
            tasks.put(task, Boolean.TRUE);
            Thread thread = Thread.ofVirtual()
                    .name(name + "-" + taskName + "-" + nextTaskId++)
                    .unstarted(() -> run(task, action));
            task.thread = thread;
            try {
                thread.start();
            } catch (Throwable failure) {
                tasks.remove(task);
                terminated.signalAll();
                throw failure;
            }
            return task;
        } finally {
            lock.unlock();
        }
    }

    /** Cancels and interrupts a snapshot of current tasks without preventing later submissions. */
    public void cancelAll() {
        for (Task task : snapshot()) {
            cancel(task);
        }
    }

    /**
     * Closes the scope and waits for cooperative tasks until the deadline.

     * <p>This method must be called outside the group's own tasks; otherwise a task would wait for
     * itself. A false result means one or more external or uncooperative tasks outlived the bound.
     */
    public boolean closeAndAwait(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        long deadline = saturatingAdd(System.nanoTime(), toNanosSaturated(timeout));
        List<Task> current = markClosed();
        parentRegistration.close();
        for (Task task : current) {
            Thread thread = task.thread;
            if (thread != null) {
                thread.interrupt();
            }
        }
        for (Task task : current) {
            startCancellationWorker(task);
        }

        lock.lock();
        try {
            while (!tasks.isEmpty() || !cancellationWorkers.isEmpty()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    break;
                }
                try {
                    terminated.awaitNanos(remaining);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
            boolean drained = tasks.isEmpty() && cancellationWorkers.isEmpty();
            if (!drained) {
                LOGGER.warn(
                        "{} task(s) and {} cancellation worker(s) in {} outlived close timeout {}",
                        tasks.size(),
                        cancellationWorkers.size(),
                        name,
                        timeout);
            }
            return drained;
        } finally {
            lock.unlock();
        }
    }

    /** Prevents new tasks and cancels the current generation; safe to call repeatedly. */
    @Override
    public void close() {
        markClosed();
        parentRegistration.close();
        cancelAll();
    }

    /** Returns whether new task submission has been permanently closed. */
    public boolean isClosed() {
        lock.lock();
        try {
            return closed;
        } finally {
            lock.unlock();
        }
    }

    /** Returns the number of registered tasks that have not reached their finally block. */
    public int liveTaskCount() {
        lock.lock();
        try {
            return tasks.size();
        } finally {
            lock.unlock();
        }
    }

    /** Allows close coordination to avoid waiting on the calling task itself. */
    public boolean isOnTaskThread() {
        Thread current = Thread.currentThread();
        lock.lock();
        try {
            return cancellationWorkers.contains(current)
                    || tasks.keySet().stream().anyMatch(task -> task.thread == current);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Runs user code outside the lifecycle lock and resolves completion before removal.

     * <p>This ordering prevents closeAndAwait from returning while a removed task's future is still
     * incomplete; dependent callbacks still execute without the lifecycle lock held.
     */
    private void run(Task task, Consumer<CancellationToken> action) {
        Throwable failure = null;
        try {
            action.accept(task.source);
        } catch (Throwable thrown) {
            failure = thrown;
        } finally {
            if (failure == null) {
                task.completion.complete(null);
            } else {
                task.completion.completeExceptionally(failure);
            }
            lock.lock();
            try {
                tasks.remove(task);
                terminated.signalAll();
            } finally {
                lock.unlock();
            }
        }
    }

    /** Marks submission closed and snapshots activities without running external hooks. */
    private List<Task> markClosed() {
        lock.lock();
        try {
            closed = true;
            return new ArrayList<>(tasks.keySet());
        } finally {
            lock.unlock();
        }
    }

    /** Starts a tracked worker so a blocking hook cannot consume the caller's close deadline. */
    private void startCancellationWorker(Task task) {
        lock.lock();
        try {
            Thread worker = Thread.ofVirtual()
                    .name(name + "-cancellation-" + nextTaskId++)
                    .unstarted(() -> runCancellation(task));
            cancellationWorkers.add(worker);
            try {
                worker.start();
            } catch (Throwable failure) {
                cancellationWorkers.remove(worker);
                terminated.signalAll();
                LOGGER.warn("Unable to start cancellation worker in {}", name, failure);
            }
        } finally {
            lock.unlock();
        }
    }

    /** Runs one source's hooks outside the lock and reports worker completion to close waiters. */
    private void runCancellation(Task task) {
        try {
            task.source.cancel();
        } catch (Throwable failure) {
            LOGGER.warn("Task cancellation hook failed in {}", name, failure);
        } finally {
            lock.lock();
            try {
                cancellationWorkers.remove(Thread.currentThread());
                terminated.signalAll();
            } finally {
                lock.unlock();
            }
        }
    }

    /** Takes a stable snapshot so cancellation hooks can submit or inspect tasks safely. */
    private List<Task> snapshot() {
        lock.lock();
        try {
            return new ArrayList<>(tasks.keySet());
        } finally {
            lock.unlock();
        }
    }

    /** Cancellation hooks run before interruption and never under the group lifecycle lock. */
    private static void cancel(Task task) {
        try {
            task.source.cancel();
        } catch (Throwable failure) {
            LOGGER.warn("Task cancellation hook failed; interrupting task anyway", failure);
        }
        Thread thread = task.thread;
        if (thread != null) {
            thread.interrupt();
        }
    }

    /** Saturates huge durations instead of failing before cancellation has started. */
    private static long toNanosSaturated(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException tooLarge) {
            return Long.MAX_VALUE;
        }
    }

    /** Avoids deadline wraparound for very large caller-supplied durations. */
    private static long saturatingAdd(long left, long right) {
        long result = left + right;
        if (((left ^ result) & (right ^ result)) < 0) {
            return Long.MAX_VALUE;
        }
        return result;
    }

    /** One owned virtual thread and its child cancellation/completion state. */
    public static final class Task {
        private final CancellationToken.Source source;
        private final CompletableFuture<Void> completion = new CompletableFuture<>();
        private volatile Thread thread;

        private Task(CancellationToken.Source source) {
            this.source = source;
        }

        /** Returns the child token passed to this task. */
        public CancellationToken token() {
            return source;
        }

        /** Returns the mutable source for owner-directed cancellation. */
        public CancellationToken.Source source() {
            return source;
        }

        /** Completes after the task exits and before its live-set removal becomes visible. */
        public CompletableFuture<Void> completion() {
            return completion;
        }

        /** Returns whether this task has exited. */
        public boolean isDone() {
            return completion.isDone();
        }

        /** Cancels this task's hooks and interrupts its thread; safe to call repeatedly. */
        public void cancel() {
            TaskGroup.cancel(this);
        }
    }
}
