/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.speech;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.PriorityQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Loop-confined priority scheduler with single-active engine execution.
 *
 * <p>Higher numeric priorities preempt interruptible active speech; equal priorities are FIFO.
 * Terminal handle notification and engine-task termination are separate: a new speech is authorized
 * only after the previous engine task exits, while stale handle outcomes remain idempotent.
 */
public final class SpeechScheduler implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(SpeechScheduler.class);
    private static final Comparator<PendingSpeech> ORDER = Comparator
            .comparingInt((PendingSpeech speech) -> speech.handle().priority())
            .reversed()
            .thenComparingLong(PendingSpeech::sequence);

    private final SessionLoop loop;
    private final TaskGroup tasks;
    private final TurnEngine engine;
    private final PriorityQueue<PendingSpeech> pending = new PriorityQueue<>(ORDER);

    private ActiveSpeech active;
    private long nextGeneration;
    private long speechGeneration;
    private long nextSequence;
    private boolean closed;
    private boolean outputBarrierFailed;

    /** Creates a scheduler whose mutable state is owned exclusively by the supplied loop. */
    public SpeechScheduler(SessionLoop loop, TaskGroup tasks, TurnEngine engine) {
        this.loop = Objects.requireNonNull(loop, "loop");
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    /**
     * Accepts one request and returns its handle after loop-side queueing.
     *
     * <p>Generation numbers are reserved at acceptance but published as current only when execution
     * starts, so queued speech does not incorrectly invalidate an uninterruptible active message.
     */
    public DefaultSpeechHandle schedule(SpeechRequest request) {
        Objects.requireNonNull(request, "request");
        ensureLoop();
        if (closed) {
            throw new IllegalStateException("Speech scheduler is closed");
        }
        if (outputBarrierFailed) {
            throw new IllegalStateException("Audio output barrier failed; speech is not authorized");
        }
        long generation = ++nextGeneration;
        DefaultSpeechHandle handle = new DefaultSpeechHandle(
                "speech-" + generation,
                request.priority(),
                request.allowInterruptions(),
                generation,
                () -> { });
        handle.terminationListener(() -> onTerminatedAsync(handle));
        handle.accept();
        pending.add(new PendingSpeech(handle, request, nextSequence++));
        pump();
        return handle;
    }

    /** Interrupts the active speech regardless of its automatic-preemption flag. */
    public void interruptCurrent() {
        interruptCurrentAsync();
    }

    /** Returns completion of provider cancellation, the output barrier, and the prefix commit. */
    public CompletableFuture<Void> interruptCurrentAsync() {
        ensureLoop();
        ActiveSpeech current = active;
        if (current == null || closed) {
            return CompletableFuture.completedFuture(null);
        }
        return requestInterrupt(current);
    }

    /** Interrupts active and queued handles while leaving the scheduler open for new work. */
    public void interruptAll() {
        ensureLoop();
        interruptAllInternal();
    }

    /** Interrupts all accepted speech and completes after the active output barrier/prefix commit. */
    public CompletableFuture<Void> interruptAllAsync() {
        ensureLoop();
        List<PendingSpeech> queued = drainPending();
        if (!queued.isEmpty()) {
            runOffLoop(() -> queued.forEach(speech -> speech.handle().interrupt()));
        }
        ActiveSpeech current = active;
        if (current != null) {
            return requestInterrupt(current);
        }
        return CompletableFuture.completedFuture(null);
    }

    /** Cancels every queued handle without disturbing the active engine task. */
    public void cancelPending() {
        ensureLoop();
        List<PendingSpeech> cancelled = drainPending();
        if (!cancelled.isEmpty()) {
            runOffLoop(() -> cancelled.forEach(speech -> speech.handle().interrupt()));
        }
    }

    /** Returns the currently published execution generation on the loop. */
    public long speechGeneration() {
        ensureLoop();
        return speechGeneration;
    }

    /** Returns the active handle for internal diagnostics and deterministic tests. */
    public Optional<DefaultSpeechHandle> activeSpeech() {
        ensureLoop();
        return active == null ? Optional.empty() : Optional.of(active.handle());
    }

    /** Returns the number of accepted handles waiting for an engine slot. */
    public int pendingCount() {
        ensureLoop();
        return pending.size();
    }

    /** Rejects new work and interrupts every accepted handle; safe to call repeatedly. */
    @Override
    public void close() {
        ensureLoop();
        if (closed) {
            return;
        }
        closed = true;
        interruptAllInternal();
    }

    /** Selects the highest-priority waiter or requests preemption of the active speech. */
    private void pump() {
        if (closed || outputBarrierFailed) {
            return;
        }
        if (active != null) {
            PendingSpeech next = pending.peek();
            if (next != null
                    && next.handle().priority() > active.handle().priority()
                    && active.handle().allowInterruptions()) {
                requestInterrupt(active);
            }
            return;
        }

        PendingSpeech next = pending.poll();
        while (next != null && next.handle().isDone()) {
            next = pending.poll();
        }
        if (next != null) {
            start(next);
        }
    }

    /** Authorizes one handle and binds its engine execution to a child task token. */
    private void start(PendingSpeech next) {
        DefaultSpeechHandle handle = next.handle();
        if (!handle.authorize() || !handle.markRunning()) {
            return;
        }
        ActiveSpeech execution = new ActiveSpeech(handle, next.request());
        active = execution;
        speechGeneration = handle.generation();
        try {
            TaskGroup.Task task = tasks.spawn("speech-" + handle.id(), token -> {
                try {
                    token.throwIfCancelled();
                    engine.executeSpeech(handle, next.request(), token);
                    if (!handle.isDone()) {
                        handle.complete();
                    }
                } catch (CancellationException cancelled) {
                    handle.interrupt();
                } catch (Throwable failure) {
                    handle.fail(failure);
                } finally {
                    onTaskFinishedAsync(execution);
                }
            });
            execution.task = task;
            if (!handle.attach(task.source())
                    && handle.isInterrupted()
                    && !task.isDone()
                    && !tasks.isClosed()) {
                runOffLoop(task.source()::cancel);
            }
        } catch (Throwable failure) {
            active = null;
            runOffLoop(() -> handle.fail(failure));
            pump();
        }
    }

    /** Requests handle cancellation and engine-specific cleanup on an owned off-loop task. */
    private CompletableFuture<Void> requestInterrupt(ActiveSpeech execution) {
        if (execution.interruptRequested) {
            CompletableFuture<Void> existing = execution.interruptionCompletion;
            return existing == null ? CompletableFuture.completedFuture(null) : existing;
        }
        if (execution.handle().isDone() && !execution.handle().isInterrupted()) {
            return CompletableFuture.completedFuture(null);
        }
        execution.interruptRequested = true;
        CompletableFuture<Void> completion = new CompletableFuture<>();
        execution.interruptionCompletion = completion;
        runOffLoop(() -> {
            try {
                execution.handle().interrupt();
                CancellationToken token = execution.task == null
                        ? CancellationToken.none()
                        : execution.task.token();
                engine.interruptActiveSpeech(execution.handle(), execution.request(), token);
                completion.complete(null);
            } catch (Throwable failure) {
                completion.completeExceptionally(failure);
            }
        });
        return completion;
    }

    /** Captures all accepted handles before clearing queues so close cannot strand a handle. */
    private void interruptAllInternal() {
        List<PendingSpeech> queued = drainPending();
        ActiveSpeech current = active;
        if (!queued.isEmpty()) {
            runOffLoop(() -> queued.forEach(speech -> speech.handle().interrupt()));
        }
        if (current != null) {
            requestInterrupt(current);
        }
    }

    /** Removes and returns a snapshot of all queued work; interruption order is not significant. */
    private List<PendingSpeech> drainPending() {
        List<PendingSpeech> result = new ArrayList<>(pending);
        pending.clear();
        return result;
    }

    /** Queues pending-handle cleanup without confusing it with active engine termination. */
    private void onTerminatedAsync(DefaultSpeechHandle handle) {
        try {
            loop.execute(() -> {
                pending.removeIf(speech -> speech.handle() == handle);
                ActiveSpeech current = active;
                if (current != null
                        && current.handle() == handle
                        && handle.isInterrupted()
                        && !current.interruptRequested
                        && !tasks.isClosed()) {
                    requestInterrupt(current);
                }
                if (active == null) {
                    pump();
                }
            });
        } catch (IllegalStateException closedLoop) {
            // Handle futures still complete; a closed loop needs no further scheduling.
        }
    }

    /**
     * Releases the single engine slot only after both the old execution callback and its
     * interruption barrier/commit have finished. A failed barrier permanently fences new speech.
     */
    private void onTaskFinishedAsync(ActiveSpeech execution) {
        try {
            loop.execute(() -> awaitInterruptionAndFinish(execution));
        } catch (IllegalStateException closedLoop) {
            // Session close has already interrupted the handle and drained the task group.
        }
    }

    private void awaitInterruptionAndFinish(ActiveSpeech execution) {
        if (execution.interruptionCompletion == null && execution.handle().isInterrupted()) {
            requestInterrupt(execution);
        }
        CompletableFuture<Void> interruption = execution.interruptionCompletion;
        if (interruption != null && !interruption.isDone()) {
            interruption.whenComplete((ignored, failure) -> {
                try {
                    loop.execute(() -> finishExecution(execution, failure));
                } catch (IllegalStateException closedLoop) {
                    // Session close owns the remaining cleanup.
                }
            });
            return;
        }
        Throwable failure = interruption == null
                ? null
                : interruption.handle((ignored, thrown) -> thrown).join();
        finishExecution(execution, failure);
    }

    private void finishExecution(ActiveSpeech execution, Throwable interruptionFailure) {
        if (active != execution) {
            return;
        }
        active = null;
        if (interruptionFailure != null && !closed) {
            outputBarrierFailed = true;
            List<PendingSpeech> cancelled = drainPending();
            if (!cancelled.isEmpty()) {
                runOffLoop(() -> cancelled.forEach(speech -> speech.handle().interrupt()));
            }
            return;
        }
        pump();
    }

    /** Runs cancellation hooks and external engine cleanup away from the state loop. */
    private void runOffLoop(Runnable action) {
        try {
            tasks.spawn("speech-cancellation", ignored -> action.run());
        } catch (IllegalStateException closedGroup) {
            // The group has closed; keep external hooks off-loop in this final cancellation race.
            LOGGER.warn("Speech cancellation task rejected during shutdown", closedGroup);
            Thread.ofVirtual().name("speech-cancellation-fallback").start(action);
        }
    }

    /** Guards every mutable scheduler field against accidental off-loop access. */
    private void ensureLoop() {
        if (!loop.isOnLoop()) {
            throw new IllegalStateException("Speech scheduler must run on the session loop");
        }
    }

    /** One queued request with FIFO tie-breaking metadata. */
    private record PendingSpeech(
            DefaultSpeechHandle handle, SpeechRequest request, long sequence) {
    }

    /** Active execution state confined to the session loop except for its final task reference. */
    private static final class ActiveSpeech {
        private final DefaultSpeechHandle handle;
        private final SpeechRequest request;
        private volatile TaskGroup.Task task;
        private volatile CompletableFuture<Void> interruptionCompletion;
        private boolean interruptRequested;

        private ActiveSpeech(DefaultSpeechHandle handle, SpeechRequest request) {
            this.handle = handle;
            this.request = request;
        }

        private DefaultSpeechHandle handle() {
            return handle;
        }

        private SpeechRequest request() {
            return request;
        }
    }
}
