/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.speech;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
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
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Loop-confined priority scheduler acting as the sole lifecycle coordinator for active speech.
 *
 * <p>Higher numeric priorities preempt interruptible active speech; equal priorities are FIFO.
 * Every active speech—whether completed normally, interrupted externally, preempted by higher
 * priority, interrupted directly via {@link DefaultSpeechHandle#interrupt()}, or drained on
 * {@link #close()}—must pass through the same idempotent three-phase finalization gate
 * ({@code executionFinished && outputBarrierFinished && historyFinalized}) before releasing the
 * engine slot or pumping the next queued speech.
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
    private final LongSupplier currentOutputEpochSupplier;
    private final PriorityQueue<PendingSpeech> pending = new PriorityQueue<>(ORDER);

    private ActiveSpeech active;
    private long nextGeneration;
    private long speechGeneration;
    private long nextSequence;
    private long lastRecoveredEpoch = -1L;
    private long latestFailedEpoch = -1L;
    private long recoverySequence;
    private boolean closed;
    private boolean outputBarrierFailed;

    /** Creates a scheduler whose mutable state is owned exclusively by the supplied loop. */
    public SpeechScheduler(SessionLoop loop, TaskGroup tasks, TurnEngine engine) {
        this(loop, tasks, engine, () -> 0L);
    }

    /**
     * Creates a scheduler reading the authoritative output-source epoch so barrier failures and
     * asynchronous recovery outcomes reconcile regardless of delivery order (P0-A / B17).
     */
    public SpeechScheduler(
            SessionLoop loop,
            TaskGroup tasks,
            TurnEngine engine,
            LongSupplier currentOutputEpochSupplier) {
        this.loop = Objects.requireNonNull(loop, "loop");
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.engine = Objects.requireNonNull(engine, "engine");
        this.currentOutputEpochSupplier = Objects.requireNonNull(
                currentOutputEpochSupplier, "currentOutputEpochSupplier");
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
            request.disposeUnclaimedResources();
            throw new IllegalStateException("Speech scheduler is closed");
        }
        if (outputBarrierFailed) {
            request.disposeUnclaimedResources();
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
        cancelQueued(queued);
        ActiveSpeech current = active;
        if (current != null) {
            return requestInterrupt(current);
        }
        return CompletableFuture.completedFuture(null);
    }

    /** Cancels every queued handle without disturbing the active engine task. */
    public void cancelPending() {
        ensureLoop();
        cancelQueued(drainPending());
    }

    /**
     * Clears the failed output-barrier fence for the latest failed output epoch and resumes pumping
     * queued speech if the slot is free.
     */
    public void recoverOutputBarrier() {
        ensureLoop();
        recoverOutputBarrier(latestFailedEpoch);
    }

    /**
     * Records successful recovery for {@code recoveredEpoch} even if {@link #isOutputBarrierFailed()}
     * is currently {@code false}, preventing an in-flight barrier failure from the same or earlier
     * epoch from permanently relatching the scheduler once it finishes finalizing (P0-A / B17).
     */
    public void recoverOutputBarrier(long recoveredEpoch) {
        ensureLoop();
        recoverySequence++;
        if (recoveredEpoch > lastRecoveredEpoch) {
            lastRecoveredEpoch = recoveredEpoch;
        }
        if (outputBarrierFailed && latestFailedEpoch <= lastRecoveredEpoch) {
            outputBarrierFailed = false;
        }
        if (!outputBarrierFailed && !closed && active == null) {
            pump();
        }
    }

    /** Returns whether speech acceptance is currently fenced by an unrecovered output-barrier failure. */
    public boolean isOutputBarrierFailed() {
        ensureLoop();
        return outputBarrierFailed;
    }

    /**
     * Non-destructively pauses the active speech without releasing its scheduler slot or running
     * interruption barriers, supporting false-interruption resume flows.
     */
    public boolean pauseActive() {
        ensureLoop();
        ActiveSpeech current = active;
        if (current == null || closed) {
            return false;
        }
        return current.handle().pause();
    }

    /**
     * Resumes a paused active speech back to running state when a candidate interruption turns out
     * to be a false interruption or backchannel.
     */
    public boolean resumeActive() {
        ensureLoop();
        ActiveSpeech current = active;
        if (current == null || closed) {
            return false;
        }
        return current.handle().resume();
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
            PendingSpeech skipped = next;
            runOffLoop(() -> skipped.request().disposeUnclaimedResources());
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
            runOffLoop(() -> next.request().disposeUnclaimedResources());
            if (active == null) {
                pump();
            }
            return;
        }
        ActiveSpeech execution = new ActiveSpeech(handle, next.request(), recoverySequence);
        active = execution;
        speechGeneration = handle.generation();
        try {
            TaskGroup.Task task = tasks.spawn("speech-" + handle.id(), token -> {
                try {
                    token.throwIfCancelled();
                    engine.executeSpeech(handle, next.request(), token);
                    next.request().disposeUnclaimedResources();
                    if (!handle.isDone()) {
                        handle.complete();
                    }
                } catch (CancellationException cancelled) {
                    next.request().disposeUnclaimedResources();
                    handle.interrupt();
                } catch (Throwable failure) {
                    next.request().disposeUnclaimedResources();
                    handle.fail(failure);
                } finally {
                    // P0-D: Always release unclaimed request streams even if cancelled before SpeechRun.
                    next.request().disposeUnclaimedResources();
                    onTaskFinishedAsync(execution);
                }
            });
            execution.task = task;
            if (!handle.attach(task.source())
                    && handle.isInterrupted()
                    && !task.isDone()) {
                runOffLoop(task.source()::cancel);
            }
        } catch (Throwable failure) {
            execution.executionFinished = true;
            execution.outputBarrierFinished = true;
            execution.historyFinalized = true;
            execution.finalized = true;
            active = null;
            runOffLoop(() -> {
                next.request().disposeUnclaimedResources();
                handle.fail(failure);
            });
            pump();
        }
    }

    /**
     * Requests handle cancellation and engine-specific barrier cleanup on an owned off-loop task.
     *
     * <p>When normal completion or failure already won the handle state, this returns the shared
     * drain future without starting a duplicate barrier; {@link #onExecutionFinished} will still
     * launch the barrier if an unpublished completion is subsequently rejected to INTERRUPTED.
     */
    private CompletableFuture<Void> requestInterrupt(ActiveSpeech execution) {
        if (execution.interruptCallerFuture == null) {
            execution.interruptCallerFuture = new CompletableFuture<>();
        }
        CompletableFuture<Void> callerFuture = execution.interruptCallerFuture;
        if (execution.outputBarrierStarted) {
            return callerFuture;
        }
        if (execution.handle().isDone() && !execution.handle().isInterrupted()) {
            /* Normal completion or failure already won; onExecutionFinished drives finalization. */
            return callerFuture;
        }
        execution.outputBarrierStarted = true;
        runOffLoop(() -> executeInterruptBarrier(execution));
        return callerFuture;
    }

    /** Runs handle interruption, engine output barrier, and interrupted prefix commit off-loop. */
    private void executeInterruptBarrier(ActiveSpeech execution) {
        Throwable barrierFailure = null;
        long failureEpoch = safeCurrentOutputEpoch();
        try {
            execution.handle().interrupt();
            if (execution.handle().isInterrupted()) {
                CancellationToken token = execution.task == null
                        ? CancellationToken.none()
                        : execution.task.token();
                engine.interruptActiveSpeech(execution.handle(), execution.request(), token);
                execution.handle().completePlayout();
            }
        } catch (Throwable failure) {
            barrierFailure = Exceptions.unwrap(failure);
            execution.handle().failPlayout(barrierFailure);
        }
        onBarrierFinishedAsync(execution, barrierFailure, failureEpoch);
    }

    private long safeCurrentOutputEpoch() {
        try {
            return Math.max(0L, currentOutputEpochSupplier.getAsLong());
        } catch (Throwable ignored) {
            return 0L;
        }
    }

    /** Captures all accepted handles before clearing queues so close cannot strand a handle. */
    private void interruptAllInternal() {
        List<PendingSpeech> queued = drainPending();
        cancelQueued(queued);
        ActiveSpeech current = active;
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

    /** Cancels queued handles that never held an engine slot, so no output barrier is needed. */
    private void cancelQueued(List<PendingSpeech> queued) {
        if (queued.isEmpty()) {
            return;
        }
        runOffLoop(() -> {
            for (PendingSpeech speech : queued) {
                speech.request().disposeUnclaimedResources();
                speech.handle().interrupt();
                if (speech.handle().isInterrupted()) {
                    speech.handle().completePlayout();
                }
            }
        });
    }

    /** Queues pending-handle cleanup and ensures direct handle.interrupt() enters the barrier path. */
    private void onTerminatedAsync(DefaultSpeechHandle handle) {
        try {
            loop.execute(() -> {
                PendingSpeech cancelledPending = null;
                var iterator = pending.iterator();
                while (iterator.hasNext()) {
                    PendingSpeech candidate = iterator.next();
                    if (candidate.handle() == handle) {
                        cancelledPending = candidate;
                        iterator.remove();
                        break;
                    }
                }
                if (cancelledPending != null) {
                    PendingSpeech toDispose = cancelledPending;
                    runOffLoop(() -> toDispose.request().disposeUnclaimedResources());
                }
                ActiveSpeech current = active;
                if (current != null && current.handle() == handle) {
                    if (handle.isInterrupted() && !current.outputBarrierStarted) {
                        requestInterrupt(current);
                    }
                } else if (handle.isInterrupted()) {
                    /* Queued or already-cleared handles had no engine output barrier to wait for. */
                    handle.completePlayout();
                }
                if (active == null) {
                    pump();
                }
            });
        } catch (IllegalStateException closedLoop) {
            // Handle futures still complete; a closed loop needs no further scheduling.
        }
    }

    /** Reports engine execution exit to the loop so the three-phase finalizer can advance. */
    private void onTaskFinishedAsync(ActiveSpeech execution) {
        try {
            loop.execute(() -> onExecutionFinished(execution));
        } catch (IllegalStateException closedLoop) {
            synchronized (execution) {
                execution.executionFinished = true;
                if (!execution.handle().isInterrupted() && !execution.outputBarrierStarted) {
                    execution.outputBarrierFinished = true;
                    execution.historyFinalized = true;
                }
            }
            finishExecutionOffLoop(execution);
        }
    }

    /** Reports completion of the interruption output barrier and prefix history commit to the loop. */
    private void onBarrierFinishedAsync(
            ActiveSpeech execution, Throwable barrierFailure, long failureEpoch) {
        try {
            loop.execute(() -> {
                execution.outputBarrierFinished = true;
                execution.historyFinalized = true;
                if (barrierFailure != null && execution.barrierFailure == null) {
                    execution.barrierFailure = barrierFailure;
                    execution.outputEpoch = failureEpoch;
                }
                tryFinalizeActive(execution);
            });
        } catch (IllegalStateException closedLoop) {
            synchronized (execution) {
                execution.outputBarrierFinished = true;
                execution.historyFinalized = true;
                if (barrierFailure != null && execution.barrierFailure == null) {
                    execution.barrierFailure = barrierFailure;
                    execution.outputEpoch = failureEpoch;
                }
            }
            finishExecutionOffLoop(execution);
        }
    }

    /**
     * Marks execution finished on the loop and triggers an interruption barrier if the handle was
     * interrupted without one yet (including unpublished completions rejected on exit).
     */
    private void onExecutionFinished(ActiveSpeech execution) {
        execution.executionFinished = true;
        if (execution.handle().isInterrupted()) {
            if (!execution.outputBarrierStarted) {
                requestInterrupt(execution);
            }
        } else if (!execution.outputBarrierStarted) {
            execution.outputBarrierFinished = true;
            execution.historyFinalized = true;
        }
        tryFinalizeActive(execution);
    }

    /**
     * Idempotent single finalizer: releases the active slot and starts queued speech only after
     * execution exit, output barrier completion, and history finalization have all completed.
     */
    private void tryFinalizeActive(ActiveSpeech execution) {
        if (execution.finalized || !execution.isReadyToFinalize()) {
            return;
        }
        execution.finalized = true;
        if (active == execution) {
            active = null;
        }
        engine.onSpeechFinalized(execution.handle().generation());
        Throwable failure = execution.barrierFailure;
        if (failure != null && !closed) {
            latestFailedEpoch = Math.max(latestFailedEpoch, execution.outputEpoch);
            boolean alreadyRecovered = execution.outputEpoch < lastRecoveredEpoch
                    || (execution.outputEpoch == lastRecoveredEpoch
                            && (execution.outputEpoch > 0L
                                    || recoverySequence > execution.recoverySeqAtStart));
            if (!alreadyRecovered) {
                outputBarrierFailed = true;
                cancelQueued(drainPending());
            } else {
                // Recovery already succeeded for this or a newer output epoch (P0-A / B17).
                pump();
            }
        } else if (failure == null) {
            if (execution.outputBarrierStarted && outputBarrierFailed) {
                outputBarrierFailed = false;
            }
            pump();
        }
        completeExecutionWaiters(execution, failure);
    }

    /** Resolves caller futures after loop closure without mutating loop-confined fields. */
    private void finishExecutionOffLoop(ActiveSpeech execution) {
        boolean ready;
        Throwable failure;
        synchronized (execution) {
            ready = execution.executionFinished
                    && (!execution.outputBarrierStarted
                            || (execution.outputBarrierFinished && execution.historyFinalized));
            failure = execution.barrierFailure;
        }
        if (ready) {
            completeExecutionWaiters(execution, failure);
        }
    }

    /** Completes the shared interruption caller future with the barrier/task outcome. */
    private static void completeExecutionWaiters(
            ActiveSpeech execution, Throwable interruptionFailure) {
        CompletableFuture<Void> caller = execution.interruptCallerFuture;
        if (caller == null) {
            return;
        }
        if (interruptionFailure == null) {
            caller.complete(null);
        } else {
            caller.completeExceptionally(interruptionFailure);
        }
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

    /** Active execution state with explicit three-phase finalization tracking. */
    private static final class ActiveSpeech {
        private final DefaultSpeechHandle handle;
        private final SpeechRequest request;
        private volatile TaskGroup.Task task;
        private CompletableFuture<Void> interruptCallerFuture;
        private volatile boolean executionFinished;
        private volatile boolean outputBarrierStarted;
        private volatile boolean outputBarrierFinished;
        private volatile boolean historyFinalized;
        private volatile Throwable barrierFailure;
        private final long recoverySeqAtStart;
        private volatile long outputEpoch;
        private boolean finalized;

        private ActiveSpeech(
                DefaultSpeechHandle handle, SpeechRequest request, long recoverySeqAtStart) {
            this.handle = handle;
            this.request = request;
            this.recoverySeqAtStart = recoverySeqAtStart;
        }

        private DefaultSpeechHandle handle() {
            return handle;
        }

        private SpeechRequest request() {
            return request;
        }

        private boolean isReadyToFinalize() {
            return executionFinished && outputBarrierFinished && historyFinalized;
        }
    }
}
