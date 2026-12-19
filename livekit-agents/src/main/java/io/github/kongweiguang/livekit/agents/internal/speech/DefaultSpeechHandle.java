/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.speech;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SpeechHandle;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Thread-safe speech handle with exactly one atomic terminal transition.
 *
 * <p>State changes and attachment use a {@link ReentrantLock}; cancellation hooks, termination
 * callbacks, and future completion run outside it. Interruption completes the handle immediately,
 * while the scheduler separately waits for the engine task to exit before starting another speech.
 */
public final class DefaultSpeechHandle implements SpeechHandle {
    private static final Logger LOGGER = LoggerFactory.getLogger(DefaultSpeechHandle.class);

    /** Authoritative lifecycle; terminal states are COMPLETED, INTERRUPTED, and FAILED. */
    public enum State {
        PENDING,
        AUTHORIZED,
        RUNNING,
        PAUSED,
        COMPLETED,
        INTERRUPTED,
        FAILED
    }

    private final String id;
    private final int priority;
    private final boolean allowInterruptions;
    private final long generation;
    private Runnable terminationListener;
    private final ReentrantLock lock = new ReentrantLock();
    private final CompletableFuture<Void> done = new CompletableFuture<>();
    private final CompletableFuture<Void> playout = new CompletableFuture<>();

    private State state = State.PENDING;
    private boolean accepted;
    private boolean terminalPublished;
    private Throwable error;
    private CancellationToken.Source executionSource;

    /** Creates an unassigned handle for focused state-machine tests. */
    public DefaultSpeechHandle(String id, int priority, boolean allowInterruptions) {
        this(id, priority, allowInterruptions, 0, () -> { });
    }

    /** Creates a scheduler-owned handle with a monotonic generation and termination callback. */
    public DefaultSpeechHandle(
            String id,
            int priority,
            boolean allowInterruptions,
            long generation,
            Runnable terminationListener) {
        this.id = Objects.requireNonNull(id, "id");
        this.priority = priority;
        this.allowInterruptions = allowInterruptions;
        this.generation = generation;
        this.terminationListener = Objects.requireNonNull(
                terminationListener, "terminationListener");
    }

    @Override
    public String id() {
        return id;
    }

    @Override
    public int priority() {
        return priority;
    }

    @Override
    public boolean allowInterruptions() {
        return allowInterruptions;
    }

    /** Returns the scheduler generation used to fence late engine results. */
    public long generation() {
        return generation;
    }

    /** Returns the current lifecycle state without exposing the mutable lock. */
    public State state() {
        lock.lock();
        try {
            return state;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public boolean isScheduled() {
        lock.lock();
        try {
            return accepted && !isTerminal(state);
        } finally {
            lock.unlock();
        }
    }

    /** Returns whether this speech is currently in a non-destructive pause window. */
    public boolean isPaused() {
        return state() == State.PAUSED;
    }

    @Override
    public boolean isInterrupted() {
        return state() == State.INTERRUPTED;
    }

    @Override
    public boolean isDone() {
        return isTerminal(state());
    }

    @Override
    public Optional<Throwable> error() {
        lock.lock();
        try {
            return Optional.ofNullable(error);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Atomically interrupts this handle and cancels its attached execution source.

     * <p>Only the winning caller returns true. Later completion or failure is ignored, which fences
     * stale engine results even when cancellation and failure race.
     */
    @Override
    public boolean interrupt() {
        lock.lock();
        CancellationToken.Source source;
        try {
            if (isTerminal(state)) {
                return false;
            }
            state = State.INTERRUPTED;
            source = executionSource;
        } finally {
            lock.unlock();
        }
        finishTerminal(source, null, false);
        return true;
    }

    @Override
    public CompletableFuture<Void> awaitDone() {
        return done;
    }

    /**
     * Completes after playback and synchronization finish, or after the engine's output barrier
     * drains when interrupted.
     */
    @Override
    public CompletableFuture<Void> awaitPlayout() {
        return playout;
    }

    /** Installs the scheduler callback before acceptance, allowing a self-reference safely. */
    void terminationListener(Runnable listener) {
        Objects.requireNonNull(listener, "listener");
        lock.lock();
        try {
            if (accepted || isTerminal(state)) {
                throw new IllegalStateException("Speech handle is already accepted");
            }
            terminationListener = listener;
        } finally {
            lock.unlock();
        }
    }

    /** Marks this handle accepted by a scheduler exactly once. */
    public boolean accept() {
        lock.lock();
        try {
            if (accepted || state != State.PENDING) {
                return false;
            }
            accepted = true;
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Moves PENDING to AUTHORIZED unless interruption already won. */
    public boolean authorize() {
        lock.lock();
        try {
            if (!accepted || state != State.PENDING) {
                return false;
            }
            state = State.AUTHORIZED;
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Moves AUTHORIZED to RUNNING unless interruption already won. */
    public boolean markRunning() {
        lock.lock();
        try {
            if (state != State.AUTHORIZED) {
                return false;
            }
            state = State.RUNNING;
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Suspends an active speech non-destructively so candidate interruptions can resume without
     * releasing the scheduler slot or cancelling the execution token.
     */
    public boolean pause() {
        lock.lock();
        try {
            if (state != State.RUNNING) {
                return false;
            }
            state = State.PAUSED;
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Restores a paused speech back to {@link State#RUNNING} when a candidate interruption turns
     * out to be a false interruption or backchannel.
     */
    public boolean resume() {
        lock.lock();
        try {
            if (state != State.PAUSED) {
                return false;
            }
            state = State.RUNNING;
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Attaches the owned task source, returning false when a terminal state already won. */
    boolean attach(CancellationToken.Source source) {
        Objects.requireNonNull(source, "source");
        lock.lock();
        try {
            if (isTerminal(state)) {
                return false;
            }
            executionSource = source;
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Marks normal completion without publishing awaiters yet. The engine uses this short
     * transition as the linearization point against interruption, then commits history before
     * calling {@link #publishCompleted()}.
     */
    public boolean markCompleted() {
        lock.lock();
        try {
            if (state != State.RUNNING && state != State.PAUSED) {
                return false;
            }
            state = State.COMPLETED;
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Publishes a previously marked completion after its authoritative commit has finished. */
    public void publishCompleted() {
        if (state() == State.COMPLETED) {
            finishTerminal(null, null, false);
        }
    }

    /**
     * Rejects an unpublished normal completion whose history/caption commit was fenced.
     *
     * <p>The handle becomes INTERRUPTED without publishing completion and without completing the
     * playout future until its owner explicitly resolves it.
     */
    public boolean rejectUnpublishedCompletion() {
        lock.lock();
        try {
            if (state != State.COMPLETED || terminalPublished) {
                return false;
            }
            state = State.INTERRUPTED;
        } finally {
            lock.unlock();
        }
        /* Provider work has finished; avoid self-interrupting the owning engine task. */
        finishTerminal(null, null, false);
        completePlayout();
        return true;
    }

    /**
     * Completes the playout future after an interruption barrier has fully drained output.
     *
     * <p>{@link #interrupt()} intentionally leaves this future open; the scheduler calls this only
     * after the engine's strong output barrier and prefix commit finish.
     */
    public void completePlayout() {
        playout.complete(null);
    }

    /** Completes the playout future exceptionally when the interruption barrier itself fails. */
    public void failPlayout(Throwable cause) {
        playout.completeExceptionally(Objects.requireNonNull(cause, "cause"));
    }

    /** Completes a running speech; stale or interrupted completions return false. */
    public boolean complete() {
        lock.lock();
        try {
            if (state == State.COMPLETED) {
                if (terminalPublished) {
                    return false;
                }
            } else {
                if (state != State.RUNNING && state != State.PAUSED) {
                    return false;
                }
                state = State.COMPLETED;
            }
        } finally {
            lock.unlock();
        }
        finishTerminal(null, null, false);
        return true;
    }

    /** Fails running work, or an unpublished completion whose final output/commit failed. */
    public boolean fail(Throwable cause) {
        Objects.requireNonNull(cause, "cause");
        lock.lock();
        CancellationToken.Source source;
        try {
            if (isTerminal(state) && !(state == State.COMPLETED && !terminalPublished)) {
                return false;
            }
            state = State.FAILED;
            error = cause;
            source = executionSource;
        } finally {
            lock.unlock();
        }
        finishTerminal(source, cause, true);
        return true;
    }

    /**
     * Publishes terminal outcomes before running external cancellation hooks.

     * <p>Awaiters and the scheduler therefore observe the terminal state even if a resource-abort
     * hook is slow. The scheduler still waits for actual engine termination before starting another
     * speech, so early future completion cannot create concurrent engine execution.
     */
    private void finishTerminal(CancellationToken.Source source, Throwable cause, boolean failed) {
        boolean interrupted;
        lock.lock();
        try {
            /* A failure that wins the state race must also win publication. */
            if (terminalPublished
                    || !failed && state == State.FAILED
                    || failed && state != State.FAILED) {
                return;
            }
            terminalPublished = true;
            interrupted = state == State.INTERRUPTED;
        } finally {
            lock.unlock();
        }
        try {
            terminationListener.run();
        } catch (Throwable failure) {
            LOGGER.warn("Speech termination listener failed", failure);
        }
        if (failed) {
            done.completeExceptionally(cause);
            playout.completeExceptionally(cause);
        } else {
            done.complete(null);
            if (!interrupted) {
                playout.complete(null);
            }
        }
        if (source != null) {
            try {
                source.cancel();
            } catch (Throwable failure) {
                LOGGER.warn("Speech cancellation hook failed", failure);
            }
        }
    }

    /** Defines the three states after which no further transition is accepted. */
    private static boolean isTerminal(State state) {
        return state == State.COMPLETED || state == State.INTERRUPTED || state == State.FAILED;
    }
}
