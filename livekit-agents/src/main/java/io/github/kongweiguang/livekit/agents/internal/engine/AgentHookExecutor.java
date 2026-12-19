/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.engine;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentContext;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.internal.concurrent.EventDispatcher;
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.PriorityQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Executes every external agent hook off-loop with one shared immutable context view.
 *
 * <p>Lifecycle hooks used by handoff expose failures to their caller so the session can roll back
 * the transition; startup and user-turn hooks retain failure isolation, emitting {@code
 * ErrorOccurred} and treating an ordinary user-turn failure as a silent reply stop. In a user-turn
 * hook, {@link StopResponseException} is control flow rather than an error.
 *
 * <p><strong>Serialization, fencing &amp; reentrancy (P0-09, P1-14):</strong> User-turn hooks are
 * reserved atomically on the session loop via {@link #reserveUserTurn(CommittedTurn)} so concurrent
 * callers serialize strictly in commit order. Queued hooks carry the active hook epoch and
 * {@code activityGeneration}; {@link #invalidateGeneration(long)} and {@link #close()} drain and
 * cancel queued stale hooks before user code can run. Reentrant {@code generateReply(...)} calls
 * from inside {@code onUserTurnCompleted} are detected via {@link #isRunningUserTurnHook()} and
 * deferred off the hook thread to avoid self-deadlock.
 */
public final class AgentHookExecutor {
    private final AgentSession session;
    private final TaskGroup tasks;
    private final EventDispatcher events;
    private final Map<String, Object> userdata;
    private final ThreadLocal<String> activeLifecycleHook = new ThreadLocal<>();
    private final ThreadLocal<Boolean> runningUserTurnHook = new ThreadLocal<>();
    private final ReentrantLock userTurnLock = new ReentrantLock();
    private final PriorityQueue<QueuedUserTurn> pendingUserTurns =
            new PriorityQueue<>(USER_TURN_ORDER);
    private boolean userTurnRunning;
    private boolean closed;
    private long hookEpoch;
    private long minValidGeneration;
    private long nextUserTurnSequence;

    private static final Comparator<QueuedUserTurn> USER_TURN_ORDER = Comparator
            .comparingLong((QueuedUserTurn queued) ->
                    queued.turn().turnId() > 0 ? queued.turn().turnId() : Long.MAX_VALUE)
            .thenComparingLong(QueuedUserTurn::sequence);

    /** Binds hook execution to one session's task group, event lane, and live userdata map. */
    public AgentHookExecutor(
            AgentSession session,
            TaskGroup tasks,
            EventDispatcher events,
            Map<String, Object> userdata) {
        this.session = Objects.requireNonNull(session, "session");
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.events = Objects.requireNonNull(events, "events");
        this.userdata = Objects.requireNonNull(userdata, "userdata");
    }

    /**
     * Runs an enter consumer against the exact supplied immutable history snapshot with contained
     * failure semantics, matching startup where a failing {@code onEnter} must not fail the session.
     */
    public CompletableFuture<Void> invoke(
            Agent agent,
            ChatContext chatContext,
            Consumer<AgentContext> hook,
            String name) {
        return invokeInternal(agent, chatContext, hook, name, false);
    }

    /**
     * Runs a handoff lifecycle hook and fails its future when the hook throws.
     *
     * <p>AgentSession awaits this completion before committing the swap or reporting handoff
     * success, which is what lets it reset the handoff fence instead of bricking the session.
     */
    public CompletableFuture<Void> invokeOrFail(
            Agent agent,
            ChatContext chatContext,
            Consumer<AgentContext> hook,
            String name) {
        return invokeInternal(agent, chatContext, hook, name, true);
    }

    /**
     * Returns whether the current thread is executing an {@code onExit} hook.
     *
     * <p>A nested handoff requested from {@code onExit} would wait for the outer task that is
     * itself waiting for the hook, so the facade rejects that case instead of deadlocking.
     */
    public boolean isRunningExitHook() {
        return "onExit".equals(activeLifecycleHook.get());
    }

    /**
     * Returns whether the current thread is executing an {@code onUserTurnCompleted} hook.
     *
     * <p>Reentrant {@code generateReply} calls must return a deferred handle rather than blocking
     * on a hook slot queued behind the currently executing callback.
     */
    public boolean isRunningUserTurnHook() {
        return Boolean.TRUE.equals(runningUserTurnHook.get());
    }

    /**
     * Reserves a serialized user-turn hook slot atomically at commit time (typically on the
     * session loop). Call {@link #invokeUserTurn(UserTurnReservation)} immediately afterward to
     * dispatch execution off-loop without losing commit ordering.
     */
    public UserTurnReservation reserveUserTurn(CommittedTurn turn) {
        Objects.requireNonNull(turn, "turn");
        CompletableFuture<HookOutcome> result = new CompletableFuture<>();
        boolean runImmediately = false;
        QueuedUserTurn queued;
        userTurnLock.lock();
        try {
            if (closed || turn.activityGeneration() < minValidGeneration) {
                result.complete(HookOutcome.STOP);
                return new UserTurnReservation(turn, result, false);
            }
            if (!userTurnRunning && pendingUserTurns.isEmpty()) {
                if (turn.agent().onUserTurnCompleted().isEmpty()) {
                    result.complete(HookOutcome.PROCEED);
                    return new UserTurnReservation(turn, result, false);
                }
                userTurnRunning = true;
                runImmediately = true;
                queued = new QueuedUserTurn(
                        turn, hookEpoch, nextUserTurnSequence++, result);
            } else {
                queued = new QueuedUserTurn(
                        turn, hookEpoch, nextUserTurnSequence++, result);
                pendingUserTurns.add(queued);
            }
        } finally {
            userTurnLock.unlock();
        }
        return new UserTurnReservation(turn, result, runImmediately, queued);
    }

    /**
     * Dispatches a previously reserved user-turn slot off-loop. Safe to call on or off the session
     * loop because queue ordering was already fixed by {@link #reserveUserTurn(CommittedTurn)}.
     */
    public CompletableFuture<HookOutcome> invokeUserTurn(UserTurnReservation reservation) {
        Objects.requireNonNull(reservation, "reservation");
        if (reservation.runImmediately()) {
            startUserTurnTask(reservation.queued());
        }
        return reservation.result();
    }

    /**
     * Runs one user-turn callback with its commit-time agent, message, and history snapshot.
     *
     * <p>Adjacent turns are strictly serialized in {@code turnId}/submission order using lock-free
     * queue chaining (locks guard queue metadata only, never user hook execution), so turn N+1's
     * hook never completes or schedules a reply ahead of turn N. {@link StopResponseException} is
     * silent control flow; ordinary failures emit an error event and also stop the reply instead of
     * letting a hook failure escape the turn.
     */
    public CompletableFuture<HookOutcome> invokeUserTurn(CommittedTurn turn) {
        return invokeUserTurn(reserveUserTurn(turn));
    }

    /**
     * Cancels all currently queued user-turn hooks belonging to {@code failedOrOldGeneration} or
     * earlier without waiting for an executing hook to finish. Used when handoff begins so queued
     * old-agent hooks never invoke user code after transition starts (P1-14).
     */
    public void invalidateGeneration(long failedOrOldGeneration) {
        List<QueuedUserTurn> cancelled = new ArrayList<>();
        userTurnLock.lock();
        try {
            hookEpoch++;
            if (failedOrOldGeneration >= 0) {
                minValidGeneration = Math.max(minValidGeneration, failedOrOldGeneration + 1);
            }
            var iterator = pendingUserTurns.iterator();
            while (iterator.hasNext()) {
                QueuedUserTurn queued = iterator.next();
                if (queued.turn().activityGeneration() <= failedOrOldGeneration
                        || queued.epoch() < hookEpoch) {
                    iterator.remove();
                    cancelled.add(queued);
                }
            }
        } finally {
            userTurnLock.unlock();
        }
        for (QueuedUserTurn queued : cancelled) {
            queued.result().complete(HookOutcome.STOP);
        }
    }

    /**
     * Permanently cancels all queued user-turn hooks on session close so user code never starts
     * after shutdown begins.
     */
    public void close() {
        List<QueuedUserTurn> cancelled;
        userTurnLock.lock();
        try {
            closed = true;
            hookEpoch++;
            cancelled = new ArrayList<>(pendingUserTurns);
            pendingUserTurns.clear();
        } finally {
            userTurnLock.unlock();
        }
        for (QueuedUserTurn queued : cancelled) {
            queued.result().complete(HookOutcome.STOP);
        }
    }

    /**
     * Cancels queued hooks for the current epoch without permanently raising
     * {@link #minValidGeneration}, allowing future turns if a handoff rolls back before swap.
     */
    public void cancelQueuedForHandoff() {
        List<QueuedUserTurn> cancelled;
        userTurnLock.lock();
        try {
            hookEpoch++;
            cancelled = new ArrayList<>(pendingUserTurns);
            pendingUserTurns.clear();
        } finally {
            userTurnLock.unlock();
        }
        for (QueuedUserTurn queued : cancelled) {
            queued.result().complete(HookOutcome.STOP);
        }
    }

    /** Dispatches a single serialized user-turn hook off-loop without holding {@link #userTurnLock}. */
    private void startUserTurnTask(QueuedUserTurn queued) {
        CommittedTurn turn = queued.turn();
        CompletableFuture<HookOutcome> result = queued.result();
        if (isInvalidated(queued)) {
            result.complete(HookOutcome.STOP);
            drainNextUserTurn();
            return;
        }
        if (turn.agent().onUserTurnCompleted().isEmpty()) {
            result.complete(HookOutcome.PROCEED);
            drainNextUserTurn();
            return;
        }
        AgentContext context = new DefaultAgentContext(
                turn.agent(), session, turn.chatContext(), userdata);
        try {
            tasks.spawn("agent-onUserTurnCompleted", token -> {
                HookOutcome outcome = HookOutcome.PROCEED;
                Boolean previousRunning = runningUserTurnHook.get();
                runningUserTurnHook.set(Boolean.TRUE);
                try {
                    if (token.isCancelled() || isInvalidated(queued)) {
                        outcome = HookOutcome.STOP;
                    } else {
                        turn.agent().onUserTurnCompleted().orElseThrow().onUserTurnCompleted(
                                context, turn.chatContext(), turn.message());
                    }
                } catch (StopResponseException stopped) {
                    outcome = HookOutcome.STOP;
                } catch (Throwable failure) {
                    events.emit(new SessionEvent.ErrorOccurred(Exceptions.unwrap(failure)));
                    outcome = HookOutcome.STOP;
                } finally {
                    if (previousRunning == null) {
                        runningUserTurnHook.remove();
                    } else {
                        runningUserTurnHook.set(previousRunning);
                    }
                    result.complete(outcome);
                    drainNextUserTurn();
                }
            });
        } catch (Throwable failure) {
            result.completeExceptionally(failure);
            drainNextUserTurn();
        }
    }

    private boolean isInvalidated(QueuedUserTurn queued) {
        userTurnLock.lock();
        try {
            return closed
                    || queued.epoch() != hookEpoch
                    || queued.turn().activityGeneration() < minValidGeneration;
        } finally {
            userTurnLock.unlock();
        }
    }

    /** Advances to the next queued user turn after the previous turn's outcome has been published. */
    private void drainNextUserTurn() {
        while (true) {
            QueuedUserTurn next;
            boolean invalidated;
            userTurnLock.lock();
            try {
                next = pendingUserTurns.poll();
                if (next == null) {
                    userTurnRunning = false;
                    return;
                }
                invalidated = closed
                        || next.epoch() != hookEpoch
                        || next.turn().activityGeneration() < minValidGeneration;
            } finally {
                userTurnLock.unlock();
            }
            if (invalidated) {
                next.result().complete(HookOutcome.STOP);
                continue;
            }
            if (next.turn().agent().onUserTurnCompleted().isEmpty()) {
                next.result().complete(HookOutcome.PROCEED);
                continue;
            }
            startUserTurnTask(next);
            return;
        }
    }

    /** Shared lifecycle invocation path; only strict callers rethrow hook failures. */
    private CompletableFuture<Void> invokeInternal(
            Agent agent,
            ChatContext chatContext,
            Consumer<AgentContext> hook,
            String name,
            boolean propagateFailure) {
        Objects.requireNonNull(agent, "agent");
        Objects.requireNonNull(chatContext, "chatContext");
        Objects.requireNonNull(name, "name");
        if (hook == null) {
            return CompletableFuture.completedFuture(null);
        }
        AgentContext context = new DefaultAgentContext(agent, session, chatContext, userdata);
        try {
            TaskGroup.Task task = tasks.spawn("agent-" + name, token -> {
                if (token.isCancelled()) {
                    return;
                }
                activeLifecycleHook.set(name);
                try {
                    hook.accept(context);
                } catch (Throwable failure) {
                    Throwable cause = Exceptions.unwrap(failure);
                    events.emit(new SessionEvent.ErrorOccurred(cause));
                    if (propagateFailure) {
                        throw cause instanceof RuntimeException runtime
                                ? runtime
                                : Exceptions.propagate(cause);
                    }
                } finally {
                    activeLifecycleHook.remove();
                }
            });
            return task.completion();
        } catch (IllegalStateException closed) {
            return CompletableFuture.failedFuture(closed);
        }
    }

    /** Outcome of one user-turn hook invocation. */
    public enum HookOutcome {
        PROCEED,
        STOP
    }

    /** Reservation token fixing a user-turn hook's serialization slot on commit. */
    public static final class UserTurnReservation {
        private final CommittedTurn turn;
        private final CompletableFuture<HookOutcome> result;
        private final boolean runImmediately;
        private final QueuedUserTurn queued;

        private UserTurnReservation(
                CommittedTurn turn,
                CompletableFuture<HookOutcome> result,
                boolean runImmediately) {
            this(turn, result, runImmediately, null);
        }

        private UserTurnReservation(
                CommittedTurn turn,
                CompletableFuture<HookOutcome> result,
                boolean runImmediately,
                QueuedUserTurn queued) {
            this.turn = turn;
            this.result = result;
            this.runImmediately = runImmediately;
            this.queued = queued;
        }

        public CommittedTurn turn() {
            return turn;
        }

        CompletableFuture<HookOutcome> result() {
            return result;
        }

        boolean runImmediately() {
            return runImmediately;
        }

        QueuedUserTurn queued() {
            return queued;
        }
    }

    /** Queued user-turn hook entry ordered by monotonic turnId and submission sequence. */
    private record QueuedUserTurn(
            CommittedTurn turn,
            long epoch,
            long sequence,
            CompletableFuture<HookOutcome> result) {
    }

    /** Single hook view retaining live userdata while keeping history and agent snapshots immutable. */
    private record DefaultAgentContext(
            Agent agent,
            AgentSession session,
            ChatContext chatContext,
            Map<String, Object> userdata) implements AgentContext {
        /** Validates the snapshot without copying the intentionally mutable userdata map. */
        private DefaultAgentContext {
            Objects.requireNonNull(agent, "agent");
            Objects.requireNonNull(session, "session");
            Objects.requireNonNull(chatContext, "chatContext");
            Objects.requireNonNull(userdata, "userdata");
        }
    }
}
