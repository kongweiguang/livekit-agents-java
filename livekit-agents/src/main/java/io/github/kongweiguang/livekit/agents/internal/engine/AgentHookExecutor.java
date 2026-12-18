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
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/**
 * Executes every external agent hook off-loop with one shared immutable context view.
 *
 * <p>Lifecycle hooks used by handoff expose failures to their caller so the session can roll back
 * the transition; startup and user-turn hooks retain failure isolation, emitting {@code
 * ErrorOccurred} and treating an ordinary user-turn failure as a silent reply stop. In a user-turn
 * hook, {@link StopResponseException} is control flow rather than an error.
 */
public final class AgentHookExecutor {
    private final AgentSession session;
    private final TaskGroup tasks;
    private final EventDispatcher events;
    private final Map<String, Object> userdata;
    private final ThreadLocal<String> activeLifecycleHook = new ThreadLocal<>();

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
     * Runs one user-turn callback with its commit-time agent, message, and history snapshot.
     * {@link StopResponseException} is silent control flow; ordinary failures emit an error event
     * and also stop the reply instead of letting a hook failure escape the turn.
     */
    public CompletableFuture<HookOutcome> invokeUserTurn(CommittedTurn turn) {
        Objects.requireNonNull(turn, "turn");
        if (turn.agent().onUserTurnCompleted().isEmpty()) {
            return CompletableFuture.completedFuture(HookOutcome.PROCEED);
        }
        CompletableFuture<HookOutcome> result = new CompletableFuture<>();
        AgentContext context = new DefaultAgentContext(
                turn.agent(), session, turn.chatContext(), userdata);
        try {
            tasks.spawn("agent-onUserTurnCompleted", token -> {
                if (token.isCancelled()) {
                    result.complete(HookOutcome.STOP);
                    return;
                }
                try {
                    turn.agent().onUserTurnCompleted().orElseThrow().onUserTurnCompleted(
                            context, turn.chatContext(), turn.message());
                    result.complete(HookOutcome.PROCEED);
                } catch (StopResponseException stopped) {
                    result.complete(HookOutcome.STOP);
                } catch (Throwable failure) {
                    events.emit(new SessionEvent.ErrorOccurred(Exceptions.unwrap(failure)));
                    result.complete(HookOutcome.STOP);
                }
            });
        } catch (Throwable failure) {
            result.completeExceptionally(failure);
        }
        return result;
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
