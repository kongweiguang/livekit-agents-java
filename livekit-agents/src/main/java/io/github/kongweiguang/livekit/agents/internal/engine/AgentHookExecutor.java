/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.engine;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentContext;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.internal.concurrent.EventDispatcher;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.tools.Tool;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/** Executes external agent hooks on owned virtual threads with per-hook failure isolation. */
public final class AgentHookExecutor {
    private final AgentSession session;
    private final TaskGroup tasks;
    private final EventDispatcher events;
    private final Map<String, Object> userdata;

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

    /** Runs an enter/exit consumer against the exact supplied immutable history snapshot. */
    public CompletableFuture<Void> invoke(
            Agent agent,
            ChatContext chatContext,
            Consumer<AgentContext> hook,
            String name) {
        Objects.requireNonNull(agent, "agent");
        Objects.requireNonNull(chatContext, "chatContext");
        Objects.requireNonNull(name, "name");
        if (hook == null) {
            return CompletableFuture.completedFuture(null);
        }
        AgentContext context = new DefaultAgentContext(
                agent, session, chatContext, agent.tools(), userdata);
        return spawn("agent-" + name, token -> hook.accept(context));
    }

    /** Runs a user-turn callback with its commit-time agent, message, and history snapshot. */
    public CompletableFuture<Void> invokeUserTurn(CommittedTurn turn) {
        Objects.requireNonNull(turn, "turn");
        if (turn.agent().onUserTurnCompleted().isEmpty()) {
            return CompletableFuture.completedFuture(null);
        }
        AgentContext context = new DefaultAgentContext(
                turn.agent(), session, turn.chatContext(), turn.agent().tools(), userdata);
        return spawn("agent-onUserTurnCompleted", token -> turn.agent()
                .onUserTurnCompleted()
                .orElseThrow()
                .onUserTurnCompleted(context, turn.chatContext(), turn.message()));
    }

    /** Cancels before invocation when possible and contains every external hook failure. */
    private CompletableFuture<Void> spawn(String name, Consumer<CancellationToken> hook) {
        try {
            TaskGroup.Task task = tasks.spawn(name, token -> {
                if (token.isCancelled()) {
                    return;
                }
                try {
                    hook.accept(token);
                } catch (Throwable failure) {
                    events.emit(new SessionEvent.ErrorOccurred(failure));
                }
            });
            return task.completion();
        } catch (IllegalStateException closed) {
            return CompletableFuture.failedFuture(closed);
        }
    }

    /** Hook view retaining live userdata while keeping agent tools and history immutable. */
    private record DefaultAgentContext(
            Agent agent,
            AgentSession session,
            ChatContext chatContext,
            Map<String, Tool> tools,
            Map<String, Object> userdata) implements AgentContext {
        /** Validates the snapshot without copying the intentionally mutable userdata map. */
        public DefaultAgentContext {
            Objects.requireNonNull(agent, "agent");
            Objects.requireNonNull(session, "session");
            Objects.requireNonNull(chatContext, "chatContext");
            Objects.requireNonNull(tools, "tools");
            Objects.requireNonNull(userdata, "userdata");
        }
    }
}
