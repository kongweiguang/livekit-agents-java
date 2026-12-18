/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentContext;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.internal.concurrent.EventDispatcher;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.tools.Tool;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.function.BooleanSupplier;

/** Executes external user-turn hooks off-loop with silent StopResponse control flow. */
public final class UserTurnHooks {
    private final TaskGroup tasks;
    private final AgentSession session;
    private final Map<String, Object> userdata;
    private final EventDispatcher events;
    private final BooleanSupplier closed;

    public UserTurnHooks(
            TaskGroup tasks,
            AgentSession session,
            Map<String, Object> userdata,
            EventDispatcher events,
            BooleanSupplier closed) {
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.session = Objects.requireNonNull(session, "session");
        this.userdata = Objects.requireNonNull(userdata, "userdata");
        this.events = Objects.requireNonNull(events, "events");
        this.closed = Objects.requireNonNull(closed, "closed");
    }

    /** Runs exactly one hook and maps ordinary failures to ErrorOccurred plus STOP. */
    public CompletableFuture<HookOutcome> invoke(CommittedTurn turn) {
        Objects.requireNonNull(turn, "turn");
        if (turn.agent().onUserTurnCompleted().isEmpty()) {
            return CompletableFuture.completedFuture(HookOutcome.PROCEED);
        }
        CompletableFuture<HookOutcome> result = new CompletableFuture<>();
        AgentContext context = new DefaultAgentContext(
                turn.agent(), session, turn.chatContext(), turn.agent().tools(), userdata);
        try {
            tasks.spawn("agent-onUserTurnCompleted", token -> {
                if (token.isCancelled() || closed.getAsBoolean()) {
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
                    events.emit(new SessionEvent.ErrorOccurred(unwrap(failure)));
                    result.complete(HookOutcome.STOP);
                }
            });
        } catch (Throwable failure) {
            result.completeExceptionally(failure);
        }
        return result;
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    public enum HookOutcome {
        PROCEED,
        STOP
    }

    private record DefaultAgentContext(
            Agent agent,
            AgentSession session,
            ChatContext chatContext,
            Map<String, Tool> tools,
            Map<String, Object> userdata) implements AgentContext {
        private DefaultAgentContext {
            Objects.requireNonNull(agent, "agent");
            Objects.requireNonNull(session, "session");
            Objects.requireNonNull(chatContext, "chatContext");
            Objects.requireNonNull(tools, "tools");
            Objects.requireNonNull(userdata, "userdata");
        }
    }
}
