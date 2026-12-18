/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.Room;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Public session facade.
 *
 * <p>Phase 0 fixes construction, validation, initial snapshots, and idempotent close only. Runtime
 * methods throw {@link UnsupportedOperationException} with an explicit Phase 1 marker; no partial
 * session loop is hidden behind this shell. Phase 1 will implement the same signatures.
 */
public final class AgentSession implements AutoCloseable {
    private static final String PHASE_1 = "Implemented in Phase 1";

    private final SessionOptions options;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final CompletableFuture<Void> closedFuture = new CompletableFuture<>();
    private volatile AgentState state = AgentState.INITIALIZING;
    private volatile UserState userState = UserState.AWAY;
    private volatile ChatContext chatContext = ChatContext.empty();

    public AgentSession(SessionOptions options) {
        this.options = Objects.requireNonNull(options, "options");
        if (options.turnMode() == TurnMode.EOU && options.turnDetector().isEmpty()) {
            throw new AgentConfigurationException("turnDetector is required for TurnMode.EOU");
        }
    }

    /** Starts a direct-room session; the room remains owned by the caller. */
    public CompletableFuture<Void> start(Agent agent, Room room) {
        Objects.requireNonNull(agent, "agent");
        Objects.requireNonNull(room, "room");
        ensureOpen();
        validateAgent(agent);
        throw phase1();
    }

    public SpeechHandle say(String text) {
        return say(text, 0, true);
    }

    /** Schedules speech; larger priorities preempt lower priorities in the Phase 1 scheduler. */
    public SpeechHandle say(String text, int priority, boolean allowInterruptions) {
        Objects.requireNonNull(text, "text");
        ensureOpen();
        throw phase1();
    }

    public CompletableFuture<Void> generateReply() {
        ensureOpen();
        throw phase1();
    }

    public CompletableFuture<Void> generateReply(String userInput) {
        Objects.requireNonNull(userInput, "userInput");
        ensureOpen();
        throw phase1();
    }

    public CompletableFuture<Void> interrupt() {
        ensureOpen();
        throw phase1();
    }

    public CompletableFuture<Void> commitUserTurn() {
        ensureOpen();
        throw phase1();
    }

    public void clearUserTurn() {
        ensureOpen();
        throw phase1();
    }

    public CompletableFuture<Void> updateAgent(Agent agent) {
        Objects.requireNonNull(agent, "agent");
        ensureOpen();
        validateAgent(agent);
        throw phase1();
    }

    /** Registers an event consumer; the returned registration removes only that consumer. */
    public CancellationToken.Registration onEvent(Consumer<SessionEvent> listener) {
        Objects.requireNonNull(listener, "listener");
        ensureOpen();
        throw phase1();
    }

    public AgentState state() {
        return state;
    }

    public UserState userState() {
        return userState;
    }

    public ChatContext chatContext() {
        return chatContext;
    }

    public CompletableFuture<Void> closed() {
        return closedFuture;
    }

    /** Idempotently closes this facade; Phase 1 extends this same method to drain owned tasks. */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            userState = UserState.AWAY;
            closedFuture.complete(null);
        }
    }

    private void validateAgent(Agent agent) {
        TurnMode effectiveMode = agent.turnMode().orElse(options.turnMode());
        if (effectiveMode == TurnMode.EOU && options.turnDetector().isEmpty()) {
            throw new AgentConfigurationException(
                    "turnDetector is required when an agent selects TurnMode.EOU");
        }
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("Session is closed");
        }
    }

    private static UnsupportedOperationException phase1() {
        return new UnsupportedOperationException(PHASE_1);
    }
}
