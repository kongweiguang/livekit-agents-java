/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.engine;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallOutputItem;
import io.github.kongweiguang.livekit.agents.internal.concurrent.EventDispatcher;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechScheduler;
import java.util.List;
import java.util.Objects;

/**
 * Loop-confined authoritative state and engine context for one session.
 *
 * <p>Volatile references publish immutable snapshots to public getters; every mutation still occurs
 * on the session loop. The volatile closing fence is set before loop shutdown so late engine results
 * are rejected immediately when close wins its atomic lifecycle transition.
 */
public final class SessionRuntimeState implements TurnEngine.Context {
    private final SessionLoop loop;
    private final EventDispatcher events;
    private final SpeechScheduler speechScheduler;

    private volatile AgentState state = AgentState.INITIALIZING;
    private volatile UserState userState = UserState.AWAY;
    private volatile ChatContext chatContext = ChatContext.empty();
    private volatile Agent agent;
    private volatile boolean started;
    private volatile boolean closing;
    private volatile boolean handoffInProgress;
    private long activityGeneration;

    /** Creates state bound to one loop, event lane, and speech generation owner. */
    public SessionRuntimeState(
            SessionLoop loop, EventDispatcher events, SpeechScheduler speechScheduler) {
        this.loop = Objects.requireNonNull(loop, "loop");
        this.events = Objects.requireNonNull(events, "events");
        this.speechScheduler = Objects.requireNonNull(speechScheduler, "speechScheduler");
    }

    /** Returns the current agent-state snapshot. */
    public AgentState state() {
        return state;
    }

    /** Returns the current user-state snapshot. */
    public UserState userState() {
        return userState;
    }

    /** Returns whether the session has crossed its successful start linearization point. */
    public boolean started() {
        return started;
    }

    /** Returns whether an off-loop handoff currently owns agent replacement. */
    public boolean handoffInProgress() {
        return handoffInProgress;
    }

    /** Marks initial startup and returns the first activity generation. */
    public long start(Agent agent) {
        ensureLoop();
        if (started) {
            throw new IllegalStateException("Session is already started");
        }
        this.agent = Objects.requireNonNull(agent, "agent");
        this.chatContext = agent.chatContext();
        this.started = true;
        return ++activityGeneration;
    }

    /** Rolls back loop-owned agent snapshots when engine initialization fails before hooks. */
    public void resetStart() {
        ensureLoop();
        started = false;
        agent = null;
        chatContext = ChatContext.empty();
    }

    /** Fences new turns while the old activity drains and runs its onExit hook. */
    public void beginHandoff() {
        ensureLoop();
        handoffInProgress = true;
    }

    /**
     * Bumps the activity generation, publishes the new agent, and appends one handoff marker.
     *
     * <p>A non-empty agent-supplied chat context replaces history; otherwise the session history is
     * carried forward so committed tool outputs immediately before a tool handoff are preserved.
     */
    public long completeHandoff(
            Agent nextAgent, String fromAgentId, String handoffMessage) {
        ensureLoop();
        long generation = ++activityGeneration;
        ChatContext base = nextAgent.chatContext().items().isEmpty()
                ? chatContext
                : nextAgent.chatContext();
        chatContext = base;
        appendChatItem(new ChatItem.AgentHandoffItem(
                fromAgentId, nextAgent.id(), handoffMessage == null ? "" : handoffMessage));
        agent = Objects.requireNonNull(nextAgent, "nextAgent");
        handoffInProgress = false;
        return generation;
    }

    /** Sets the immediate close fence; this volatile flag may be set by the closing caller. */
    public void markClosing() {
        closing = true;
    }

    /** Marks loop-owned terminal lifecycle state before speech and engine cleanup. */
    public void markClosed() {
        ensureLoop();
        closing = true;
        started = false;
        handoffInProgress = false;
    }

    /** Publishes an actual agent-state transition on the loop. */
    public void setAgentState(AgentState next) {
        ensureLoop();
        if (state != next) {
            state = next;
            events.emit(new SessionEvent.AgentStateChanged(next));
        }
    }

    /** Publishes an actual remote-user transition on the loop. */
    public void setUserState(UserState next) {
        ensureLoop();
        if (userState != next) {
            userState = next;
            events.emit(new SessionEvent.UserStateChanged(next));
        }
    }

    /** Appends one immutable history item and emits its corresponding event on the loop. */
    public void appendChatItem(ChatItem item) {
        ensureLoop();
        chatContext = chatContext.withItem(item);
        events.emit(new SessionEvent.ConversationItemAdded(item));
    }

    @Override
    public SessionLoop loop() {
        return loop;
    }

    @Override
    public EventDispatcher events() {
        return events;
    }

    @Override
    public Agent agent() {
        return agent;
    }

    @Override
    public ChatContext chatContext() {
        return chatContext;
    }

    @Override
    public long activityGeneration() {
        ensureLoop();
        return activityGeneration;
    }

    @Override
    public boolean isCurrent(long expectedActivity, long expectedSpeech) {
        return loop.isOnLoop()
                && started
                && !closing
                && activityGeneration == expectedActivity
                && speechScheduler.speechGeneration() == expectedSpeech;
    }

    @Override
    public void transitionAgentState(
            AgentState next, long expectedActivity, long expectedSpeech) {
        if (isCurrent(expectedActivity, expectedSpeech)) {
            setAgentState(next);
        }
    }

    @Override
    public void transitionUserState(UserState next) {
        setUserState(next);
    }

    @Override
    public boolean commitUserMessage(ChatMessage message, long expectedActivity) {
        if (!loop.isOnLoop() || !started || closing || activityGeneration != expectedActivity) {
            return false;
        }
        appendChatItem(message);
        return true;
    }

    @Override
    public boolean commitAssistantMessage(
            DefaultSpeechHandle handle, SpeechRequest request, ChatMessage message) {
        DefaultSpeechHandle.State state = handle.state();
        if ((state != DefaultSpeechHandle.State.RUNNING
                && state != DefaultSpeechHandle.State.COMPLETED)
                || !isCurrent(request.activityGeneration(), handle.generation())) {
            return false;
        }
        appendChatItem(message);
        return true;
    }

    @Override
    public boolean commitInterruptedAssistantMessage(
            DefaultSpeechHandle handle, SpeechRequest request, ChatMessage message) {
        if (!handle.isInterrupted()
                || message.content().isEmpty()
                || !isCurrent(request.activityGeneration(), handle.generation())) {
            return false;
        }
        appendChatItem(message);
        return true;
    }

    @Override
    public ChatContext commitToolRequest(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            String assistantPreamble,
            List<FunctionCallItem> calls) {
        if (!loop.isOnLoop()
                || handle.isDone()
                || !isCurrent(request.activityGeneration(), handle.generation())) {
            return null;
        }
        if (assistantPreamble != null && !assistantPreamble.isBlank()) {
            appendChatItem(ChatMessage.assistant(assistantPreamble));
        }
        for (FunctionCallItem call : calls) {
            appendChatItem(call);
        }
        return chatContext;
    }

    @Override
    public ChatContext commitToolOutputs(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            List<FunctionCallOutputItem> outputs,
            List<SessionEvent.FunctionToolExecution> executions) {
        if (!loop.isOnLoop()
                || handle.isDone()
                || !isCurrent(request.activityGeneration(), handle.generation())) {
            return null;
        }
        for (FunctionCallOutputItem output : outputs) {
            appendChatItem(output);
        }
        if (!executions.isEmpty()) {
            events.emit(new SessionEvent.FunctionToolsExecuted(executions));
        }
        return chatContext;
    }

    @Override
    public java.util.concurrent.CompletableFuture<Void> interruptCurrentSpeech() {
        ensureLoop();
        java.util.concurrent.CompletableFuture<Void> interruption =
                speechScheduler.interruptCurrentAsync();
        if (state == AgentState.SPEAKING || state == AgentState.THINKING) {
            setAgentState(AgentState.LISTENING);
        }
        return interruption;
    }

    /** Prevents accidental mutation from engine execution threads or event listeners. */
    private void ensureLoop() {
        if (!loop.isOnLoop()) {
            throw new IllegalStateException("Session state must change on the session loop");
        }
    }
}
