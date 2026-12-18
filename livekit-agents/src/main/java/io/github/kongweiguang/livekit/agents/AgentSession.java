/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.internal.concurrent.EventDispatcher;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionCloseCoordinator;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionCloseCoordinator.Resource;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.engine.AgentHookExecutor;
import io.github.kongweiguang.livekit.agents.internal.engine.BasicTurnEngine;
import io.github.kongweiguang.livekit.agents.internal.engine.SessionRuntimeState;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechScheduler;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.Room;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Public session facade backed by one serial state owner and owned virtual-thread workers.
 *
 * <p>The facade sequences lifecycle operations while internal collaborators own authoritative state
 * and external hooks. Engine I/O and event listeners never run on the session loop. Supplied I/O is
 * owned and closed by a successfully started session; Room ownership remains with the caller.
 */
public final class AgentSession implements AutoCloseable {
    private final SessionOptions options;
    private final SessionLoop loop;
    private final EventDispatcher events;
    private final BasicTurnEngine engine;
    private final SpeechScheduler speechScheduler;
    private final SessionRuntimeState runtimeState;
    private final AgentHookExecutor hookExecutor;
    private final SessionCloseCoordinator closeCoordinator;
    private final ConcurrentHashMap<String, Object> userdata = new ConcurrentHashMap<>();
    private final ReentrantLock handoffLock = new ReentrantLock();

    private volatile AudioInput audioInput;
    private volatile AudioOutput audioOutput;
    private volatile TextOutput textOutput;
    private volatile RoomIO roomIO;

    /** Creates an unstarted session and validates session-level EOU configuration. */
    public AgentSession(SessionOptions options) {
        this.options = Objects.requireNonNull(options, "options");
        if (options.turnMode() == TurnMode.EOU && options.turnDetector().isEmpty()) {
            throw new AgentConfigurationException("turnDetector is required for TurnMode.EOU");
        }
        String id = UUID.randomUUID().toString();
        String sessionName = "agent-session-" + id.substring(0, 8);
        this.loop = new SessionLoop(sessionName);
        this.events = new EventDispatcher(sessionName + "-events");
        TaskGroup tasks = new TaskGroup(sessionName + "-tasks");
        this.engine = new BasicTurnEngine();
        this.speechScheduler = new SpeechScheduler(loop, tasks, engine);
        this.runtimeState = new SessionRuntimeState(loop, events, speechScheduler);
        this.hookExecutor = new AgentHookExecutor(this, tasks, events, userdata);
        this.closeCoordinator = new SessionCloseCoordinator(
                sessionName,
                loop,
                events,
                tasks,
                options.sessionCloseTimeout(),
                new CloseOwner());
    }

    /** Starts Direct Room I/O with default participant, audio, text, and disconnect options. */
    public CompletableFuture<Void> start(Agent agent, Room room) {
        return start(agent, room, RoomOptions.defaults());
    }

    /**
     * Starts a session over caller-owned Room I/O. RoomIO starts after the runtime accepts the
     * agent but before onEnter, so chat and state hooks are live before user code schedules work.
     */
    public CompletableFuture<Void> start(Agent agent, Room room, RoomOptions roomOptions) {
        Objects.requireNonNull(agent, "agent");
        Objects.requireNonNull(room, "room");
        Objects.requireNonNull(roomOptions, "roomOptions");
        ensureOpen();
        ensureStartedByConfiguration(agent);
        RoomIO directRoomIO = new RoomIO(this, room, roomOptions, this::reportError);
        try {
            CompletableFuture<Void> result = startInternal(
                    agent,
                    directRoomIO.audioInput(),
                    directRoomIO.audioOutput(),
                    directRoomIO.textOutput(),
                    directRoomIO);
            result.whenComplete((ignored, failure) -> {
                if (failure != null) {
                    directRoomIO.close();
                }
            });
            return result;
        } catch (RuntimeException | Error failure) {
            directRoomIO.close();
            throw failure;
        }
    }

    /**
     * Starts a session over nullable supplied I/O and returns after the off-loop onEnter hook.
     * Null I/O supports headless and text-only operation.
     */
    public CompletableFuture<Void> start(
            Agent agent, AudioInput audioInput, AudioOutput audioOutput, TextOutput textOutput) {
        return startInternal(agent, audioInput, audioOutput, textOutput, null);
    }

    /** Shares the runtime linearization point between supplied-I/O and Direct Room startup. */
    private CompletableFuture<Void> startInternal(
            Agent agent,
            AudioInput audioInput,
            AudioOutput audioOutput,
            TextOutput textOutput,
            RoomIO directRoomIO) {
        Objects.requireNonNull(agent, "agent");
        ensureOpen();
        ensureStartedByConfiguration(agent);
        ChatContext startContext = join(loop.submit(() -> {
            ensureOpen();
            if (runtimeState.started()) {
                throw new IllegalStateException("Session is already started");
            }
            runtimeState.start(agent);
            this.audioInput = audioInput;
            this.audioOutput = audioOutput;
            this.textOutput = textOutput;
            this.roomIO = directRoomIO;
            try {
                engine.start(runtimeState, agent, audioInput, audioOutput, textOutput);
            } catch (RuntimeException | Error failure) {
                runtimeState.resetStart();
                this.audioInput = null;
                this.audioOutput = null;
                this.textOutput = null;
                this.roomIO = null;
                throw failure;
            }
            runtimeState.setAgentState(AgentState.LISTENING);
            return runtimeState.chatContext();
        }));
        if (directRoomIO != null) {
            try {
                join(directRoomIO.start());
            } catch (RuntimeException | Error failure) {
                close();
                throw failure;
            }
        }
        return hookExecutor.invoke(
                agent, startContext, agent.onEnter().orElse(null), "onEnter");
    }

    /** Schedules normal-priority interruptible speech. */
    public SpeechHandle say(String text) {
        return say(text, 0, true);
    }

    /** Schedules text speech and returns its unified handle after loop-side acceptance. */
    public SpeechHandle say(String text, int priority, boolean allowInterruptions) {
        Objects.requireNonNull(text, "text");
        ensureOpen();
        return scheduleSpeech(text, priority, allowInterruptions, null);
    }

    /** Replays the latest committed or pending user text through the deterministic Phase 1 engine. */
    public SpeechHandle generateReply() {
        ensureOpen();
        return completeReply(prepareReply(null));
    }

    /**
     * Commits supplied user text and schedules its deterministic Phase 1 text reply.
     *
     * <p>The echo behavior is intentional runtime scaffolding; provider-generated replies replace
     * it in Phase 3 without changing this handle lifecycle.
     */
    public SpeechHandle generateReply(String userInput) {
        Objects.requireNonNull(userInput, "userInput");
        ensureOpen();
        return completeReply(prepareReply(userInput));
    }

    /** Interrupts active speech and immediately restores LISTENING when no newer generation owns it. */
    public CompletableFuture<Void> interrupt() {
        ensureOpen();
        join(loop.submit(() -> {
            ensureOpen();
            ensureStarted();
            speechScheduler.interruptCurrent();
            if (runtimeState.state() == AgentState.SPEAKING) {
                runtimeState.setAgentState(AgentState.LISTENING);
            }
            return null;
        }));
        return CompletableFuture.completedFuture(null);
    }

    /** Commits pending user input and returns the off-loop user-turn hook completion. */
    public CompletableFuture<Void> commitUserTurn() {
        ensureOpen();
        CommittedTurn turn = join(loop.submit(() -> {
            ensureOpen();
            ensureStarted();
            if (runtimeState.handoffInProgress()) {
                throw new IllegalStateException("Agent handoff is in progress");
            }
            return engine.commitUserTurn();
        }));
        return turn == null
                ? CompletableFuture.completedFuture(null)
                : hookExecutor.invokeUserTurn(turn);
    }

    /** Drops pending user input without changing already committed immutable history. */
    public void clearUserTurn() {
        ensureOpen();
        join(loop.submit(() -> {
            ensureOpen();
            ensureStarted();
            engine.clearUserTurn();
            return null;
        }));
    }

    /**
     * Performs ordered off-loop onExit, agent swap, and onEnter handoff under a new activity
     * generation. Concurrent handoffs serialize; new-agent onEnter may immediately schedule speech.
     */
    public CompletableFuture<Void> updateAgent(Agent nextAgent) {
        Objects.requireNonNull(nextAgent, "nextAgent");
        ensureOpen();
        handoffLock.lock();
        try {
            ensureOpen();
            ensureStarted();
            ensureStartedByConfiguration(nextAgent);
            HandoffStart handoff = join(loop.submit(() -> {
                ensureOpen();
                ensureStarted();
                if (runtimeState.handoffInProgress()) {
                    throw new IllegalStateException("Agent handoff is already in progress");
                }
                long generation = runtimeState.beginHandoff();
                speechScheduler.interruptAll();
                return new HandoffStart(
                        runtimeState.agent(), runtimeState.chatContext(), generation);
            }));
            join(hookExecutor.invoke(
                    handoff.previous(),
                    handoff.chatContext(),
                    handoff.previous().onExit().orElse(null),
                    "onExit"));

            ChatContext enterContext = join(loop.submit(() -> {
                ensureOpen();
                runtimeState.completeHandoff(nextAgent);
                engine.onAgentChanged(nextAgent, handoff.activityGeneration());
                runtimeState.setAgentState(AgentState.LISTENING);
                return runtimeState.chatContext();
            }));
            join(hookExecutor.invoke(
                    nextAgent, enterContext, nextAgent.onEnter().orElse(null), "onEnter"));
            return CompletableFuture.completedFuture(null);
        } finally {
            handoffLock.unlock();
        }
    }

    /** Registers an off-loop event consumer; the registration removes only that consumer. */
    public CancellationToken.Registration onEvent(Consumer<SessionEvent> listener) {
        Objects.requireNonNull(listener, "listener");
        ensureOpen();
        return events.onEvent(listener);
    }

    /** Returns the latest volatile agent state snapshot. */
    public AgentState state() {
        return runtimeState.state();
    }

    /** Returns the latest volatile remote-user state snapshot. */
    public UserState userState() {
        return runtimeState.userState();
    }

    /** Returns an immutable history snapshot safe to retain across threads. */
    public ChatContext chatContext() {
        return runtimeState.chatContext();
    }

    /** Returns the explicitly mutable, thread-safe session userdata map; null values are unsupported. */
    public Map<String, Object> userdata() {
        return userdata;
    }

    /** Completes after task drainage and I/O closure; SessionClosed is emitted once during finalization. */
    public CompletableFuture<Void> closed() {
        return closeCoordinator.closed();
    }

    /**
     * Idempotently closes the session and bounds cooperative task drainage by sessionCloseTimeout.
     *
     * <p>Calls from the loop or an owned task use a separate close coordinator to avoid self-wait.
     * Concurrent external callers wait on the same closed future rather than running cleanup twice.
     */
    @Override
    public void close() {
        closeCoordinator.close();
    }

    /** Schedules speech under the current activity or rejects a reply fenced to an older agent. */
    private SpeechHandle scheduleSpeech(
            String text, int priority, boolean allowInterruptions, Long expectedActivityGeneration) {
        return join(loop.submit(() -> {
            ensureOpen();
            ensureStarted();
            if (runtimeState.handoffInProgress()) {
                throw new IllegalStateException("Agent handoff is in progress");
            }
            if (expectedActivityGeneration != null
                    && expectedActivityGeneration.longValue() != runtimeState.activityGeneration()) {
                throw new IllegalStateException("Agent changed before the reply could start");
            }
            DefaultSpeechHandle handle = speechScheduler.schedule(new SpeechRequest(
                    text,
                    priority,
                    allowInterruptions,
                    runtimeState.activityGeneration()));
            events.emit(new SessionEvent.SpeechCreated(handle));
            return handle;
        }));
    }

    /** Captures user text and hook data on the loop before any off-loop hook or reply work. */
    private ReplyPreparation prepareReply(String userInput) {
        return join(loop.submit(() -> {
            ensureOpen();
            ensureStarted();
            if (runtimeState.handoffInProgress()) {
                throw new IllegalStateException("Agent handoff is in progress");
            }
            if (userInput != null) {
                engine.onUserTextInput(userInput);
            }
            CommittedTurn turn = engine.commitUserTurn();
            if (turn != null) {
                return new ReplyPreparation(
                        turn.message().content(), turn.activityGeneration(), turn);
            }
            String latestUserText = latestUserText();
            if (latestUserText == null) {
                throw new IllegalStateException("No user input is available for reply generation");
            }
            return new ReplyPreparation(
                    latestUserText, runtimeState.activityGeneration(), null);
        }));
    }

    /** Waits for the user-turn hook, then schedules only if the originating agent is still current. */
    private SpeechHandle completeReply(ReplyPreparation preparation) {
        if (preparation.turn() != null) {
            join(hookExecutor.invokeUserTurn(preparation.turn()));
        }
        return scheduleSpeech(
                preparation.text(), 0, true, preparation.activityGeneration());
    }

    /** Finds the most recent committed user message without modifying the immutable snapshot. */
    private String latestUserText() {
        ChatContext snapshot = runtimeState.chatContext();
        for (int i = snapshot.items().size() - 1; i >= 0; i--) {
            ChatItem item = snapshot.items().get(i);
            if (item instanceof ChatMessage message && message.role() == ChatRole.USER) {
                return message.content();
            }
        }
        return null;
    }

    /** Marks loop-owned shutdown state and interrupts all accepted speech before task drainage. */
    private void closeOnLoop() {
        runtimeState.markClosed();
        speechScheduler.close();
        engine.close();
        runtimeState.setUserState(UserState.AWAY);
        runtimeState.setAgentState(AgentState.CLOSED);
    }

    /** Validates effective provider overrides and EOU requirements for the selected turn mode. */
    private void ensureStartedByConfiguration(Agent candidate) {
        TurnMode mode = candidate.turnMode().orElse(options.turnMode());
        if (mode == TurnMode.EOU && options.turnDetector().isEmpty()) {
            throw new AgentConfigurationException(
                    "turnDetector is required when an agent selects TurnMode.EOU");
        }
        if (mode == TurnMode.MANUAL) {
            return;
        }
        requireProvider(candidate.stt(), options.stt(), "stt", mode);
        requireProvider(candidate.llm(), options.llm(), "llm", mode);
        requireProvider(candidate.tts(), options.tts(), "tts", mode);
        if (mode == TurnMode.VAD || mode == TurnMode.EOU) {
            requireProvider(candidate.vad(), options.vad(), "vad", mode);
        }
    }

    /** Accepts either an agent override or a session provider, never requiring both. */
    private static void requireProvider(
            Optional<?> override, Optional<?> session, String name, TurnMode mode) {
        if (override.isEmpty() && session.isEmpty()) {
            throw new AgentConfigurationException(name + " is required for TurnMode." + mode);
        }
    }

    /** Rejects new public work as soon as the close CAS wins. */
    private void ensureOpen() {
        if (closeCoordinator.isClosing()) {
            throw new IllegalStateException("Session is closed");
        }
    }

    /** Rejects runtime operations before the successful start linearization point. */
    private void ensureStarted() {
        if (!runtimeState.started()) {
            throw new IllegalStateException("Session is not started");
        }
    }

    /** Emits hook and resource failures without allowing them to corrupt control flow. */
    private void reportError(Throwable failure) {
        events.emit(new SessionEvent.ErrorOccurred(failure));
    }

    /** Waits for loop/hook results while preserving the original runtime failure type. */
    private static <T> T join(CompletableFuture<T> future) {
        try {
            return future.join();
        } catch (CompletionException failure) {
            throw propagate(failure.getCause());
        }
    }

    /** Unwraps completion wrappers without hiding Errors or checked provider causes. */
    private static RuntimeException propagate(Throwable failure) {
        if (failure instanceof RuntimeException runtime) {
            return runtime;
        }
        if (failure instanceof Error error) {
            throw error;
        }
        return new IllegalStateException(failure);
    }

    /** Supplies loop callbacks and a fresh nullable-I/O snapshot to the close coordinator. */
    private final class CloseOwner implements SessionCloseCoordinator.Owner {
        @Override
        public void markClosing() {
            runtimeState.markClosing();
        }

        @Override
        public void closeOnLoop() {
            AgentSession.this.closeOnLoop();
        }

        @Override
        public List<Resource> resources() {
            RoomIO currentRoomIO = roomIO;
            if (currentRoomIO != null) {
                return List.of(new Resource("roomIO", currentRoomIO));
            }
            return List.of(
                    new Resource("audioInput", audioInput),
                    new Resource("audioOutput", audioOutput),
                    new Resource("textOutput", textOutput));
        }

        @Override
        public void reportError(Throwable failure) {
            AgentSession.this.reportError(failure);
        }
    }

    /** Old-agent data captured before off-loop onExit and the subsequent agent swap. */
    private record HandoffStart(
            Agent previous, ChatContext chatContext, long activityGeneration) {
    }

    /** Reply text, generation fence, and optional just-committed user turn. */
    private record ReplyPreparation(
            String text, long activityGeneration, CommittedTurn turn) {
    }
}
