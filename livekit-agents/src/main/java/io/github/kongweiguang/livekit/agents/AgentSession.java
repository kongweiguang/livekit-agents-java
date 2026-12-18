/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.internal.concurrent.EventDispatcher;
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionCloseCoordinator;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionCloseCoordinator.Resource;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.internal.engine.AgentHookExecutor;
import io.github.kongweiguang.livekit.agents.internal.engine.SessionRuntimeState;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechScheduler;
import io.github.kongweiguang.livekit.agents.internal.turn.SessionReplyScheduler;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnEngineSwitch;
import io.github.kongweiguang.livekit.agents.internal.turn.UserTurnHooks.HookOutcome;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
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
    private final TaskGroup tasks;
    private final TurnEngineSwitch engine;
    private final SpeechScheduler speechScheduler;
    private final SessionRuntimeState runtimeState;
    private final AgentHookExecutor hookExecutor;
    private final SessionCloseCoordinator closeCoordinator;
    private final SessionReplyScheduler replies;
    private final ConcurrentHashMap<String, Object> userdata = new ConcurrentHashMap<>();
    private final ReentrantLock handoffLock = new ReentrantLock();

    private volatile AudioInput audioInput;
    private volatile AudioOutput audioOutput;
    private volatile TextOutput textOutput;
    private volatile RoomIO roomIO;

    /** Creates an unstarted session and validates session-level EOU configuration. */
    public AgentSession(SessionOptions options) {
        this(options, null);
    }

    /** Internal deterministic-test seam; the timer type never enters the public API. */
    AgentSession(SessionOptions options, TimerScheduler timers) {
        this.options = Objects.requireNonNull(options, "options");
        if (options.turnMode() == TurnMode.EOU && options.turnDetector().isEmpty()) {
            throw new AgentConfigurationException("turnDetector is required for TurnMode.EOU");
        }
        String id = UUID.randomUUID().toString();
        String sessionName = "agent-session-" + id.substring(0, 8);
        this.loop = timers == null
                ? new SessionLoop(sessionName)
                : new SessionLoop(sessionName, timers);
        this.events = new EventDispatcher(sessionName + "-events");
        this.tasks = new TaskGroup(sessionName + "-tasks");
        this.hookExecutor = new AgentHookExecutor(this, tasks, events, userdata);
        this.engine = new TurnEngineSwitch(
                options, tasks, this, userdata, hookExecutor, this::scheduleAutomaticReply);
        this.speechScheduler = new SpeechScheduler(loop, tasks, engine);
        this.runtimeState = new SessionRuntimeState(loop, events, speechScheduler);
        this.closeCoordinator = new SessionCloseCoordinator(
                sessionName,
                loop,
                events,
                tasks,
                options.sessionCloseTimeout(),
                new CloseOwner());
        this.replies = new SessionReplyScheduler(
                loop, speechScheduler, runtimeState, events, closeCoordinator);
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
        ChatContext startContext = Exceptions.join(loop.submit(() -> {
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
                engine.select(agent);
                engine.start(runtimeState, agent, audioInput, audioOutput, textOutput);
            } catch (RuntimeException | Error failure) {
                engine.close();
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
                Exceptions.join(directRoomIO.start());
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

    /** Schedules text speech with the requested interruptibility at normal priority. */
    public SpeechHandle say(String text, boolean allowInterruptions) {
        return say(text, 0, allowInterruptions);
    }

    /** Schedules text speech and returns its unified handle after loop-side acceptance. */
    public SpeechHandle say(String text, int priority, boolean allowInterruptions) {
        Objects.requireNonNull(text, "text");
        ensureOpen();
        return replies.schedule(text, priority, allowInterruptions, null, false);
    }

    /** Schedules normal-priority interruptible speech from an external text-token stream. */
    public SpeechHandle say(AsyncStream<String> textStream) {
        return say(textStream, true);
    }

    /** Schedules streamed external text with the requested interruptibility. */
    public SpeechHandle say(AsyncStream<String> textStream, boolean allowInterruptions) {
        return say(textStream, 0, allowInterruptions);
    }

    /**
     * Schedules speech whose text arrives incrementally from an external framework stream.
     *
     * <p>Each token is forwarded directly to TTS and transcript synchronization, avoiding a
     * full-response buffer before audio production starts.
     */
    public SpeechHandle say(
            AsyncStream<String> textStream, int priority, boolean allowInterruptions) {
        Objects.requireNonNull(textStream, "textStream");
        ensureOpen();
        return replies.schedule(textStream, priority, allowInterruptions, null);
    }

    /** Replays the latest committed or pending user text through the configured reply engine. */
    public SpeechHandle generateReply() {
        ensureOpen();
        return completeReply(prepareReply(null));
    }

    /**
     * Commits supplied user text and schedules a reply. Provider-free manual sessions echo the
     * committed text; provider-backed sessions invoke the configured streaming LLM.
     */
    public SpeechHandle generateReply(String userInput) {
        Objects.requireNonNull(userInput, "userInput");
        ensureOpen();
        return completeReply(prepareReply(userInput));
    }

    /**
     * Interrupts active speech and completes after its output barrier and synchronized prefix
     * commit. LISTENING is restored immediately when no newer generation owns the state.
     */
    public CompletableFuture<Void> interrupt() {
        ensureOpen();
        return Exceptions.join(loop.submit(() -> {
            ensureOpen();
            ensureStarted();
            CompletableFuture<Void> interruption = speechScheduler.interruptCurrentAsync();
            if (runtimeState.state() == AgentState.SPEAKING
                    || runtimeState.state() == AgentState.THINKING) {
                runtimeState.setAgentState(AgentState.LISTENING);
            }
            return interruption;
        }));
    }

    /** Commits pending user input and returns the off-loop user-turn hook completion. */
    public CompletableFuture<Void> commitUserTurn() {
        ensureOpen();
        CommittedTurn turn = Exceptions.join(loop.submit(() -> {
            ensureOpen();
            ensureStarted();
            if (runtimeState.handoffInProgress()) {
                throw new IllegalStateException("Agent handoff is in progress");
            }
            return engine.commitUserTurn();
        }));
        return turn == null
                ? CompletableFuture.completedFuture(null)
                : engine.commitManualTurn(turn);
    }

    /** Drops pending user input without changing already committed immutable history. */
    public void clearUserTurn() {
        ensureOpen();
        Exceptions.join(loop.submit(() -> {
            ensureOpen();
            ensureStarted();
            engine.clearUserTurn();
            return null;
        }));
    }

    /**
     * Performs ordered off-loop onExit, agent swap, and onEnter handoff under a new activity
     * generation. Concurrent handoffs serialize; new-agent onEnter may immediately schedule speech.
     *
     * <p>Effective provider/TurnMode validation runs before any live state mutation. Active speech
     * is interrupted and drained through the output barrier before onExit, then the new
     * generation atomically replaces the agent and history marker before onEnter runs.
     */
    public CompletableFuture<Void> updateAgent(Agent nextAgent) {
        Objects.requireNonNull(nextAgent, "nextAgent");
        ensureOpen();
        handoffLock.lock();
        try {
            ensureOpen();
            ensureStarted();
            ensureStartedByConfiguration(nextAgent);
            HandoffStart handoff = Exceptions.join(loop.submit(() -> {
                ensureOpen();
                ensureStarted();
                if (runtimeState.handoffInProgress()) {
                    throw new IllegalStateException("Agent handoff is already in progress");
                }
                Agent previous = runtimeState.agent();
                ChatContext previousChat = runtimeState.chatContext();
                runtimeState.beginHandoff();
                engine.onHandoffStarted();
                CompletableFuture<Void> interruption = speechScheduler.interruptAllAsync();
                return new HandoffStart(previous, previousChat, interruption);
            }));
            Exceptions.join(handoff.interruption());
            Exceptions.join(hookExecutor.invoke(
                    handoff.previous(),
                    handoff.chatContext(),
                    handoff.previous().onExit().orElse(null),
                    "onExit"));

            HandoffCompletion completion = Exceptions.join(loop.submit(() -> {
                ensureOpen();
                long generation = runtimeState.completeHandoff(
                        nextAgent, handoff.previous().id(), "");
                engine.onAgentChanged(nextAgent, generation);
                runtimeState.setAgentState(AgentState.LISTENING);
                return new HandoffCompletion(runtimeState.chatContext(), generation);
            }));
            Exceptions.join(hookExecutor.invoke(
                    nextAgent, completion.chatContext(), nextAgent.onEnter().orElse(null), "onEnter"));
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

    /** Captures user text and hook data on the loop before any off-loop hook or reply work. */
    private ReplyPreparation prepareReply(String userInput) {
        return Exceptions.join(loop.submit(() -> {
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
            /*
             * Greetings and proactive replies in onEnter have no prior user turn; generate against
             * the current chat context (instructions/system messages) with an empty replay text.
             */
            return new ReplyPreparation(
                    latestUserText == null ? "" : latestUserText,
                    runtimeState.activityGeneration(),
                    null);
        }));
    }

    /** Waits for the user-turn hook, then schedules only if the originating agent is still current. */
    private SpeechHandle completeReply(ReplyPreparation preparation) {
        if (preparation.turn() != null
                && Exceptions.join(engine.invokeUserTurn(preparation.turn())) == HookOutcome.STOP) {
            return TurnEngineSwitch.stoppedSpeech();
        }
        return replies.schedule(
                preparation.text(), 0, true, preparation.activityGeneration(), true);
    }

    /** Delegates automatic reply acceptance after the engine switch and runtime are initialized. */
    private void scheduleAutomaticReply(CommittedTurn turn) {
        replies.scheduleAutomatic(turn);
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
        TurnDetector detector = candidate.turnDetector().orElse(options.turnDetector().orElse(null));
        if (mode == TurnMode.EOU && detector == null) {
            throw new AgentConfigurationException(
                    "turnDetector is required when an agent selects TurnMode.EOU");
        }
        if (mode == TurnMode.MANUAL) {
            return;
        }
        requireProvider(candidate.stt(), options.stt(), "stt", mode);
        /*
         * An agent that owns the model call through llmNode, or intercepts turns through the
         * user-turn hook, must not be forced to register a dummy Llm provider just to start.
         * The eventual reply path still fails cleanly if neither a provider nor node exists.
         */
        if (candidate.llmNode().isEmpty() && candidate.onUserTurnCompleted().isEmpty()) {
            requireProvider(candidate.llm(), options.llm(), "llm", mode);
        }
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

    /** Old-agent data captured before barrier drain, off-loop onExit, and the subsequent agent swap. */
    private record HandoffStart(
            Agent previous, ChatContext chatContext, CompletableFuture<Void> interruption) {
    }

    /** New activity snapshot published to the off-loop onEnter hook. */
    private record HandoffCompletion(ChatContext chatContext, long activityGeneration) {
    }

    /** Reply text, generation fence, and optional just-committed user turn. */
    private record ReplyPreparation(
            String text, long activityGeneration, CommittedTurn turn) {
    }
}
