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
import io.github.kongweiguang.livekit.agents.internal.engine.PipelineEngine;
import io.github.kongweiguang.livekit.agents.internal.engine.SessionRuntimeState;
import io.github.kongweiguang.livekit.agents.internal.engine.SessionRuntimeState.HandoffSnapshot;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechScheduler;
import io.github.kongweiguang.livekit.agents.internal.turn.PreemptiveGeneration.SpeculativeMatch;
import io.github.kongweiguang.livekit.agents.internal.turn.SessionReplyScheduler;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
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
    private final PipelineEngine engine;
    private final SpeechScheduler speechScheduler;
    private final SessionRuntimeState runtimeState;
    private final AgentHookExecutor hookExecutor;
    private final SessionCloseCoordinator closeCoordinator;
    private final SessionReplyScheduler replies;
    private final ConcurrentHashMap<String, Object> userdata = new ConcurrentHashMap<>();
    private final ReentrantLock handoffQueueLock = new ReentrantLock();
    private CompletableFuture<Void> handoffQueue = CompletableFuture.completedFuture(null);

    private volatile AudioInput audioInput;
    private volatile AudioOutput audioOutput;
    private volatile TextOutput textOutput;
    private volatile RoomIO roomIO;

    /** Creates an unstarted session and validates session-level EOT configuration. */
    public AgentSession(SessionOptions options) {
        this(options, null);
    }

    /** Internal deterministic-test seam; the timer type never enters the public API. */
    AgentSession(SessionOptions options, TimerScheduler timers) {
        this.options = Objects.requireNonNull(options, "options");
        if (options.turnHandling().turnMode() == TurnMode.EOT
                && options.turnHandling().turnDetector().isEmpty()) {
            throw new AgentConfigurationException("turnDetector is required for TurnMode.EOT");
        }
        String id = UUID.randomUUID().toString();
        String sessionName = "agent-session-" + id.substring(0, 8);
        this.loop = timers == null
                ? new SessionLoop(sessionName)
                : new SessionLoop(sessionName, timers);
        this.events = new EventDispatcher(sessionName + "-events");
        this.tasks = new TaskGroup(sessionName + "-tasks");
        this.hookExecutor = new AgentHookExecutor(this, tasks, events, userdata);
        this.engine = new PipelineEngine(
                options, tasks, this, userdata, hookExecutor, this::scheduleAutomaticReply);
        this.speechScheduler = new SpeechScheduler(
                loop, tasks, engine, engine::currentOutputEpoch);
        this.engine.setOutputBarrierRecovery(speechScheduler::recoverOutputBarrier);
        this.runtimeState = new SessionRuntimeState(
                loop, events, speechScheduler, this::triggerFatalClose);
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
                engine.setSyncTranscription(
                        directRoomIO == null || directRoomIO.syncTranscription());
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

    /**
     * Commits pending user input into immutable history and returns the off-loop user-turn hook
     * completion. Unlike {@link #generateReply(String)}, this does not implicitly schedule a reply.
     */
    public CompletableFuture<Void> commitUserTurn() {
        ensureOpen();
        AgentHookExecutor.UserTurnReservation reservation = Exceptions.join(loop.submit(() -> {
            ensureOpen();
            ensureStarted();
            if (runtimeState.handoffInProgress()) {
                throw new IllegalStateException("Agent handoff is in progress");
            }
            CommittedTurn turn = engine.commitUserTurn();
            return turn == null ? null : engine.reserveUserTurn(turn);
        }));
        if (reservation == null) {
            return CompletableFuture.completedFuture(null);
        }
        return engine.invokeUserTurn(reservation).thenApply(ignored -> null);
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

    /** Synchronizes with loop callbacks already queued for this session. */
    void awaitLoopBarrier() {
        ensureOpen();
        Exceptions.join(loop.submit(() -> null));
    }

    /**
     * Performs ordered off-loop onExit, agent swap, and onEnter handoff under a new activity
     * generation. State transitions serialize through an async queue without holding a lock across
     * blocking hooks, so onEnter may immediately request a nested handoff without deadlocking.
     *
     * <p>Effective provider/TurnMode validation runs before any live state mutation. Active speech
     * is interrupted and drained through the output barrier before onExit, then the new generation
     * atomically replaces the agent and history marker before onEnter runs. Any failing stage
     * resets the handoff fence so a failed transition can never permanently brick the session.
     */
    public CompletableFuture<Void> updateAgent(Agent nextAgent) {
        Objects.requireNonNull(nextAgent, "nextAgent");
        ensureOpen();
        ensureStarted();
        ensureStartedByConfiguration(nextAgent);
        if (hookExecutor.isRunningExitHook()) {
            throw new IllegalStateException("Agent handoff is already in progress");
        }
        CompletableFuture<HandoffResult> committed = enqueueHandoffCommit(nextAgent);
        CompletableFuture<Void> result = new CompletableFuture<>();
        committed.whenComplete((handoff, commitFailure) -> {
            if (commitFailure != null) {
                completeHandoffFailure(result, Exceptions.unwrap(commitFailure));
                return;
            }
            CompletableFuture<Void> enter;
            try {
                enter = hookExecutor.invokeOrFail(
                        nextAgent,
                        handoff.chatContext(),
                        nextAgent.onEnter().orElse(null),
                        "onEnter");
            } catch (Throwable failure) {
                enter = CompletableFuture.failedFuture(failure);
            }
            enter.whenComplete((ignored, enterFailure) -> {
                if (enterFailure == null) {
                    result.complete(null);
                    return;
                }
                Throwable cause = Exceptions.unwrap(enterFailure);
                try {
                    rollbackAfterEnterFailure(handoff, nextAgent);
                } catch (Throwable rollbackFailure) {
                    cause.addSuppressed(Exceptions.unwrap(rollbackFailure));
                }
                completeHandoffFailure(result, cause);
            });
        });
        return result;
    }

    /**
     * Maps failures caused by concurrent close to cancellation so callers racing close observe a
     * cancellation instead of a wrapped internal closed-state exception; real hook/provider
     * failures keep their original cause for diagnosis.
     */
    private void completeHandoffFailure(CompletableFuture<Void> result, Throwable cause) {
        if (closeCoordinator.isClosing()) {
            result.completeExceptionally(new java.util.concurrent.CancellationException(
                    "Agent handoff cancelled because session is closing"));
            return;
        }
        result.completeExceptionally(cause);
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

    /**
     * Captures user text and hook data on the loop before any off-loop hook or reply work.
     *
     * <p>When invoked reentrantly from inside {@code onUserTurnCompleted}, commits the turn and
     * schedules the reply directly without recursively re-invoking {@code onUserTurnCompleted} so
     * callers can safely await the returned handle without deadlocking or recursing infinitely
     * (P1-J).
     */
    private ReplyPreparation prepareReply(String userInput) {
        boolean reentrantUserTurnHook = hookExecutor.isRunningUserTurnHook();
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
                if (reentrantUserTurnHook) {
                    return new ReplyPreparation(
                            turn.message().content(), turn.activityGeneration(), null);
                }
                // P0-09: Reserve hook slot atomically on the loop to preserve commit order.
                AgentHookExecutor.UserTurnReservation reservation = engine.reserveUserTurn(turn);
                return new ReplyPreparation(
                        turn.message().content(), turn.activityGeneration(), reservation);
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

    /**
     * Waits for the user-turn hook and schedules the reply, or returns a non-blocking deferred
     * handle when called reentrantly from inside {@code onUserTurnCompleted} (P0-09).
     */
    private SpeechHandle completeReply(ReplyPreparation preparation) {
        AgentHookExecutor.UserTurnReservation reservation = preparation.reservation();
        if (reservation == null) {
            return replies.schedule(
                    preparation.text(), 0, true, preparation.activityGeneration(), true);
        }
        CompletableFuture<AgentHookExecutor.HookOutcome> hookFuture =
                engine.invokeUserTurn(reservation);
        if (hookExecutor.isRunningUserTurnHook()) {
            return scheduleDeferredReply(preparation, hookFuture);
        }
        if (Exceptions.join(hookFuture) == AgentHookExecutor.HookOutcome.STOP) {
            return stoppedSpeech();
        }
        return replies.schedule(
                preparation.text(), 0, true, preparation.activityGeneration(), true);
    }

    /**
     * Schedules a reentrant reply off the currently executing user-turn hook thread so callers
     * never deadlock waiting for a hook slot queued behind themselves (P0-09).
     */
    private SpeechHandle scheduleDeferredReply(
            ReplyPreparation preparation,
            CompletableFuture<AgentHookExecutor.HookOutcome> hookFuture) {
        String id = "speech-deferred-" + UUID.randomUUID();
        CompletableFuture<Void> done = new CompletableFuture<>();
        CompletableFuture<Void> playout = new CompletableFuture<>();
        java.util.concurrent.atomic.AtomicBoolean interrupted =
                new java.util.concurrent.atomic.AtomicBoolean();
        java.util.concurrent.atomic.AtomicReference<SpeechHandle> delegateRef =
                new java.util.concurrent.atomic.AtomicReference<>();
        java.util.concurrent.atomic.AtomicReference<Throwable> errorRef =
                new java.util.concurrent.atomic.AtomicReference<>();
        hookFuture.whenComplete((outcome, failure) -> {
            if (failure != null) {
                Throwable cause = Exceptions.unwrap(failure);
                errorRef.set(cause);
                done.completeExceptionally(cause);
                playout.completeExceptionally(cause);
                return;
            }
            if (interrupted.get()
                    || outcome == AgentHookExecutor.HookOutcome.STOP
                    || closeCoordinator.isClosing()) {
                interrupted.set(true);
                done.complete(null);
                playout.complete(null);
                return;
            }
            try {
                SpeechHandle scheduled = replies.schedule(
                        preparation.text(), 0, true, preparation.activityGeneration(), true);
                delegateRef.set(scheduled);
                if (interrupted.get()) {
                    scheduled.interrupt();
                }
                scheduled.awaitDone().whenComplete((ignored, doneFailure) -> {
                    if (doneFailure != null) {
                        Throwable cause = Exceptions.unwrap(doneFailure);
                        errorRef.set(cause);
                        done.completeExceptionally(cause);
                    } else {
                        done.complete(null);
                    }
                });
                scheduled.awaitPlayout().whenComplete((ignored, playoutFailure) -> {
                    if (playoutFailure != null) {
                        Throwable cause = Exceptions.unwrap(playoutFailure);
                        errorRef.set(cause);
                        playout.completeExceptionally(cause);
                    } else {
                        playout.complete(null);
                    }
                });
            } catch (Throwable schedulingFailure) {
                Throwable cause = Exceptions.unwrap(schedulingFailure);
                errorRef.set(cause);
                done.completeExceptionally(cause);
                playout.completeExceptionally(cause);
            }
        });
        return new SpeechHandle() {
            @Override
            public String id() {
                SpeechHandle delegate = delegateRef.get();
                return delegate == null ? id : delegate.id();
            }

            @Override
            public int priority() {
                return 0;
            }

            @Override
            public boolean allowInterruptions() {
                return true;
            }

            @Override
            public boolean isScheduled() {
                SpeechHandle delegate = delegateRef.get();
                return delegate == null ? !done.isDone() : delegate.isScheduled();
            }

            @Override
            public boolean isInterrupted() {
                SpeechHandle delegate = delegateRef.get();
                return interrupted.get() || (delegate != null && delegate.isInterrupted());
            }

            @Override
            public boolean isDone() {
                return done.isDone();
            }

            @Override
            public Optional<Throwable> error() {
                SpeechHandle delegate = delegateRef.get();
                return delegate != null ? delegate.error() : Optional.ofNullable(errorRef.get());
            }

            @Override
            public boolean interrupt() {
                boolean first = interrupted.compareAndSet(false, true);
                SpeechHandle delegate = delegateRef.get();
                if (delegate != null) {
                    return delegate.interrupt();
                }
                return first;
            }

            @Override
            public CompletableFuture<Void> awaitDone() {
                return done;
            }

            @Override
            public CompletableFuture<Void> awaitPlayout() {
                return playout;
            }
        };
    }

    /** Delegates automatic reply acceptance after the engine switch and runtime are initialized. */
    private void scheduleAutomaticReply(
            CommittedTurn turn, SpeculativeMatch speculativeMatch) {
        replies.scheduleAutomatic(turn, speculativeMatch);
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

    /** Validates effective provider overrides and EOT requirements for the selected turn mode. */
    private void ensureStartedByConfiguration(Agent candidate) {
        var handling = candidate.turnHandling().orElse(options.turnHandling());
        Vad effectiveVad = candidate.vad().or(options::vad).orElse(null);
        Stt effectiveStt = candidate.stt().or(options::stt).orElse(null);
        TurnDetector detector = handling.turnDetector().orElse(null);
        TurnMode mode = io.github.kongweiguang.livekit.agents.internal.turn.ProviderSet.resolveTurnMode(
                handling.turnMode(), detector, effectiveVad, effectiveStt);
        if (mode == TurnMode.EOT && detector == null) {
            throw new AgentConfigurationException(
                    "turnDetector is required when an agent selects TurnMode.EOT");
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
        if (mode == TurnMode.VAD || mode == TurnMode.EOT) {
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

    /** Terminates the session asynchronously off the loop after an unrecoverable output error (P0-01). */
    private void triggerFatalClose(Throwable cause) {
        Thread.ofVirtual().name("agent-fatal-close").start(this::close);
    }

    /** Enqueues one commit-phase handoff behind the previous commit without blocking a lock. */
    private CompletableFuture<HandoffResult> enqueueHandoffCommit(Agent nextAgent) {
        CompletableFuture<HandoffResult> result = new CompletableFuture<>();
        CompletableFuture<Void> previous;
        handoffQueueLock.lock();
        try {
            previous = handoffQueue;
            handoffQueue = result.handle((ignored, failure) -> null);
        } finally {
            handoffQueueLock.unlock();
        }
        previous.whenComplete((ignored, failure) -> {
            if (closeCoordinator.isClosing()) {
                result.completeExceptionally(new IllegalStateException("Session is closed"));
                return;
            }
            Thread.ofVirtual().name("agent-handoff").start(() -> {
                try {
                    result.complete(runHandoffCommit(nextAgent));
                } catch (Throwable commitFailure) {
                    result.completeExceptionally(Exceptions.unwrap(commitFailure));
                }
            });
        });
        return result;
    }

    /**
     * Runs the serialized commit phase: fence, barrier drain, fresh post-interrupt baseline (B24),
     * onExit, and engine/state swap.
     */
    private HandoffResult runHandoffCommit(Agent nextAgent) {
        HandoffStart start = Exceptions.join(loop.submit(() -> beginHandoff(nextAgent)));
        try {
            Exceptions.join(start.interruption());
        } catch (Throwable failure) {
            rollbackBeforeSwap(start);
            throw Exceptions.propagate(failure);
        }
        // B24: Capture the rollback baseline after active speech interruption commits its played
        // prefix and transitions away from stale SPEAKING/THINKING state.
        HandoffSnapshot baseline = Exceptions.join(loop.submit(runtimeState::snapshotForHandoff));
        HandoffStart baselinedStart = new HandoffStart(baseline, start.interruption());
        try {
            Agent previous = baseline.agent();
            Exceptions.join(hookExecutor.invokeOrFail(
                    previous,
                    baseline.chatContext(),
                    previous.onExit().orElse(null),
                    "onExit"));
        } catch (Throwable failure) {
            rollbackBeforeSwap(baselinedStart);
            throw Exceptions.propagate(failure);
        }
        try {
            HandoffCommit committed = Exceptions.join(
                    loop.submit(() -> commitHandoffSwap(nextAgent, baselinedStart)));
            return new HandoffResult(
                    baseline,
                    committed.chatContext(),
                    committed.activityGeneration());
        } catch (Throwable failure) {
            rollbackFailedSwap(baselinedStart, nextAgent);
            throw Exceptions.propagate(failure);
        }
    }

    /** Starts the handoff fence and captures the snapshot needed for any later rollback. */
    private HandoffStart beginHandoff(Agent nextAgent) {
        ensureOpen();
        ensureStarted();
        if (runtimeState.handoffInProgress()) {
            throw new IllegalStateException("Agent handoff is already in progress");
        }
        HandoffSnapshot snapshot = runtimeState.snapshotForHandoff();
        runtimeState.beginHandoff();
        try {
            engine.onHandoffStarted();
            CompletableFuture<Void> interruption = speechScheduler.interruptAllAsync();
            return new HandoffStart(snapshot, interruption);
        } catch (Throwable failure) {
            runtimeState.abortHandoff();
            engine.onHandoffAborted();
            throw failure;
        }
    }

    /** Rebinds the engine under the precomputed generation before publishing new history state. */
    private HandoffCommit commitHandoffSwap(Agent nextAgent, HandoffStart start) {
        ensureOpen();
        ensureStarted();
        long nextGeneration = runtimeState.nextActivityGeneration();
        engine.onAgentChanged(nextAgent, nextGeneration);
        hookExecutor.invalidateGeneration(start.snapshot().activityGeneration());
        long committed = runtimeState.completeHandoff(
                nextAgent, start.snapshot().agent().id(), "", nextGeneration);
        runtimeState.setAgentState(AgentState.LISTENING);
        return new HandoffCommit(runtimeState.chatContext(), committed);
    }

    /** Clears the fence when failure happened before the swap became authoritative. */
    private void rollbackBeforeSwap(HandoffStart start) {
        try {
            Exceptions.join(loop.submit(() -> {
                runtimeState.abortHandoff();
                engine.onHandoffAborted();
                return null;
            }));
        } catch (Throwable failure) {
            runtimeState.abortHandoff();
            engine.onHandoffAborted();
        }
    }

    /** Restores the post-interrupt baseline under a new monotonic generation when swap fails (B25). */
    private void rollbackFailedSwap(HandoffStart start, Agent nextAgent) {
        try {
            Exceptions.join(loop.submit(() -> {
                HandoffSnapshot snapshot = start.snapshot();
                if (runtimeState.matchesHandoff(nextAgent, snapshot.activityGeneration() + 1)) {
                    runtimeState.restoreHandoffSnapshot(snapshot);
                    long restoredGeneration = runtimeState.activityGeneration();
                    try {
                        engine.onAgentChanged(snapshot.agent(), restoredGeneration);
                    } catch (Throwable ignored) {
                        // The engine's own transactional rollback keeps the previous provider binding.
                    }
                }
                runtimeState.abortHandoff();
                engine.onHandoffAborted();
                return null;
            }));
        } catch (Throwable failure) {
            runtimeState.abortHandoff();
            engine.onHandoffAborted();
        }
    }

    /**
     * Rolls back a committed handoff when onEnter fails using a newly incremented monotonic
     * activity generation (B25), only while no newer handoff owns the session.
     */
    private void rollbackAfterEnterFailure(HandoffResult handoff, Agent nextAgent) {
        try {
            CompletableFuture<Void> interruption = Exceptions.join(loop.submit(() -> {
                if (closeCoordinator.isClosing()) {
                    return CompletableFuture.<Void>completedFuture(null);
                }
                if (!runtimeState.matchesHandoff(nextAgent, handoff.generation())) {
                    return CompletableFuture.<Void>completedFuture(null);
                }
                // P1-I: Invalidate queued hooks for the failed agent before interrupting or rollback.
                hookExecutor.invalidateGeneration(handoff.generation());
                return speechScheduler.interruptAllAsync();
            }));
            Exceptions.join(interruption);
        } catch (Throwable ignored) {
            // Rollback below still restores the fence and best-effort state.
        }
        try {
            Exceptions.join(loop.submit(() -> {
                if (runtimeState.matchesHandoff(nextAgent, handoff.generation())) {
                    hookExecutor.invalidateGeneration(handoff.generation());
                    runtimeState.restoreHandoffSnapshot(handoff.snapshot());
                    long restoredGeneration = runtimeState.activityGeneration();
                    try {
                        engine.onAgentChanged(handoff.snapshot().agent(), restoredGeneration);
                    } catch (Throwable ignored) {
                        // Keep the previous binding supplied by the engine's transaction.
                    }
                    runtimeState.abortHandoff();
                    engine.onHandoffAborted();
                }
                return null;
            }));
        } catch (Throwable failure) {
            runtimeState.abortHandoff();
            engine.onHandoffAborted();
        }
    }

    /** Creates a terminal handle representing a reply explicitly suppressed by its hook. */
    private static DefaultSpeechHandle stoppedSpeech() {
        DefaultSpeechHandle handle = new DefaultSpeechHandle(
                "speech-stopped-" + UUID.randomUUID(), 0, true);
        handle.accept();
        handle.authorize();
        handle.markRunning();
        handle.interrupt();
        handle.completePlayout();
        return handle;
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

    /** Snapshot captured at handoff start for both rollback and onExit hook execution. */
    private record HandoffStart(
            HandoffSnapshot snapshot, CompletableFuture<Void> interruption) {
    }

    /** New activity snapshot published to the off-loop onEnter hook. */
    private record HandoffResult(
            HandoffSnapshot snapshot,
            ChatContext chatContext,
            long generation) {
    }

    /** Loop-side result of the committed agent/history swap. */
    private record HandoffCommit(ChatContext chatContext, long activityGeneration) {
    }

    /** Reply text, generation fence, and optional loop-reserved user-turn hook slot. */
    private record ReplyPreparation(
            String text,
            long activityGeneration,
            AgentHookExecutor.UserTurnReservation reservation) {
    }
}
