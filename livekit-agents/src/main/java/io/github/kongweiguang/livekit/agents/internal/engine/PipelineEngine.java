/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.engine;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.internal.engine.AgentHookExecutor.HookOutcome;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.internal.turn.InputPump;
import io.github.kongweiguang.livekit.agents.internal.turn.ProviderSet;
import io.github.kongweiguang.livekit.agents.internal.turn.SpeechResults;
import io.github.kongweiguang.livekit.agents.internal.turn.SpeechRun;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController;
import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptSynchronizer.SynchronizationResult;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Single streaming/manual voice engine coordinating loop-confined turns and bounded virtual-thread
 * data workers.
 *
 * <p>Provider calls and external hooks never run on the session loop. History and state results
 * return to that loop and are fenced by activity and speech generations before becoming visible.
 * Provider-free manual sessions use the same engine and resolve their echo fallback inside {@link
 * SpeechRun}, so a later handoff can upgrade the same live session to a full provider pipeline.
 */
public final class PipelineEngine implements TurnEngine {
    private static final Logger LOGGER = LoggerFactory.getLogger(PipelineEngine.class);
    /*
     * Handoff markers stored in speechRuns alongside SpeechRun values. NO_RUN records an
     * interrupt that arrived before executeSpeech registered its run; INTERRUPTING records a run
     * claimed by interruptActiveSpeech so executeSpeech cannot remove the slot out from under the
     * output barrier.
     */
    private static final Object NO_RUN = new Object();
    private static final Object INTERRUPTING = new Object();

    private final SessionOptions options;
    private final TaskGroup tasks;
    private final AgentSession session;
    private final Map<String, Object> userdata;
    private final Consumer<CommittedTurn> replyScheduler;
    private final AtomicBoolean closed = new AtomicBoolean(true);
    private final AtomicReference<SpeechRun> activeSpeech = new AtomicReference<>();
    private final ConcurrentHashMap<Long, Object> speechRuns = new ConcurrentHashMap<>();
    private volatile ActiveSpeechPolicy activePolicy;

    private Context context;
    private Agent agent;
    private ProviderSet providers;
    private AudioInput audioInput;
    private AudioOutput audioOutput;
    private TurnController controller;
    private InputPump inputPump;
    private AgentHookExecutor hookExecutor;
    private SpeechRun.Environment speechEnvironment;
    private SpeechResults speechResults;
    private volatile boolean handoffTransition;
    private long activityGeneration;

    /** Creates an engine bound to the session's existing task group and reply scheduler. */
    public PipelineEngine(
            SessionOptions options,
            TaskGroup tasks,
            AgentSession session,
            Map<String, Object> userdata,
            Consumer<CommittedTurn> replyScheduler) {
        this(options, tasks, session, userdata, null, replyScheduler);
    }

    /** Creates an engine sharing the session's single hook executor instance. */
    public PipelineEngine(
            SessionOptions options,
            TaskGroup tasks,
            AgentSession session,
            Map<String, Object> userdata,
            AgentHookExecutor hookExecutor,
            Consumer<CommittedTurn> replyScheduler) {
        this.options = Objects.requireNonNull(options, "options");
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.session = Objects.requireNonNull(session, "session");
        this.userdata = Objects.requireNonNull(userdata, "userdata");
        this.hookExecutor = hookExecutor;
        this.replyScheduler = Objects.requireNonNull(replyScheduler, "replyScheduler");
    }

    /** Captures configuration on-loop, then moves provider opening and blocking I/O off-loop. */
    @Override
    public void start(
            Context context,
            Agent agent,
            AudioInput audioInput,
            AudioOutput audioOutput,
            TextOutput textOutput) {
        this.context = Objects.requireNonNull(context, "context");
        ensureLoop();
        this.agent = Objects.requireNonNull(agent, "agent");
        this.audioInput = audioInput;
        this.audioOutput = audioOutput;
        this.activityGeneration = context.activityGeneration();
        this.handoffTransition = false;
        this.closed.set(false);
        ProviderSet effective = ProviderSet.from(agent, options);
        this.providers = effective;
        this.controller = newController(effective);
        this.controller.setEouEvaluator(this::startEouEvaluation);
        this.speechResults = new SpeechResults(context);
        this.speechEnvironment = new SpeechRun.Environment(
                options,
                tasks,
                audioOutput,
                textOutput,
                speechResults::transition,
                this::reportProviderFailure);
        if (this.hookExecutor == null) {
            this.hookExecutor = new AgentHookExecutor(
                    session, tasks, context.events(), userdata);
        }
        if (audioInput != null && needsInput(effective)) {
            this.inputPump = newInputPump();
            inputPump.start(agent, effective);
        }
    }

    /** Executes direct TTS text, echo fallback, or a streaming LLM reply off-loop. */
    @Override
    public void executeSpeech(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken) {
        Objects.requireNonNull(handle, "handle");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        Agent speechAgent = request.agent() == null ? context.agent() : request.agent();
        /*
         * Resolve fresh history at execution time unless the request carries an explicit custom
         * override; queued replies must observe assistant messages committed by earlier speech.
         */
        ChatContext speechContext = request.chatContext() == null
                ? context.chatContext()
                : request.chatContext();
        SpeechRun run = new SpeechRun(
                speechEnvironment, handle, request, cancellationToken, speechAgent, speechContext);
        long generation = handle.generation();
        Object existing = speechRuns.putIfAbsent(generation, run);
        if (existing != null) {
            /* A pre-registration interrupt claimed this generation; consume its sentinel. */
            speechRuns.remove(generation, NO_RUN);
            handle.interrupt();
            try {
                run.close();
            } catch (Throwable cleanupFailure) {
                reportProviderFailure(cleanupFailure);
            }
            return;
        }
        /*
         * Tracks whether this execution itself won interruption before playback. Only external
         * interruption hands the registered run to interruptActiveSpeech; a self-aborted startup
         * must remove its slot unless the interruption barrier already claimed it.
         */
        boolean selfInterrupted = false;
        try {
            if (closed.get()
                    || handle.isDone()
                    || cancellationToken.isCancelled()
                    || run.isAborted()) {
                selfInterrupted = handle.interrupt();
                return;
            }
            ProviderSet speechProviders = ProviderSet.from(speechAgent, options);
            boolean echoReply = request.generateReply()
                    && speechProviders.llm() == null
                    && speechAgent.llmNode().isEmpty();
            AgentState initialState = request.generateReply() && !echoReply
                    ? AgentState.THINKING
                    : AgentState.SPEAKING;
            if (!speechResults.transition(handle, request, cancellationToken, initialState)) {
                selfInterrupted = handle.interrupt();
                return;
            }
            if (!activeSpeech.compareAndSet(null, run)) {
                selfInterrupted = handle.interrupt();
                return;
            }
            InterruptionOptions interruption =
                    speechAgent.interruption().orElse(options.interruption());
            activePolicy = new ActiveSpeechPolicy(
                    handle.generation(), interruption, request.allowInterruptions(), handle, run);
            if (closed.get()
                    || handle.isDone()
                    || cancellationToken.isCancelled()
                    || run.isAborted()) {
                selfInterrupted = handle.interrupt();
                return;
            }
            notifyActiveSpeechChanged();
            String assistantText = request.generateReply() ? run.generateReply() : run.say();
            if (!assistantText.isBlank()) {
                if (cancellationToken.isCancelled()
                        || !speechResults.commitAssistant(handle, request, assistantText)) {
                    if (!handle.rejectUnpublishedCompletion()) {
                        handle.fail(new CancellationException("Speech generation is stale"));
                    } else {
                        selfInterrupted = true;
                    }
                }
            }
        } catch (CancellationException cancelled) {
            handle.interrupt();
        } catch (Throwable failure) {
            if (!cancellationToken.isCancelled() && !handle.isInterrupted()) {
                Throwable cause = Exceptions.unwrap(failure);
                context.events().emit(new SessionEvent.ErrorOccurred(cause));
                handle.fail(cause);
            }
        } finally {
            try {
                run.close();
            } catch (Throwable cleanupFailure) {
                reportProviderFailure(cleanupFailure);
            } finally {
                /*
                 * Restore clean active-run state and LISTENING before publishing completion, so
                 * awaiters unblocked by awaitDone()/awaitPlayout() observe the finalized session.
                 * An externally interrupted run stays in speechRuns for interruptActiveSpeech to
                 * claim, run the output barrier, and remove; normal and self-aborted runs release
                 * their own slot unless the barrier already replaced it with INTERRUPTING.
                 */
                clearActiveRun(run);
                if (closed.get() || !handle.isInterrupted() || selfInterrupted) {
                    speechRuns.remove(generation, run);
                }
                speechResults.markListening(handle, request);
                handle.publishCompleted();
            }
        }
    }

    /** Aborts providers, awaits the strong output barrier, then commits only the played prefix. */
    @Override
    public void interruptActiveSpeech(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken) {
        long generation = handle.generation();
        Object existing = speechRuns.get(generation);
        if (existing == null) {
            /*
             * Interruption raced ahead of executeSpeech registration. Leave NO_RUN so a late
             * execution aborts before touching providers and consumes the sentinel itself; if a
             * run was registered concurrently, claim it instead.
             */
            if (closed.get()) {
                return;
            }
            Object prior = speechRuns.putIfAbsent(generation, NO_RUN);
            if (prior == null) {
                if (closed.get()) {
                    speechRuns.remove(generation, NO_RUN);
                }
                return;
            }
            existing = prior;
        }
        if (existing == NO_RUN || existing == INTERRUPTING) {
            return;
        }
        SpeechRun run = (SpeechRun) existing;
        if (!speechRuns.replace(generation, run, INTERRUPTING)) {
            /* The execution released its own slot or another barrier already claimed it. */
            return;
        }
        try {
            run.abort();
            AudioOutput output = audioOutput;
            PlaybackFinishedEvent playout = output == null
                    ? null
                    : output.clearBufferAndWait().join();
            SynchronizationResult result = run.finishInterrupted(playout);
            if (result != null && result.interrupted()) {
                String committed = result.committedText();
                if (!committed.isEmpty()) {
                    speechResults.commitInterruptedAssistant(handle, request, committed);
                }
            }
        } catch (CancellationException cancelled) {
            if (!closed.get()) {
                throw cancelled;
            }
        } catch (Throwable failure) {
            reportProviderFailure(failure);
            throw Exceptions.propagate(failure);
        } finally {
            speechRuns.remove(generation, INTERRUPTING);
            SpeechRun active = activeSpeech.get();
            if (active == run) {
                clearActiveRun(run);
            }
        }
    }

    /** Buffers explicit text as a final transcript without auto-committing it. */
    @Override
    public void onUserTextInput(String text) {
        ensureLoopAndOpen();
        controller.onManualTranscript(Objects.requireNonNull(text, "text"), "auto");
    }

    /** Commits one buffered turn and returns the immutable off-loop hook snapshot. */
    @Override
    public CommittedTurn commitUserTurn() {
        ensureLoopAndOpen();
        return controller.commitUserTurn().map(this::commitText).orElse(null);
    }

    /** Drops only uncommitted input; immutable history remains untouched. */
    @Override
    public void clearUserTurn() {
        ensureLoopAndOpen();
        controller.clearUserTurn();
    }

    /** Fences old input and semantic inference as soon as a handoff starts draining. */
    @Override
    public void onHandoffStarted() {
        if (closed.get() || context == null) {
            return;
        }
        ensureLoop();
        handoffTransition = true;
        TurnController current = controller;
        if (current != null) {
            current.clearUserTurn();
        }
    }

    /** Clears the handoff fence after a failed transition without disturbing newer work. */
    @Override
    public void onHandoffAborted() {
        handoffTransition = false;
    }

    /**
     * Rebinds policy and provider resources for the new activity while keeping healthy streams alive.
     *
     * <p>{@link InputPump#reconfigure} retains unchanged STT/VAD streams and only reopens providers
     * that the new agent overrides; RoomIO audio/text owners remain untouched for the session. A
     * failure restores the previous engine binding before propagating for session-level rollback.
     */
    @Override
    public void onAgentChanged(Agent agent, long activityGeneration) {
        ensureLoopAndOpen();
        Agent nextAgent = Objects.requireNonNull(agent, "agent");
        if (activityGeneration < 0) {
            throw new IllegalArgumentException("activityGeneration must not be negative");
        }
        ProviderSet newProviders = ProviderSet.from(nextAgent, options);
        Agent previousAgent = this.agent;
        ProviderSet previousProviders = this.providers;
        long previousGeneration = this.activityGeneration;
        boolean previousHandoffTransition = this.handoffTransition;
        InputPump createdPump = null;
        try {
            if (controller != null) {
                controller.reconfigure(
                        newProviders.mode(),
                        newProviders.endpointing(),
                        newProviders.stt() != null);
            }
            if (inputPump != null) {
                inputPump.reconfigure(nextAgent, newProviders);
            } else if (audioInput != null && needsInput(newProviders)) {
                createdPump = newInputPump();
                createdPump.start(nextAgent, newProviders);
                inputPump = createdPump;
            }
            this.agent = nextAgent;
            this.providers = newProviders;
            this.activityGeneration = activityGeneration;
            this.handoffTransition = false;
        } catch (Throwable failure) {
            if (createdPump != null) {
                inputPump = null;
                try {
                    createdPump.close();
                } catch (Throwable ignored) {
                    // Keep the original binding failure as the surfaced cause.
                }
            }
            try {
                if (controller != null && previousProviders != null) {
                    controller.reconfigure(
                            previousProviders.mode(),
                            previousProviders.endpointing(),
                            previousProviders.stt() != null);
                }
            } catch (Throwable ignored) {
                // Best-effort restore; the original failure still reaches session rollback.
            }
            try {
                if (inputPump != null && previousAgent != null && previousProviders != null) {
                    inputPump.reconfigure(previousAgent, previousProviders);
                }
            } catch (Throwable ignored) {
                // Best-effort restore; the original failure still reaches session rollback.
            }
            this.agent = previousAgent;
            this.providers = previousProviders;
            this.activityGeneration = previousGeneration;
            this.handoffTransition = previousHandoffTransition;
            throw failure;
        }
    }

    /** Fences input/events, closes the controller on-loop, and aborts active providers off-loop. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        InputPump pump = inputPump;
        if (pump != null) {
            pump.close();
        }
        if (context != null) {
            if (context.loop().isOnLoop()) {
                closeController();
            } else {
                try {
                    context.loop().execute(this::closeController);
                } catch (IllegalStateException ignored) {
                    // The loop is already terminal.
                }
            }
        }
        List<SpeechRun> closingRuns = speechRuns.values().stream()
                .filter(SpeechRun.class::isInstance)
                .map(SpeechRun.class::cast)
                .toList();
        speechRuns.clear();
        try {
            tasks.spawn("pipeline-speech-close", ignored -> {
                closingRuns.forEach(SpeechRun::abort);
                SpeechRun run = activeSpeech.get();
                if (run != null) {
                    run.abort();
                }
            });
        } catch (IllegalStateException closedTasks) {
            // Scheduler cancellation reaches the same speech token during task-group close.
        }
    }

    /** Runs one user-turn hook off-loop; StopResponse is silent control flow, never an error. */
    public CompletableFuture<HookOutcome> invokeUserTurn(CommittedTurn turn) {
        if (closed.get()) {
            return CompletableFuture.completedFuture(HookOutcome.STOP);
        }
        return hookExecutor.invokeUserTurn(turn);
    }

    /** Builds a loop-confined controller with the configured clock and interruption source. */
    private TurnController newController(ProviderSet providers) {
        return new TurnController(
                context.loop(),
                providers.mode(),
                providers.endpointing(),
                options.userAwayTimeout(),
                providers.stt() != null,
                new TurnController.Callbacks() {
                    @Override
                    public void onUserStateChanged(UserState state) {
                        context.transitionUserState(state);
                    }

                    @Override
                    public void onTranscript(
                            String text, boolean finalTranscript, String language) {
                        context.events().emit(new SessionEvent.UserInputTranscribed(
                                text, finalTranscript, language));
                    }

                    @Override
                    public void onTurnCompleted(String text) {
                        onAutomaticTurn(text);
                    }

                    @Override
                    public CompletableFuture<Void> onBargeInAsync(long speechGeneration) {
                        return PipelineEngine.this.onBargeIn(speechGeneration);
                    }
                },
                this::activeInterruption,
                options.clock());
    }

    /** Creates the shared input pump bound to the session loop and task group. */
    private InputPump newInputPump() {
        return new InputPump(
                context.loop(),
                tasks,
                audioInput,
                this::onVadEvent,
                this::onSttEvent,
                this::reportProviderFailure,
                this::shouldDiscardInputAudio);
    }

    /** Returns whether the effective provider set needs audio input polling. */
    private static boolean needsInput(ProviderSet providers) {
        return providers.vad() != null || providers.stt() != null;
    }

    /** Returns the interruption policy for the active speech, or null after terminal completion. */
    private TurnController.ActiveInterruption activeInterruption() {
        ActiveSpeechPolicy policy = activePolicy;
        if (policy == null || policy.handle().isDone()) {
            return null;
        }
        return new TurnController.ActiveInterruption(
                policy.generation(), policy.interruption(), policy.allowInterruptions());
    }

    /** Interrupts the active speech only when its generation still matches the requested fence. */
    private CompletableFuture<Void> onBargeIn(long speechGeneration) {
        ActiveSpeechPolicy policy = activePolicy;
        if (!closed.get()
                && policy != null
                && policy.generation() == speechGeneration
                && !policy.handle().isDone()) {
            return context.interruptCurrentSpeech();
        }
        return CompletableFuture.completedFuture(null);
    }

    /** Drops input frames only while an uninterruptible active speech forbids barge-in. */
    private boolean shouldDiscardInputAudio() {
        ActiveSpeechPolicy policy = activePolicy;
        return policy != null
                && !policy.handle().isDone()
                && policy.interruption().discardAudioIfUninterruptible()
                && (!policy.interruption().enabled() || !policy.allowInterruptions());
    }

    /** Re-evaluates barge-in after speech activation without touching loop state off-loop. */
    private void notifyActiveSpeechChanged() {
        try {
            context.loop().execute(() -> {
                TurnController current = controller;
                if (current != null) {
                    current.onActiveSpeechChanged();
                }
            });
        } catch (IllegalStateException closedLoop) {
            // Session close fences the policy snapshot as well.
        }
    }

    /** Routes VAD events to the controller unless a handoff currently fences old input. */
    private void onVadEvent(io.github.kongweiguang.livekit.agents.model.Vad.VadEvent event) {
        if (handoffTransition) {
            return;
        }
        TurnController current = controller;
        if (current != null) {
            current.onVadEvent(event);
        }
    }

    /** Routes STT events with their resolved language unless a handoff fences old input. */
    private void onSttEvent(
            io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent event, String language) {
        if (handoffTransition) {
            return;
        }
        TurnController current = controller;
        if (current != null) {
            current.onSttEvent(event, language);
        }
    }

    /** Commits an automatic turn once, then sequences its hook and optional reply off-loop. */
    private void onAutomaticTurn(String text) {
        ensureLoopAndOpen();
        if (handoffTransition) {
            return;
        }
        CommittedTurn turn = commitText(text);
        if (turn == null) {
            return;
        }
        invokeUserTurn(turn).whenComplete((outcome, failure) -> {
            if (failure != null) {
                reportProviderFailure(failure);
                return;
            }
            if (outcome == HookOutcome.PROCEED && !closed.get()) {
                try {
                    replyScheduler.accept(turn);
                } catch (Throwable schedulingFailure) {
                    reportProviderFailure(schedulingFailure);
                }
            }
        });
    }

    /** Appends exactly one user message on-loop and captures the resulting immutable snapshot. */
    private CommittedTurn commitText(String text) {
        ChatMessage message = ChatMessage.user(text);
        if (!context.commitUserMessage(message, activityGeneration)) {
            return null;
        }
        return new CommittedTurn(agent, message, context.chatContext(), activityGeneration);
    }

    /** Emits provider failures only while the engine and session context are still live. */
    private void reportProviderFailure(Throwable failure) {
        if (!closed.get() && context != null) {
            context.events().emit(new SessionEvent.ErrorOccurred(Exceptions.unwrap(failure)));
        }
    }

    /** Clears active publication for one run without touching a newer generation's state. */
    private void clearActiveRun(SpeechRun run) {
        activeSpeech.compareAndSet(run, null);
        clearActivePolicy(run);
    }

    /** Starts one off-loop EOU prediction bounded by the effective endpointing max delay. */
    private AutoCloseable startEouEvaluation(
            TurnController.EouRequest request,
            BiConsumer<Long, TurnController.EouAction> decision) {
        TurnDetector detector = providers == null
                ? agent.turnDetector().or(options::turnDetector).orElse(null)
                : providers.turnDetector();
        if (detector == null) {
            decision.accept(request.generation(), TurnController.EouAction.COMMIT_AT_MIN_DELAY);
            return () -> { };
        }
        long activity = activityGeneration;
        ChatContext snapshot = context.chatContext()
                .withItem(ChatMessage.user(request.transcript()));
        CancellationToken.Source token = CancellationToken.source();
        EouAttempt attempt = new EouAttempt(
                request.generation(), activity, token, request.maxWait(), decision);
        try {
            attempt.timeout = context.loop().schedule(
                    request.maxWait(), () -> onEouTimeout(attempt));
        } catch (IllegalStateException closedLoop) {
            token.cancel();
            return () -> { };
        }
        try {
            TaskGroup.Task task = tasks.spawn("eou-predict-" + request.generation(), taskToken -> {
                CancellationToken.Registration registration = taskToken.onCancel(token::cancel);
                try {
                    if (token.isCancelled()) {
                        return;
                    }
                    boolean supported;
                    try {
                        supported = detector.supportsLanguage(request.language());
                    } catch (Throwable failure) {
                        deliverEouOutcome(attempt, null, failure);
                        return;
                    }
                    if (token.isCancelled()) {
                        return;
                    }
                    if (!supported) {
                        deliverEouOutcome(
                                attempt,
                                TurnController.EouAction.COMMIT_AT_MIN_DELAY,
                                null);
                        return;
                    }
                    double probability = detector.predictEndOfTurn(
                            snapshot, request.language(), token);
                    if (token.isCancelled()) {
                        return;
                    }
                    if (!Double.isFinite(probability) || probability < 0.0 || probability > 1.0) {
                        deliverEouOutcome(
                                attempt,
                                null,
                                new IllegalArgumentException(
                                        "EOU probability out of range: " + probability));
                        return;
                    }
                    double threshold = detector.unlikelyThreshold(request.language());
                    if (!Double.isFinite(threshold) || threshold < 0.0 || threshold > 1.0) {
                        deliverEouOutcome(
                                attempt,
                                null,
                                new IllegalArgumentException(
                                        "EOU threshold out of range: " + threshold));
                        return;
                    }
                    TurnController.EouAction action = probability >= threshold
                            ? TurnController.EouAction.COMMIT_AT_MIN_DELAY
                            : TurnController.EouAction.EXTEND_TO_MAX_DELAY;
                    deliverEouOutcome(attempt, action, null);
                } catch (Throwable failure) {
                    if (!token.isCancelled()) {
                        deliverEouOutcome(attempt, null, failure);
                    }
                } finally {
                    registration.close();
                }
            });
            attempt.attachTask(task);
        } catch (Throwable failure) {
            attempt.cancel();
            if (activityGeneration == activity && !closed.get()) {
                LOGGER.warn("Unable to schedule semantic endpointing; using fixed delays", failure);
                context.events().emit(new SessionEvent.ErrorOccurred(Exceptions.unwrap(failure)));
                decision.accept(
                        request.generation(), TurnController.EouAction.COMMIT_AT_MIN_DELAY);
            }
            return () -> { };
        }
        return attempt::cancel;
    }

    /** Posts a semantic outcome back to the loop and fences stale activity/turn generations. */
    private void deliverEouOutcome(
            EouAttempt attempt,
            TurnController.EouAction action,
            Throwable failure) {
        try {
            context.loop().execute(() -> {
                if (!attempt.finish()) {
                    return;
                }
                attempt.clearTimeout();
                if (closed.get() || activityGeneration != attempt.activityGeneration) {
                    return;
                }
                if (failure != null) {
                    LOGGER.warn("Semantic endpointing failed; falling back to fixed delays", failure);
                    context.events().emit(new SessionEvent.ErrorOccurred(Exceptions.unwrap(failure)));
                    attempt.decision.accept(
                            attempt.turnGeneration,
                            TurnController.EouAction.COMMIT_AT_MIN_DELAY);
                } else {
                    attempt.decision.accept(attempt.turnGeneration, action);
                }
            });
        } catch (IllegalStateException closedLoop) {
            // Session close already fences all pending semantic work.
        }
    }

    /** Hard timeout fallback keeps the hard maxDelay bound even when detector I/O hangs. */
    private void onEouTimeout(EouAttempt attempt) {
        if (!attempt.finish()) {
            return;
        }
        attempt.cancel();
        if (closed.get() || activityGeneration != attempt.activityGeneration) {
            return;
        }
        TimeoutException timeout = new TimeoutException(
                "Semantic endpointing timed out after " + attempt.maxWait);
        LOGGER.warn("Semantic endpointing timed out; falling back to hard endpointing bound");
        context.events().emit(new SessionEvent.ErrorOccurred(timeout));
        attempt.decision.accept(
                attempt.turnGeneration,
                TurnController.EouAction.COMMIT_AT_MIN_DELAY);
    }

    /** One semantic prediction attempt fenced by activity and turn generations. */
    private static final class EouAttempt {
        private final long turnGeneration;
        private final long activityGeneration;
        private final CancellationToken.Source token;
        private final Duration maxWait;
        private final BiConsumer<Long, TurnController.EouAction> decision;
        private final AtomicBoolean finished = new AtomicBoolean();
        private final ReentrantLock taskLock = new ReentrantLock();
        private TaskGroup.Task task;
        private boolean cancelled;
        private volatile TimerScheduler.Cancellable timeout;

        private EouAttempt(
                long turnGeneration,
                long activityGeneration,
                CancellationToken.Source token,
                Duration maxWait,
                BiConsumer<Long, TurnController.EouAction> decision) {
            this.turnGeneration = turnGeneration;
            this.activityGeneration = activityGeneration;
            this.token = token;
            this.maxWait = maxWait;
            this.decision = decision;
        }

        private boolean finish() {
            return finished.compareAndSet(false, true);
        }

        /** Publishes the worker task without racing an already cancelled attempt. */
        private void attachTask(TaskGroup.Task worker) {
            boolean cancelNow;
            taskLock.lock();
            try {
                task = worker;
                cancelNow = cancelled;
            } finally {
                taskLock.unlock();
            }
            if (cancelNow && !worker.isDone()) {
                worker.cancel();
            }
        }

        /** Releases the hard-timeout timer once an outcome has been delivered. */
        private void clearTimeout() {
            TimerScheduler.Cancellable timer = timeout;
            timeout = null;
            if (timer != null) {
                timer.cancel();
            }
        }

        /** Cancels both the cooperative token and the owned virtual-thread prediction task. */
        private void cancel() {
            finished.set(true);
            clearTimeout();
            token.cancel();
            TaskGroup.Task worker;
            taskLock.lock();
            try {
                cancelled = true;
                worker = task;
            } finally {
                taskLock.unlock();
            }
            if (worker != null && !worker.isDone()) {
                worker.cancel();
            }
        }
    }

    /** Clears the policy snapshot only when it still belongs to the supplied run. */
    private void clearActivePolicy(SpeechRun run) {
        ActiveSpeechPolicy policy = activePolicy;
        if (policy != null && policy.run() == run) {
            activePolicy = null;
        }
    }

    /** Closes the loop-confined turn controller from the session loop. */
    private void closeController() {
        TurnController current = controller;
        controller = null;
        if (current != null) {
            current.close();
        }
    }

    /** Confirms loop ownership for callbacks that mutate controller or provider state. */
    private void ensureLoop() {
        if (!context.loop().isOnLoop()) {
            throw new IllegalStateException("PipelineEngine callback must run on the session loop");
        }
    }

    /** Rejects engine work after close or off the session loop. */
    private void ensureLoopAndOpen() {
        if (closed.get()) {
            throw new IllegalStateException("Turn engine is closed");
        }
        ensureLoop();
    }

    /** Immutable policy snapshot used by loop-side barge-in evaluation and off-loop input filtering. */
    private record ActiveSpeechPolicy(
            long generation,
            InterruptionOptions interruption,
            boolean allowInterruptions,
            DefaultSpeechHandle handle,
            SpeechRun run) {
    }
}
