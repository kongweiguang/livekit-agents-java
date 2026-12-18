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
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.internal.turn.InputPump;
import io.github.kongweiguang.livekit.agents.internal.turn.ProviderSet;
import io.github.kongweiguang.livekit.agents.internal.turn.SpeechResults;
import io.github.kongweiguang.livekit.agents.internal.turn.SpeechRun;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController;
import io.github.kongweiguang.livekit.agents.internal.turn.UserTurnHooks;
import io.github.kongweiguang.livekit.agents.internal.turn.UserTurnHooks.HookOutcome;
import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptSynchronizer.SynchronizationResult;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Streaming voice engine coordinating loop-confined turns and bounded virtual-thread data workers.
 *
 * <p>Provider calls and external hooks never run on the session loop. History and state results
 * return to that loop and are fenced by activity and speech generations before becoming visible.
 */
public final class PipelineEngine implements TurnEngine {
    private static final Logger LOGGER = LoggerFactory.getLogger(PipelineEngine.class);

    private final SessionOptions options;
    private final TaskGroup tasks;
    private final AgentSession session;
    private final Map<String, Object> userdata;
    private final Consumer<CommittedTurn> replyScheduler;
    private final AtomicBoolean closed = new AtomicBoolean(true);
    private final AtomicReference<SpeechRun> activeSpeech = new AtomicReference<>();
    private final ConcurrentHashMap<Long, SpeechRun> speechRuns = new ConcurrentHashMap<>();
    private volatile ActiveSpeechPolicy activePolicy;

    private Context context;
    private Agent agent;
    private AudioInput audioInput;
    private AudioOutput audioOutput;
    private TextOutput textOutput;
    private TurnController controller;
    private InputPump inputPump;
    private UserTurnHooks userTurnHooks;
    private SpeechRun.Environment speechEnvironment;
    private SpeechResults speechResults;
    private boolean handoffTransition;
    private long activityGeneration;

    /** Creates an engine bound to the session's existing task group and reply scheduler. */
    public PipelineEngine(
            SessionOptions options,
            TaskGroup tasks,
            AgentSession session,
            Map<String, Object> userdata,
            Consumer<CommittedTurn> replyScheduler) {
        this.options = Objects.requireNonNull(options, "options");
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.session = Objects.requireNonNull(session, "session");
        this.userdata = Objects.requireNonNull(userdata, "userdata");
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
        this.textOutput = textOutput;
        this.activityGeneration = context.activityGeneration();
        this.handoffTransition = false;
        this.closed.set(false);
        ProviderSet providers = ProviderSet.from(agent, options);
        this.controller = newController(providers);
        this.controller.setEouEvaluator(this::startEouEvaluation);
        this.speechResults = new SpeechResults(context);
        this.speechEnvironment = new SpeechRun.Environment(
                options,
                tasks,
                audioOutput,
                textOutput,
                speechResults::transition,
                this::reportProviderFailure,
                new SpeechRun.History() {
                    @Override
                    public ChatContext commitToolRequest(
                            DefaultSpeechHandle handle,
                            SpeechRequest request,
                            String assistantPreamble,
                            java.util.List<io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallItem> calls) {
                        return speechResults.commitToolRequest(
                                handle, request, assistantPreamble, calls);
                    }

                    @Override
                    public ChatContext commitToolOutputs(
                            DefaultSpeechHandle handle,
                            SpeechRequest request,
                            java.util.List<io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallOutputItem> outputs,
                            java.util.List<SessionEvent.FunctionToolExecution> executions) {
                        return speechResults.commitToolOutputs(
                                handle, request, outputs, executions);
                    }
                },
                this::requestHandoff,
                session,
                userdata);
        this.userTurnHooks = new UserTurnHooks(
                tasks, session, userdata, context.events(), closed::get);
        if (audioInput != null && (providers.vad() != null || providers.stt() != null)) {
            this.inputPump = new InputPump(
                    context.loop(),
                    tasks,
                    audioInput,
                    this::onVadEvent,
                    this::onSttEvent,
                    this::reportProviderFailure,
                    this::shouldDiscardInputAudio);
            inputPump.start(agent, providers);
        }
    }

    /** Executes direct TTS text or a streaming LLM reply on the scheduler's virtual thread. */
    @Override
    public void executeSpeech(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken) {
        Objects.requireNonNull(handle, "handle");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        if (handle.isDone()) {
            return;
        }
        if (closed.get()) {
            handle.interrupt();
            return;
        }
        Agent speechAgent = request.agent() == null ? context.agent() : request.agent();
        ChatContext speechContext = request.chatContext() == null
                ? context.chatContext()
                : request.chatContext();
        AgentState initialState = request.generateReply() ? AgentState.THINKING : AgentState.SPEAKING;
        if (!speechResults.transition(handle, request, cancellationToken, initialState)) {
            handle.interrupt();
            return;
        }

        SpeechRun run = new SpeechRun(
                speechEnvironment, handle, request, cancellationToken, speechAgent, speechContext);
        speechRuns.put(handle.generation(), run);
        if (!activeSpeech.compareAndSet(null, run)) {
            speechRuns.remove(handle.generation(), run);
            handle.interrupt();
            run.close();
            return;
        }
        InterruptionOptions interruption = speechAgent.interruption().orElse(options.interruption());
        activePolicy = new ActiveSpeechPolicy(
                handle.generation(), interruption, request.allowInterruptions(), handle, run);
        notifyActiveSpeechChanged();
        try {
            String assistantText = request.generateReply() ? run.generateReply() : run.say();
            if (!assistantText.isBlank() && !cancellationToken.isCancelled()) {
                speechResults.commitAssistant(handle, request, assistantText);
            }
        } catch (CancellationException cancelled) {
            handle.interrupt();
        } catch (Throwable failure) {
            if (!cancellationToken.isCancelled() && !handle.isInterrupted()) {
                context.events().emit(new SessionEvent.ErrorOccurred(unwrap(failure)));
                handle.fail(unwrap(failure));
            }
        } finally {
            try {
                run.close();
            } catch (Throwable cleanupFailure) {
                reportProviderFailure(cleanupFailure);
            } finally {
                /* Publication follows the history commit; interrupted runs remain until cleanup. */
                handle.publishCompleted();
                if (!handle.isInterrupted()) {
                    speechRuns.remove(handle.generation(), run);
                    activeSpeech.compareAndSet(run, null);
                    clearActivePolicy(run);
                }
                speechResults.markListening(handle, request);
            }
        }
    }

    /** Aborts providers, awaits the strong output barrier, then commits only the played prefix. */
    @Override
    public void interruptActiveSpeech(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken) {
        SpeechRun run = speechRuns.get(handle.generation());
        if (run == null) {
            run = activeSpeech.get();
        }
        try {
            if (run != null) {
                run.abort();
            }
            AudioOutput output = audioOutput;
            PlaybackFinishedEvent playout = output == null
                    ? null
                    : output.clearBufferAndWait().join();
            SynchronizationResult result = run == null ? null : run.finishInterrupted(playout);
            if (result != null && result.interrupted()) {
                String uncommitted = run.uncommittedAssistantText(result.committedText());
                if (!uncommitted.isEmpty()) {
                    speechResults.commitInterruptedAssistant(handle, request, uncommitted);
                }
            }
        } catch (CancellationException cancelled) {
            if (!closed.get()) {
                throw cancelled;
            }
        } catch (Throwable failure) {
            reportProviderFailure(failure);
            throw propagate(failure);
        } finally {
            if (run != null) {
                speechRuns.remove(handle.generation(), run);
                activeSpeech.compareAndSet(run, null);
                clearActivePolicy(run);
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

    /**
     * Rebind policy and provider resources for the new activity while keeping healthy streams alive.
     *
     * <p>{@link InputPump#reconfigure} retains unchanged STT/VAD streams and only reopens providers
     * that the new agent overrides; RoomIO audio/text owners remain untouched for the session.
     */
    @Override
    public void onAgentChanged(Agent agent, long activityGeneration) {
        ensureLoopAndOpen();
        Agent nextAgent = Objects.requireNonNull(agent, "agent");
        if (activityGeneration < 0) {
            throw new IllegalArgumentException("activityGeneration must not be negative");
        }
        ProviderSet newProviders = ProviderSet.from(nextAgent, options);
        this.agent = nextAgent;
        this.activityGeneration = activityGeneration;
        this.handoffTransition = false;
        if (controller != null) {
            controller.reconfigure(
                    newProviders.mode(),
                    newProviders.endpointing(),
                    newProviders.stt() != null);
        }
        if (inputPump != null) {
            inputPump.reconfigure(nextAgent, newProviders);
        } else if (audioInput != null
                && (newProviders.vad() != null || newProviders.stt() != null)) {
            InputPump pump = new InputPump(
                    context.loop(),
                    tasks,
                    audioInput,
                    this::onVadEvent,
                    this::onSttEvent,
                    this::reportProviderFailure,
                    this::shouldDiscardInputAudio);
            this.inputPump = pump;
            pump.start(nextAgent, newProviders);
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
        try {
            tasks.spawn("pipeline-speech-close", ignored -> {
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
        return userTurnHooks.invoke(turn);
    }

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

    private TurnController.ActiveInterruption activeInterruption() {
        ActiveSpeechPolicy policy = activePolicy;
        if (policy == null || policy.handle().isDone()) {
            return null;
        }
        return new TurnController.ActiveInterruption(
                policy.generation(), policy.interruption(), policy.allowInterruptions());
    }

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

    private boolean shouldDiscardInputAudio() {
        ActiveSpeechPolicy policy = activePolicy;
        return policy != null
                && !policy.handle().isDone()
                && policy.interruption().discardAudioIfUninterruptible()
                && (!policy.interruption().enabled() || !policy.allowInterruptions());
    }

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

    private void onVadEvent(io.github.kongweiguang.livekit.agents.model.Vad.VadEvent event) {
        if (handoffTransition) {
            return;
        }
        TurnController current = controller;
        if (current != null) {
            current.onVadEvent(event);
        }
    }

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

    private void reportProviderFailure(Throwable failure) {
        if (!closed.get() && context != null) {
            context.events().emit(new SessionEvent.ErrorOccurred(unwrap(failure)));
        }
    }

    /** Schedules an off-loop, generation-fenced handoff requested by a tool result. */
    private void requestHandoff(Agent nextAgent) {
        Objects.requireNonNull(nextAgent, "nextAgent");
        try {
            tasks.spawn("agent-handoff", ignored -> {
                try {
                    session.updateAgent(nextAgent).join();
                } catch (Throwable failure) {
                    reportProviderFailure(unwrap(failure));
                }
            });
        } catch (Throwable failure) {
            reportProviderFailure(failure);
        }
    }

    /** Starts one off-loop EOU prediction bounded by the effective endpointing max delay. */
    private AutoCloseable startEouEvaluation(
            TurnController.EouRequest request,
            BiConsumer<Long, TurnController.EouAction> decision) {
        TurnDetector detector = options.turnDetector().orElse(null);
        if (detector == null) {
            decision.accept(request.generation(), TurnController.EouAction.COMMIT_AT_MIN_DELAY);
            return () -> { };
        }
        long activity = activityGeneration;
        ChatContext snapshot = context.chatContext()
                .withItem(ChatMessage.user(request.transcript()));
        CancellationToken.Source token = CancellationToken.source();
        EouAttempt attempt = new EouAttempt(
                request.generation(),
                activity,
                token,
                snapshot,
                request.language(),
                request.maxWait(),
                detector,
                decision);
        try {
            attempt.timeout = context.loop().schedule(
                    request.maxWait(), () -> onEouTimeout(attempt));
        } catch (IllegalStateException closedLoop) {
            token.cancel();
            return () -> { };
        }
        try {
            tasks.spawn("eou-predict-" + request.generation(), taskToken -> {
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
        } catch (Throwable failure) {
            attempt.cancel();
            if (activityGeneration == activity && !closed.get()) {
                LOGGER.warn("Unable to schedule semantic endpointing; using fixed delays", failure);
                context.events().emit(new SessionEvent.ErrorOccurred(unwrap(failure)));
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
                if (closed.get() || activityGeneration != attempt.activityGeneration) {
                    return;
                }
                if (failure != null) {
                    LOGGER.warn("Semantic endpointing failed; falling back to fixed delays", failure);
                    context.events().emit(new SessionEvent.ErrorOccurred(unwrap(failure)));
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
        attempt.token.cancel();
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
        private final ChatContext snapshot;
        private final String language;
        private final Duration maxWait;
        private final TurnDetector detector;
        private final BiConsumer<Long, TurnController.EouAction> decision;
        private final AtomicBoolean finished = new AtomicBoolean();
        private volatile TimerScheduler.Cancellable timeout;

        private EouAttempt(
                long turnGeneration,
                long activityGeneration,
                CancellationToken.Source token,
                ChatContext snapshot,
                String language,
                Duration maxWait,
                TurnDetector detector,
                BiConsumer<Long, TurnController.EouAction> decision) {
            this.turnGeneration = turnGeneration;
            this.activityGeneration = activityGeneration;
            this.token = token;
            this.snapshot = snapshot;
            this.language = language;
            this.maxWait = maxWait;
            this.detector = detector;
            this.decision = decision;
        }

        private boolean finish() {
            return finished.compareAndSet(false, true);
        }

        private void cancel() {
            finished.set(true);
            TimerScheduler.Cancellable timer = timeout;
            timeout = null;
            if (timer != null) {
                timer.cancel();
            }
            token.cancel();
        }

    }

    private void clearActivePolicy(SpeechRun run) {
        ActiveSpeechPolicy policy = activePolicy;
        if (policy != null && policy.run() == run) {
            activePolicy = null;
        }
    }

    private static RuntimeException propagate(Throwable failure) {
        Throwable cause = unwrap(failure);
        if (cause instanceof RuntimeException runtime) {
            return runtime;
        }
        if (cause instanceof Error error) {
            throw error;
        }
        return new IllegalStateException(cause);
    }

    private void closeController() {
        TurnController current = controller;
        controller = null;
        if (current != null) {
            current.close();
        }
    }

    private void ensureLoop() {
        if (!context.loop().isOnLoop()) {
            throw new IllegalStateException("PipelineEngine callback must run on the session loop");
        }
    }

    private void ensureLoopAndOpen() {
        if (closed.get()) {
            throw new IllegalStateException("Turn engine is closed");
        }
        ensureLoop();
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException
                || current instanceof java.util.concurrent.ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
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
