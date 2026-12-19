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
import io.github.kongweiguang.livekit.agents.internal.audio.AudioTimeline;
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.engine.AgentHookExecutor.HookOutcome;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.PlaybackResult;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.internal.turn.InputPump;
import io.github.kongweiguang.livekit.agents.internal.turn.PreemptiveGeneration;
import io.github.kongweiguang.livekit.agents.internal.turn.ProviderSet;
import io.github.kongweiguang.livekit.agents.internal.turn.SpeechResults;
import io.github.kongweiguang.livekit.agents.internal.turn.SpeechRun;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController.EotOutcome;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController.EotPredictionRequest;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnSnapshot;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalDouble;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;

/**
 * Single streaming/manual voice engine coordinating loop-confined turns, streaming audio EOT,
 * false-interruption pause/resume, side-effect-free speculative generation, and bounded
 * virtual-thread workers.
 *
 * <p>Provider calls and external hooks never run on the session loop. History and state results
 * return to that loop fenced by activity, speech, and turn generations before becoming visible.
 * Caption output waits are isolated after authoritative {@link PlaybackResult} history commits
 * (B18).
 */
public final class PipelineEngine implements TurnEngine {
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
    private final BiConsumer<CommittedTurn, AsyncStream<LlmChunk>> replyScheduler;
    private final PreemptiveGeneration preemptiveGeneration;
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
    private long speakingGeneration = -1L;

    /** Creates an engine bound to the session's existing task group and reply scheduler. */
    public PipelineEngine(
            SessionOptions options,
            TaskGroup tasks,
            AgentSession session,
            Map<String, Object> userdata,
            Consumer<CommittedTurn> replyScheduler) {
        this(
                options,
                tasks,
                session,
                userdata,
                null,
                (turn, ignoredSpeculative) -> {
                    closeQuietly(ignoredSpeculative);
                    replyScheduler.accept(turn);
                });
    }

    /** Creates an engine sharing the session's single hook executor instance. */
    public PipelineEngine(
            SessionOptions options,
            TaskGroup tasks,
            AgentSession session,
            Map<String, Object> userdata,
            AgentHookExecutor hookExecutor,
            Consumer<CommittedTurn> replyScheduler) {
        this(
                options,
                tasks,
                session,
                userdata,
                hookExecutor,
                (turn, ignoredSpeculative) -> {
                    closeQuietly(ignoredSpeculative);
                    replyScheduler.accept(turn);
                });
    }

    /** Creates an engine supporting speculative LLM stream handoff to the reply scheduler. */
    public PipelineEngine(
            SessionOptions options,
            TaskGroup tasks,
            AgentSession session,
            Map<String, Object> userdata,
            AgentHookExecutor hookExecutor,
            BiConsumer<CommittedTurn, AsyncStream<LlmChunk>> replyScheduler) {
        this.options = Objects.requireNonNull(options, "options");
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.session = Objects.requireNonNull(session, "session");
        this.userdata = Objects.requireNonNull(userdata, "userdata");
        this.hookExecutor = hookExecutor;
        this.replyScheduler = Objects.requireNonNull(replyScheduler, "replyScheduler");
        this.preemptiveGeneration = new PreemptiveGeneration(tasks);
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
        this.speakingGeneration = -1L;
        this.closed.set(false);
        ProviderSet effective = ProviderSet.from(agent, options);
        this.providers = effective;
        this.controller = newController(effective);
        this.speechResults = new SpeechResults(context);
        this.speechEnvironment = new SpeechRun.Environment(
                options,
                tasks,
                audioOutput,
                textOutput,
                this::transitionSpeechState,
                this::reportProviderFailure);
        if (this.hookExecutor == null) {
            this.hookExecutor = new AgentHookExecutor(
                    session, tasks, context.events(), userdata);
        }
        if (audioInput != null && InputPump.needsInput(effective)) {
            this.inputPump = newInputPump();
            inputPump.start(agent, effective);
        }
    }

    /** Executes direct TTS text, echo fallback, or a streaming/speculative LLM reply off-loop. */
    @Override
    public void executeSpeech(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken) {
        Objects.requireNonNull(handle, "handle");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        Agent speechAgent = request.agent() == null ? context.agent() : request.agent();
        ChatContext speechContext = request.chatContext() == null
                ? context.chatContext()
                : request.chatContext();
        SpeechRun run = new SpeechRun(
                speechEnvironment, handle, request, cancellationToken, speechAgent, speechContext);
        long generation = handle.generation();
        Object existing = speechRuns.putIfAbsent(generation, run);
        if (existing != null) {
            speechRuns.remove(generation, NO_RUN);
            handle.interrupt();
            try {
                run.close();
            } catch (Throwable cleanupFailure) {
                reportProviderFailure(cleanupFailure);
            }
            return;
        }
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
                    && speechAgent.llmNode().isEmpty()
                    && request.speculativeLlmStream() == null;
            AgentState initialState = request.generateReply() && !echoReply
                    ? AgentState.THINKING
                    : AgentState.SPEAKING;
            if (!transitionSpeechState(handle, request, cancellationToken, initialState)) {
                selfInterrupted = handle.interrupt();
                return;
            }
            if (!activeSpeech.compareAndSet(null, run)) {
                selfInterrupted = handle.interrupt();
                return;
            }
            InterruptionOptions interruption = speechAgent.turnHandling()
                    .orElse(options.turnHandling())
                    .interruption();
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
            // B18: Wait bounded for captions only after ChatContext history has been committed.
            run.awaitCaptionOutput();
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
                clearActiveRun(run);
                if (closed.get() || !handle.isInterrupted() || selfInterrupted) {
                    speechRuns.remove(generation, run);
                }
                notifyAgentSpeechEnd(handle.generation());
                speechResults.markListening(handle, request);
                handle.publishCompleted();
            }
        }
    }

    /** Aborts providers, awaits the strong output barrier, commits prefix, then awaits captions. */
    @Override
    public void interruptActiveSpeech(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken) {
        long generation = handle.generation();
        Object existing = speechRuns.get(generation);
        if (existing == null) {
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
            return;
        }
        try {
            run.abort();
            AudioOutput output = audioOutput;
            PlaybackFinishedEvent playout = output == null
                    ? null
                    : output.clearBufferAndWait().join();
            // B18: Materialize PlaybackResult and commit ChatContext before caption I/O waits.
            PlaybackResult result = run.finishInterruptedPlayback(playout);
            if (result != null && result.interrupted()) {
                String committed = result.committedText();
                if (!committed.isEmpty()) {
                    speechResults.commitInterruptedAssistant(handle, request, committed);
                }
            }
            run.awaitCaptionOutput();
        } catch (CancellationException cancelled) {
            if (!closed.get()) {
                throw cancelled;
            }
        } catch (Throwable failure) {
            reportProviderFailure(failure);
            throw Exceptions.propagate(failure);
        } finally {
            speechRuns.remove(generation, INTERRUPTING);
            notifyAgentSpeechEnd(generation);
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

    /** Commits one buffered turn preserving its monotonic {@code turnId}. */
    @Override
    public CommittedTurn commitUserTurn() {
        ensureLoopAndOpen();
        return controller.commitUserTurnWithId()
                .map(completed -> commitText(completed.turnId(), completed.text()))
                .orElse(null);
    }

    /** Drops only uncommitted input and cancels any speculative pre-generation. */
    @Override
    public void clearUserTurn() {
        ensureLoopAndOpen();
        long turnId = controller.snapshot().turnId();
        preemptiveGeneration.cancel();
        controller.clearUserTurn();
        InputPump pump = inputPump;
        if (pump != null) {
            pump.resetEot(turnId);
        }
    }

    /** Fences old input, EOT inference, and speculative generation as soon as handoff starts. */
    @Override
    public void onHandoffStarted() {
        if (closed.get() || context == null) {
            return;
        }
        ensureLoop();
        handoffTransition = true;
        preemptiveGeneration.cancel();
        TurnController current = controller;
        long turnId = 0L;
        if (current != null) {
            turnId = current.snapshot().turnId();
            current.clearUserTurn();
        }
        InputPump pump = inputPump;
        if (pump != null) {
            pump.resetEot(turnId);
        }
    }

    /** Clears the handoff fence after a failed transition without disturbing newer work. */
    @Override
    public void onHandoffAborted() {
        handoffTransition = false;
    }

    /** Rebinds policy and provider resources for the new activity generation. */
    @Override
    public void onAgentChanged(Agent agent, long activityGeneration) {
        ensureLoopAndOpen();
        Agent nextAgent = Objects.requireNonNull(agent, "agent");
        if (activityGeneration < 0) {
            throw new IllegalArgumentException("activityGeneration must not be negative");
        }
        preemptiveGeneration.cancel();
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
                        newProviders.turnHandling(),
                        newProviders.stt() != null,
                        vadCapabilities(newProviders),
                        newProviders.sttOptions().language());
            }
            if (inputPump != null) {
                inputPump.reconfigure(nextAgent, newProviders);
            } else if (audioInput != null && InputPump.needsInput(newProviders)) {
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
                            previousProviders.turnHandling(),
                            previousProviders.stt() != null,
                            vadCapabilities(previousProviders),
                            previousProviders.sttOptions().language());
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

    /** Fences input/events, cancels speculative work, closes controller, and aborts active runs. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        preemptiveGeneration.close();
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

    /** Builds the v2 loop-confined controller wired to streaming EOT, pause/resume, and pre-gen. */
    private TurnController newController(ProviderSet effective) {
        return new TurnController(
                context.loop(),
                effective.mode(),
                effective.turnHandling(),
                options.userAwayTimeout(),
                effective.stt() != null,
                vadCapabilities(effective),
                AudioTimeline.DEFAULT_SAMPLE_RATE,
                effective.sttOptions().language(),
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
                        onAutomaticTurn(0L, text);
                    }

                    @Override
                    public void onTurnCompleted(long turnId, String text) {
                        onAutomaticTurn(turnId, text);
                    }

                    @Override
                    public CompletableFuture<Void> onBargeInAsync(long speechGeneration) {
                        return PipelineEngine.this.onBargeIn(speechGeneration);
                    }

                    @Override
                    public CompletableFuture<Void> onPauseCandidate(long speechGeneration) {
                        return PipelineEngine.this.onPauseCandidate(speechGeneration);
                    }

                    @Override
                    public void onResumeFalseInterruption(long speechGeneration) {
                        PipelineEngine.this.onResumeFalseInterruption(speechGeneration);
                    }

                    @Override
                    public CompletableFuture<Void> onConfirmInterruption(long speechGeneration) {
                        return PipelineEngine.this.onBargeIn(speechGeneration);
                    }

                    @Override
                    public void onBackchannelDetected(String text, OptionalDouble probability) {
                        context.events().emit(new SessionEvent.BackchannelDetected(
                                text, probability));
                    }

                    @Override
                    public void onEotPredicted(TurnDetector.Prediction prediction) {
                        context.events().emit(new SessionEvent.EotPredicted(
                                prediction.probability(),
                                prediction.threshold(),
                                prediction.inferenceDuration(),
                                prediction.model()));
                    }

                    @Override
                    public void onEotSkipped(String reason, String language) {
                        context.events().emit(new SessionEvent.EotPredictionSkipped(
                                reason, language));
                    }

                    @Override
                    public void onPreemptiveGeneration(
                            TurnController.PreemptiveGenerationEvent event) {
                        if (!closed.get() && !handoffTransition && agent != null
                                && providers != null) {
                            preemptiveGeneration.start(
                                    event,
                                    agent,
                                    providers,
                                    context.chatContext(),
                                    activityGeneration);
                        }
                    }

                    @Override
                    public void onPreemptiveStale(TurnController.PreemptiveStaleEvent event) {
                        preemptiveGeneration.onStale(event);
                    }
                },
                this::activeInterruption,
                this::startEotPrediction,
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

    /** Coordinates one streaming audio EOT prediction via {@link InputPump}'s detector stream. */
    private AutoCloseable startEotPrediction(
            EotPredictionRequest request, Consumer<EotOutcome> outcomeCallback) {
        ProviderSet currentProviders = providers;
        TurnDetector detector = currentProviders == null ? null : currentProviders.turnDetector();
        InputPump pump = inputPump;
        if (closed.get() || handoffTransition || detector == null || pump == null) {
            outcomeCallback.accept(EotOutcome.skipped("no_detector", request.language()));
            return () -> { };
        }
        long capturedActivity = activityGeneration;
        CancellationToken.Source token = CancellationToken.source();
        ChatContext recentContext = detector.capabilities().supportsChatContext()
                ? context.chatContext()
                : null;
        TurnDetector.PredictionRequest predictionRequest = new TurnDetector.PredictionRequest(
                request.requestId(),
                request.turnId(),
                request.speechRevision(),
                request.turnSamples(),
                request.language(),
                recentContext);
        CompletableFuture<TurnDetector.Prediction> future =
                pump.predictEot(predictionRequest, token);
        future.whenComplete((prediction, failure) -> {
            if (token.isCancelled() || closed.get() || activityGeneration != capturedActivity) {
                return;
            }
            if (failure != null) {
                Throwable cause = Exceptions.unwrap(failure);
                if (!(cause instanceof CancellationException)) {
                    outcomeCallback.accept(EotOutcome.failed(cause));
                }
                return;
            }
            if (prediction == null) {
                outcomeCallback.accept(EotOutcome.skipped("empty_prediction", request.language()));
                return;
            }
            outcomeCallback.accept(EotOutcome.completed(prediction));
        });
        return () -> {
            token.cancel();
            pump.cancelEotPrediction(request.requestId());
        };
    }

    private static Vad.Capabilities vadCapabilities(ProviderSet effective) {
        return effective.vad() == null
                ? new Vad.Capabilities(false, false, false)
                : effective.vad().capabilities();
    }

    private boolean transitionSpeechState(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken,
            AgentState state) {
        boolean transitioned = speechResults.transition(handle, request, cancellationToken, state);
        if (transitioned && state == AgentState.SPEAKING) {
            notifyAgentSpeechStart(handle.generation());
        }
        return transitioned;
    }

    private void notifyAgentSpeechStart(long speechGeneration) {
        try {
            if (context.loop().isOnLoop()) {
                applyAgentSpeechStart(speechGeneration);
            } else {
                context.loop().execute(() -> applyAgentSpeechStart(speechGeneration));
            }
        } catch (IllegalStateException closedLoop) {
            // Session close already fences controller and EOT state.
        }
    }

    private void applyAgentSpeechStart(long speechGeneration) {
        if (closed.get() || speakingGeneration == speechGeneration) {
            return;
        }
        speakingGeneration = speechGeneration;
        TurnController current = controller;
        if (current != null) {
            current.onAgentSpeechStart();
        }
        InputPump pump = inputPump;
        if (pump != null) {
            pump.onAgentSpeechStart();
        }
    }

    private void notifyAgentSpeechEnd(long speechGeneration) {
        try {
            if (context.loop().isOnLoop()) {
                applyAgentSpeechEnd(speechGeneration);
            } else {
                context.loop().execute(() -> applyAgentSpeechEnd(speechGeneration));
            }
        } catch (IllegalStateException closedLoop) {
            // Session close already fences controller and EOT state.
        }
    }

    private void applyAgentSpeechEnd(long speechGeneration) {
        if (speakingGeneration != speechGeneration) {
            return;
        }
        speakingGeneration = -1L;
        if (!closed.get()) {
            TurnController current = controller;
            if (current != null) {
                current.onAgentSpeechEnd();
            }
        }
        InputPump pump = inputPump;
        if (pump != null) {
            pump.onAgentSpeechEnd();
        }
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

    /**
     * Pauses active speech when pause/resume is supported; otherwise degrades safely to a normal
     * interruption barrier.
     */
    private CompletableFuture<Void> onPauseCandidate(long speechGeneration) {
        ActiveSpeechPolicy policy = activePolicy;
        if (closed.get()
                || policy == null
                || policy.generation() != speechGeneration
                || policy.handle().isDone()) {
            return CompletableFuture.completedFuture(null);
        }
        if (!policy.run().supportsPauseResume()) {
            return onBargeIn(speechGeneration);
        }
        if (!context.pauseCurrentSpeech()) {
            return onBargeIn(speechGeneration);
        }
        context.events().emit(new SessionEvent.FalseInterruptionDetected(speechGeneration));
        return policy.run().pausePlayout().handle((ignored, failure) -> {
            if (failure != null && !closed.get()) {
                reportProviderFailure(failure);
            }
            return null;
        });
    }

    private void onResumeFalseInterruption(long speechGeneration) {
        ActiveSpeechPolicy policy = activePolicy;
        if (closed.get()
                || policy == null
                || policy.generation() != speechGeneration
                || policy.handle().isDone()) {
            return;
        }
        if (!context.resumeCurrentSpeech()) {
            return;
        }
        policy.run().resumePlayout().whenComplete((ignored, failure) -> {
            if (failure != null && !closed.get()) {
                reportProviderFailure(failure);
            }
        });
        context.events().emit(new SessionEvent.FalseInterruptionResumed(speechGeneration));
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

    /** Routes VAD events to both the controller and EOT stream with accurate turn boundaries. */
    private void onVadEvent(VadEvent event) {
        if (handoffTransition) {
            return;
        }
        TurnController current = controller;
        if (current == null) {
            return;
        }
        InputPump pump = inputPump;
        if (event.type() == VadEvent.Type.START_OF_SPEECH) {
            current.onVadEvent(event);
            if (pump != null) {
                TurnSnapshot snap = current.snapshot();
                pump.onUserSpeechStart(new TurnDetector.SpeechBoundary(
                        snap.turnId(),
                        snap.speechRevision(),
                        event.sampleIndex(),
                        event.timestamp()));
            }
        } else if (event.type() == VadEvent.Type.END_OF_SPEECH) {
            TurnSnapshot snap = current.snapshot();
            if (pump != null) {
                pump.onUserSpeechEnd(new TurnDetector.SpeechBoundary(
                        snap.turnId(),
                        snap.speechRevision(),
                        event.sampleIndex(),
                        event.timestamp()));
            }
            current.onVadEvent(event);
        } else {
            current.onVadEvent(event);
        }
    }

    private void onSttEvent(SpeechEvent event, String language) {
        if (handoffTransition) {
            return;
        }
        TurnController current = controller;
        if (current != null) {
            current.onSttEvent(event, language);
        }
    }

    /**
     * Commits an automatic turn once, matches any pre-generated speculative LLM stream against the
     * pre-commit snapshot, and forwards the turn in {@code turnId}-serialized hook order (B26).
     */
    private void onAutomaticTurn(long turnId, String text) {
        ensureLoopAndOpen();
        if (handoffTransition) {
            preemptiveGeneration.cancel();
            return;
        }
        ChatContext preCommitContext = context.chatContext();
        CommittedTurn turn = commitText(turnId, text);
        if (turn == null) {
            preemptiveGeneration.cancel();
            return;
        }
        AsyncStream<LlmChunk> speculative = preemptiveGeneration.consumeIfMatching(
                turn.activityGeneration(), turn.agent().id(), text, preCommitContext)
                .orElse(null);
        invokeUserTurn(turn).whenComplete((outcome, failure) -> {
            if (failure != null) {
                closeQuietly(speculative);
                reportProviderFailure(failure);
                return;
            }
            if (outcome == HookOutcome.PROCEED && !closed.get()) {
                try {
                    replyScheduler.accept(turn, speculative);
                } catch (Throwable schedulingFailure) {
                    closeQuietly(speculative);
                    reportProviderFailure(schedulingFailure);
                }
            } else {
                closeQuietly(speculative);
            }
        });
    }

    /** Appends exactly one user message on-loop and captures the resulting immutable snapshot. */
    private CommittedTurn commitText(long turnId, String text) {
        ChatMessage message = ChatMessage.user(text);
        if (!context.commitUserMessage(message, activityGeneration)) {
            return null;
        }
        return new CommittedTurn(agent, message, context.chatContext(), activityGeneration, turnId);
    }

    private void reportProviderFailure(Throwable failure) {
        if (!closed.get() && context != null) {
            context.events().emit(new SessionEvent.ErrorOccurred(Exceptions.unwrap(failure)));
        }
    }

    private void clearActiveRun(SpeechRun run) {
        activeSpeech.compareAndSet(run, null);
        clearActivePolicy(run);
    }

    private void clearActivePolicy(SpeechRun run) {
        ActiveSpeechPolicy policy = activePolicy;
        if (policy != null && policy.run() == run) {
            activePolicy = null;
        }
    }

    private void closeController() {
        TurnController current = controller;
        controller = null;
        if (current != null) {
            current.close();
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable ignored) {
            // Speculative stream teardown is best-effort.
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

    /** Immutable policy snapshot used by loop-side barge-in evaluation and off-loop input filtering. */
    private record ActiveSpeechPolicy(
            long generation,
            InterruptionOptions interruption,
            boolean allowInterruptions,
            DefaultSpeechHandle handle,
            SpeechRun run) {
    }
}
