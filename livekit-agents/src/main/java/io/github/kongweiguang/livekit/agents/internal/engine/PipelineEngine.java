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
import io.github.kongweiguang.livekit.agents.internal.engine.AgentHookExecutor.UserTurnReservation;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.internal.roomio.ParticipantAudioOutput;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.PlaybackResult;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.internal.turn.InputPump;
import io.github.kongweiguang.livekit.agents.internal.turn.PreemptiveGeneration;
import io.github.kongweiguang.livekit.agents.internal.turn.PreemptiveGeneration.SpeculativeMatch;
import io.github.kongweiguang.livekit.agents.internal.turn.ProviderSet;
import io.github.kongweiguang.livekit.agents.internal.turn.ReplySnapshot;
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
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.OptionalDouble;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

/**
 * Single streaming/manual voice engine coordinating loop-confined turns, streaming audio EOT,
 * false-interruption pause/resume, side-effect-free speculative generation, and bounded
 * virtual-thread workers.
 *
 * <p>Provider calls and external hooks never run on the session loop. History and state results
 * return to that loop fenced by activity, speech, and turn generations before becoming visible.
 * Caption output waits are isolated after authoritative {@link PlaybackResult} history commits
 * (B18). Per-generation speech execution slots use typed {@link SpeechExecutionSlot} state cleaned
 * deterministically when {@code SpeechScheduler} finalizes each generation.
 */
public final class PipelineEngine implements TurnEngine {
    private final SessionOptions options;
    private final TaskGroup tasks;
    private final AgentSession session;
    private final Map<String, Object> userdata;
    private final BiConsumer<CommittedTurn, SpeculativeMatch> replyScheduler;
    private final PreemptiveGeneration preemptiveGeneration;
    private final AtomicBoolean closed = new AtomicBoolean(true);
    private final AtomicReference<SpeechRun> activeSpeech = new AtomicReference<>();
    private final ConcurrentHashMap<Long, SpeechExecutionSlot> speechSlots =
            new ConcurrentHashMap<>();
    private volatile ActiveSpeechPolicy activePolicy;
    private volatile LongConsumer outputBarrierRecovery = ignored -> { };
    private volatile boolean syncTranscription = true;

    private Context context;
    private Agent agent;
    private ProviderSet providers;
    private AudioInput audioInput;
    private AudioOutput audioOutput;
    private AutoCloseable recoveryRegistration;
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
                (turn, ignoredMatch) -> {
                    closeQuietly(ignoredMatch == null ? null : ignoredMatch.stream());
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
                (turn, ignoredMatch) -> {
                    closeQuietly(ignoredMatch == null ? null : ignoredMatch.stream());
                    replyScheduler.accept(turn);
                });
    }

    /** Creates an engine supporting validated speculative match handoff to the reply scheduler. */
    public PipelineEngine(
            SessionOptions options,
            TaskGroup tasks,
            AgentSession session,
            Map<String, Object> userdata,
            AgentHookExecutor hookExecutor,
            BiConsumer<CommittedTurn, SpeculativeMatch> replyScheduler) {
        this.options = Objects.requireNonNull(options, "options");
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.session = Objects.requireNonNull(session, "session");
        this.userdata = Objects.requireNonNull(userdata, "userdata");
        this.hookExecutor = hookExecutor;
        this.replyScheduler = Objects.requireNonNull(replyScheduler, "replyScheduler");
        this.preemptiveGeneration = new PreemptiveGeneration(tasks);
    }

    /**
     * Installs the epoch-aware loop-confined callback that lifts the scheduler output barrier after
     * recovery (P0-01 / P0-A / B17).
     */
    public void setOutputBarrierRecovery(LongConsumer recoveryCallback) {
        this.outputBarrierRecovery = recoveryCallback == null ? ignored -> { } : recoveryCallback;
    }

    /** Returns the active output source's monotonic recovery epoch, or {@code 0L} when absent. */
    public long currentOutputEpoch() {
        AudioOutput output = audioOutput;
        return output == null ? 0L : output.currentOutputEpoch();
    }

    /** Sets whether captions pace against playhead (from {@code RoomOptions.syncTranscription}). */
    public void setSyncTranscription(boolean syncTranscription) {
        this.syncTranscription = syncTranscription;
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
        AudioOutput effectiveOutput = wrapAudioOutput(audioOutput);
        this.audioOutput = effectiveOutput;
        this.activityGeneration = context.activityGeneration();
        this.handoffTransition = false;
        this.speakingGeneration = -1L;
        this.closed.set(false);
        ProviderSet effective = ProviderSet.from(agent, options);
        this.providers = effective;
        this.controller = newController(effective);
        this.speechResults = new SpeechResults(context);
        // P1-L: Share one ordered caption tail across runs so interrupted writes never bleed.
        io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptOutputTail sharedTail =
                new io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptOutputTail(
                        textOutput,
                        io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptOutputTail.DEFAULT_AWAIT_TIMEOUT,
                        this::reportProviderFailure);
        this.speechEnvironment = new SpeechRun.Environment(
                options,
                tasks,
                effectiveOutput,
                textOutput,
                this::transitionSpeechState,
                this::reportProviderFailure,
                syncTranscription,
                context::chatContext,
                sharedTail);
        if (this.hookExecutor == null) {
            this.hookExecutor = new AgentHookExecutor(
                    session, tasks, context.events(), userdata);
        }
        // P0-01: Wire end-to-end audio recovery outcomes into scheduler fence & fatal termination.
        closeQuietly(this.recoveryRegistration);
        this.recoveryRegistration = effectiveOutput == null
                ? null
                : effectiveOutput.onRecoveryOutcome(this::onAudioRecoveryOutcome);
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
        SpeechExecutionSlot slot = speechSlots.computeIfAbsent(
                generation, ignored -> new SpeechExecutionSlot());
        if (!slot.tryStart(run)) {
            speechSlots.remove(generation, slot);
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
                    && request.speculativeLlmStream() == null
                    && request.speculativeMatch() == null;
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
                boolean removeSlot = closed.get() || !handle.isInterrupted() || selfInterrupted;
                slot.markExecutionFinished(removeSlot);
                if (removeSlot) {
                    speechSlots.remove(generation, slot);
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
        if (closed.get()) {
            return;
        }
        SpeechExecutionSlot slot = speechSlots.computeIfAbsent(
                generation, ignored -> new SpeechExecutionSlot());
        SpeechRun run = slot.claimForInterrupt();
        if (run == null) {
            if (closed.get()) {
                speechSlots.remove(generation, slot);
            }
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
            slot.markDone();
            speechSlots.remove(generation, slot);
            notifyAgentSpeechEnd(generation);
            SpeechRun active = activeSpeech.get();
            if (active == run) {
                clearActiveRun(run);
            }
        }
    }

    /** Deterministically releases any residual execution slot once the scheduler finalizes a run. */
    @Override
    public void onSpeechFinalized(long speechGeneration) {
        speechSlots.remove(speechGeneration);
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

    /** Fences old input, queued hooks, EOT inference, and speculative generation at handoff start. */
    @Override
    public void onHandoffStarted() {
        if (closed.get() || context == null) {
            return;
        }
        ensureLoop();
        handoffTransition = true;
        preemptiveGeneration.cancel();
        if (hookExecutor != null) {
            hookExecutor.cancelQueuedForHandoff();
        }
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

    /** Fences input/events, cancels speculative/hook work, closes controller, and aborts runs. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        closeQuietly(recoveryRegistration);
        recoveryRegistration = null;
        preemptiveGeneration.close();
        if (hookExecutor != null) {
            hookExecutor.close();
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
        List<SpeechRun> closingRuns = speechSlots.values().stream()
                .map(SpeechExecutionSlot::currentRun)
                .filter(Objects::nonNull)
                .toList();
        speechSlots.clear();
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

    /** Reserves a serialized user-turn hook slot atomically at commit time (P0-09). */
    public UserTurnReservation reserveUserTurn(CommittedTurn turn) {
        if (closed.get() || hookExecutor == null) {
            return null;
        }
        return hookExecutor.reserveUserTurn(turn);
    }

    /** Dispatches a previously reserved user-turn hook off-loop. */
    public CompletableFuture<HookOutcome> invokeUserTurn(UserTurnReservation reservation) {
        if (closed.get() || reservation == null) {
            return CompletableFuture.completedFuture(HookOutcome.STOP);
        }
        return hookExecutor.invokeUserTurn(reservation);
    }

    /** Runs one user-turn hook off-loop; StopResponse is silent control flow, never an error. */
    public CompletableFuture<HookOutcome> invokeUserTurn(CommittedTurn turn) {
        if (closed.get()) {
            return CompletableFuture.completedFuture(HookOutcome.STOP);
        }
        return hookExecutor.invokeUserTurn(turn);
    }

    /** Handles native audio recovery outcomes on the session loop (P0-01 / B17). */
    private void onAudioRecoveryOutcome(AudioOutput.RecoveryOutcome outcome) {
        if (outcome == null || closed.get() || context == null) {
            return;
        }
        try {
            context.loop().execute(() -> {
                if (closed.get()) {
                    return;
                }
                if (outcome.recovered()) {
                    outputBarrierRecovery.accept(outcome.epoch());
                } else {
                    Throwable cause = outcome.cause() == null
                            ? new IllegalStateException("Audio output recovery failed")
                            : Exceptions.unwrap(outcome.cause());
                    context.requestFatalClose(cause);
                }
            });
        } catch (IllegalStateException closedLoop) {
            // Loop already closed; terminal teardown owns cleanup.
        }
    }

    /** Degrades {@link TurnController} to VAD mode when {@code TurnMode.AUTO} EOT open fails (P0-07). */
    private void onEotDegradedToVad() {
        if (closed.get() || controller == null || providers == null) {
            return;
        }
        if (providers.turnHandling().turnMode() != TurnMode.AUTO
                || providers.vad() == null) {
            return;
        }
        controller.reconfigure(
                TurnMode.VAD,
                providers.turnHandling(),
                providers.stt() != null,
                vadCapabilities(providers),
                providers.sttOptions().language());
    }

    /** Builds the v2 loop-confined controller wired to streaming EOT, pause/resume, and pre-gen. */
    private TurnController newController(ProviderSet effective) {
        TurnController created = new TurnController(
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
                        onAutomaticTurn(0L, 0L, 0L, text);
                    }

                    @Override
                    public void onTurnCompleted(long turnId, String text) {
                        onAutomaticTurn(turnId, 0L, 0L, text);
                    }

                    @Override
                    public void onTurnCompleted(
                            long turnId,
                            long speechRevision,
                            long transcriptRevision,
                            String text) {
                        onAutomaticTurn(turnId, speechRevision, transcriptRevision, text);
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

                    @Override
                    public void onCancelSpeculative() {
                        preemptiveGeneration.cancel();
                    }
                },
                this::activeInterruption,
                this::startEotPrediction,
                options.clock());
        // P1-04: Anchor endpointing deadlines to the monotonic normalized input sample clock.
        created.setSampleClock(sampleIndex -> {
            InputPump pump = inputPump;
            return pump == null ? null : pump.sampleToInstant(sampleIndex);
        });
        // P2-04: Feed remaining queued/in-flight output duration for backchannelBoundaryEnd.
        created.setRemainingAgentAudioSupplier(() -> {
            AudioOutput output = audioOutput;
            return output == null ? Duration.ZERO : output.queuedDuration();
        });
        return created;
    }

    /** Creates the shared input pump bound to the session loop, task group, and session clock. */
    private InputPump newInputPump() {
        return new InputPump(
                context.loop(),
                tasks,
                audioInput,
                this::onVadEvent,
                this::onSttEvent,
                this::reportProviderFailure,
                this::shouldDiscardInputAudio,
                options.clock(),
                this::onEotDegradedToVad);
    }

    /** Coordinates one streaming audio EOT prediction via {@link InputPump}'s EOT actor. */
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

    /** Routes VAD events to both the controller and EOT actor using relative media coordinates (P1-02). */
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
                long sample = Math.max(0L, event.sampleIndex());
                Duration elapsed = relativeElapsed(sample, event.timestamp());
                pump.onUserSpeechStart(new TurnDetector.SpeechBoundary(
                        snap.turnId(),
                        snap.speechRevision(),
                        sample,
                        elapsed));
            }
        } else if (event.type() == VadEvent.Type.END_OF_SPEECH) {
            TurnSnapshot snap = current.snapshot();
            if (pump != null) {
                long silenceSamples = AudioTimeline.toSamples(
                        !event.silenceDuration().isZero()
                                ? event.silenceDuration()
                                : event.rawAccumulatedSilence(),
                        AudioTimeline.DEFAULT_SAMPLE_RATE);
                long endSample = Math.max(0L, event.sampleIndex() - silenceSamples);
                Duration elapsed = relativeElapsed(endSample, event.timestamp());
                pump.onUserSpeechEnd(new TurnDetector.SpeechBoundary(
                        snap.turnId(),
                        snap.speechRevision(),
                        endSample,
                        elapsed));
            }
            current.onVadEvent(event);
        } else {
            current.onVadEvent(event);
        }
    }

    private static Duration relativeElapsed(long sampleIndex, Duration fallbackTimestamp) {
        if (sampleIndex > 0) {
            return AudioTimeline.toDuration(sampleIndex, AudioTimeline.DEFAULT_SAMPLE_RATE);
        }
        return fallbackTimestamp == null || fallbackTimestamp.isNegative()
                ? Duration.ZERO
                : fallbackTimestamp;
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
     * Commits an automatic turn once, claims any speculative match via strict 8-field
     * {@link ReplySnapshot} validation, reserves the hook slot atomically on-loop, and forwards the
     * turn in commit-serialized order (P0-09, P1-11, B26).
     */
    private void onAutomaticTurn(
            long turnId, long speechRevision, long transcriptRevision, String text) {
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
        ReplySnapshot expected = ReplySnapshot.of(
                turnId,
                speechRevision,
                transcriptRevision,
                turn.activityGeneration(),
                turn.agent().id(),
                turn.agent().instructions(),
                text,
                preCommitContext);
        SpeculativeMatch speculative = preemptiveGeneration.claimIfMatching(expected).orElse(null);
        // P0-09: Reserve hook serialization slot atomically on the session loop at commit time.
        UserTurnReservation reservation = reserveUserTurn(turn);
        invokeUserTurn(reservation).whenComplete((outcome, failure) -> {
            if (failure != null) {
                closeQuietly(speculative == null ? null : speculative.stream());
                reportProviderFailure(failure);
                return;
            }
            if (outcome == HookOutcome.PROCEED && !closed.get()) {
                try {
                    replyScheduler.accept(turn, speculative);
                } catch (Throwable schedulingFailure) {
                    closeQuietly(speculative == null ? null : speculative.stream());
                    reportProviderFailure(schedulingFailure);
                }
            } else {
                closeQuietly(speculative == null ? null : speculative.stream());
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
            // Best-effort teardown.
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

    /**
     * Typed per-generation execution slot replacing untyped sentinel objects (P0-05 / Section 7.2).
     *
     * <p>Coordinates {@code executeSpeech} and {@code interruptActiveSpeech} so an interrupt
     * arriving early fences the run, and an interrupt arriving after start claims the run for the
     * output barrier before cleanup can remove the slot.
     */
    private static final class SpeechExecutionSlot {
        private enum Phase {
            EMPTY,
            RESERVED_NO_RUN,
            RUNNING,
            INTERRUPTING,
            DONE
        }

        private final java.util.concurrent.locks.ReentrantLock lock =
                new java.util.concurrent.locks.ReentrantLock();
        private Phase phase = Phase.EMPTY;
        private SpeechRun run;

        private boolean tryStart(SpeechRun candidate) {
            lock.lock();
            try {
                if (phase == Phase.EMPTY) {
                    phase = Phase.RUNNING;
                    run = candidate;
                    return true;
                }
                if (phase == Phase.RESERVED_NO_RUN) {
                    phase = Phase.DONE;
                }
                return false;
            } finally {
                lock.unlock();
            }
        }

        private SpeechRun claimForInterrupt() {
            lock.lock();
            try {
                if (phase == Phase.EMPTY) {
                    phase = Phase.RESERVED_NO_RUN;
                    return null;
                }
                if (phase == Phase.RUNNING && run != null) {
                    phase = Phase.INTERRUPTING;
                    return run;
                }
                return null;
            } finally {
                lock.unlock();
            }
        }

        private void markExecutionFinished(boolean clearRun) {
            lock.lock();
            try {
                if (phase == Phase.RUNNING && clearRun) {
                    phase = Phase.DONE;
                    run = null;
                }
            } finally {
                lock.unlock();
            }
        }

        private void markDone() {
            lock.lock();
            try {
                phase = Phase.DONE;
                run = null;
            } finally {
                lock.unlock();
            }
        }

        private SpeechRun currentRun() {
            lock.lock();
            try {
                return run;
            } finally {
                lock.unlock();
            }
        }
    }

    /** Wraps custom outputs with a lock-serialized segment generation fence (P0-E). */
    private static AudioOutput wrapAudioOutput(AudioOutput raw) {
        if (raw == null
                || raw instanceof ParticipantAudioOutput
                || raw instanceof GenerationFencedAudioOutput) {
            return raw;
        }
        return new GenerationFencedAudioOutput(raw);
    }

    /**
     * Runtime-owned generation gate for custom {@link AudioOutput} implementations that do not
     * enforce segment generations natively (P0-E). Serializes frame/flush admission with clear
     * revocation under a single {@link ReentrantLock} so suspended old TTS workers cannot submit
     * post-clear audio.
     */
    private static final class GenerationFencedAudioOutput implements AudioOutput {
        private final AudioOutput delegate;
        private final ReentrantLock gateLock = new ReentrantLock();
        private long activeGeneration;
        private long activeDelegateGeneration;
        private long lastRevokedGeneration = -1L;

        private GenerationFencedAudioOutput(AudioOutput delegate) {
            this.delegate = Objects.requireNonNull(delegate, "delegate");
        }

        @Override
        public int sampleRate() {
            return delegate.sampleRate();
        }

        @Override
        public int numChannels() {
            return delegate.numChannels();
        }

        @Override
        public long currentOutputEpoch() {
            return delegate.currentOutputEpoch();
        }

        @Override
        public CompletableFuture<Void> captureFrame(
                io.github.kongweiguang.livekit.rtc.audio.AudioFrame frame) {
            long delegateGen;
            long capturedGen;
            gateLock.lock();
            try {
                if (activeGeneration <= lastRevokedGeneration) {
                    return rejectedFuture(activeGeneration);
                }
                capturedGen = activeGeneration;
                delegateGen = activeDelegateGeneration;
            } finally {
                gateLock.unlock();
            }
            return invokeFencedCapture(frame, capturedGen, delegateGen);
        }

        @Override
        public CompletableFuture<Void> captureFrame(
                io.github.kongweiguang.livekit.rtc.audio.AudioFrame frame, long generation) {
            long delegateGen;
            gateLock.lock();
            try {
                if (generation != activeGeneration || generation <= lastRevokedGeneration) {
                    return rejectedFuture(generation);
                }
                delegateGen = activeDelegateGeneration;
            } finally {
                gateLock.unlock();
            }
            return invokeFencedCapture(frame, generation, delegateGen);
        }

        private CompletableFuture<Void> invokeFencedCapture(
                io.github.kongweiguang.livekit.rtc.audio.AudioFrame frame,
                long expectedGeneration,
                long delegateGen) {
            // Re-check outside lock avoidance: never hold gateLock across a blocking delegate call
            // so clearBufferAndWait() can always unblock a stalled captureFrame() (P1-M).
            if (isRevoked(expectedGeneration)) {
                return rejectedFuture(expectedGeneration);
            }
            return delegate.captureFrame(frame, delegateGen);
        }

        @Override
        public CompletableFuture<Void> flush() {
            long delegateGen;
            long capturedGen;
            gateLock.lock();
            try {
                if (activeGeneration <= lastRevokedGeneration) {
                    return rejectedFuture(activeGeneration);
                }
                capturedGen = activeGeneration;
                delegateGen = activeDelegateGeneration;
            } finally {
                gateLock.unlock();
            }
            if (isRevoked(capturedGen)) {
                return rejectedFuture(capturedGen);
            }
            return delegate.flush(delegateGen);
        }

        @Override
        public CompletableFuture<Void> flush(long generation) {
            long delegateGen;
            gateLock.lock();
            try {
                if (generation != activeGeneration || generation <= lastRevokedGeneration) {
                    return rejectedFuture(generation);
                }
                delegateGen = activeDelegateGeneration;
            } finally {
                gateLock.unlock();
            }
            if (isRevoked(generation)) {
                return rejectedFuture(generation);
            }
            return delegate.flush(delegateGen);
        }

        private boolean isRevoked(long generation) {
            gateLock.lock();
            try {
                return generation != activeGeneration || generation <= lastRevokedGeneration;
            } finally {
                gateLock.unlock();
            }
        }

        @Override
        public CompletableFuture<Void> clearQueue() {
            gateLock.lock();
            try {
                lastRevokedGeneration = Math.max(lastRevokedGeneration, activeGeneration);
            } finally {
                gateLock.unlock();
            }
            return delegate.clearQueue();
        }

        @Override
        public CompletableFuture<PlaybackFinishedEvent> clearBufferAndWait() {
            gateLock.lock();
            try {
                lastRevokedGeneration = Math.max(lastRevokedGeneration, activeGeneration);
            } finally {
                gateLock.unlock();
            }
            return delegate.clearBufferAndWait();
        }

        @Override
        public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
            return delegate.waitForPlayout();
        }

        @Override
        public void beginSegment() {
            long delegateGen = delegate.beginSegmentGeneration();
            gateLock.lock();
            try {
                activeGeneration = Math.max(activeGeneration + 1L, Math.max(0L, delegateGen));
                activeDelegateGeneration = delegateGen;
            } finally {
                gateLock.unlock();
            }
        }

        @Override
        public long beginSegmentGeneration() {
            long delegateGen = delegate.beginSegmentGeneration();
            gateLock.lock();
            try {
                activeGeneration = Math.max(activeGeneration + 1L, Math.max(0L, delegateGen));
                activeDelegateGeneration = delegateGen;
                return activeGeneration;
            } finally {
                gateLock.unlock();
            }
        }

        @Override
        public boolean supportsPauseResume() {
            return delegate.supportsPauseResume();
        }

        @Override
        public CompletableFuture<PlaybackFinishedEvent> pausePlayout() {
            return delegate.pausePlayout();
        }

        @Override
        public CompletableFuture<Void> resumePlayout() {
            return delegate.resumePlayout();
        }

        @Override
        public boolean supportsPlayheadReporting() {
            return delegate.supportsPlayheadReporting();
        }

        @Override
        public Duration playedDuration() {
            return delegate.playedDuration();
        }

        @Override
        public Duration queuedDuration() {
            return delegate.queuedDuration();
        }

        @Override
        public AutoCloseable onPlayhead(Consumer<Duration> listener) {
            return delegate.onPlayhead(listener);
        }

        @Override
        public AutoCloseable onRecoveryOutcome(Consumer<RecoveryOutcome> listener) {
            return delegate.onRecoveryOutcome(listener);
        }

        @Override
        public void close() {
            delegate.close();
        }

        private static CompletableFuture<Void> rejectedFuture(long generation) {
            return CompletableFuture.failedFuture(
                    new CancellationException(
                            "Audio output segment generation revoked: " + generation));
        }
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
