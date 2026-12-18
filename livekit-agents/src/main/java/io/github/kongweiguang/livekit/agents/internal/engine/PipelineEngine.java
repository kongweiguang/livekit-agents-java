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
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Streaming voice engine coordinating loop-confined turns and bounded virtual-thread data workers.
 *
 * <p>Provider calls and external hooks never run on the session loop. History and state results
 * return to that loop and are fenced by activity and speech generations before becoming visible.
 */
public final class PipelineEngine implements TurnEngine {
    private final SessionOptions options;
    private final TaskGroup tasks;
    private final AgentSession session;
    private final Map<String, Object> userdata;
    private final Consumer<CommittedTurn> replyScheduler;
    private final AtomicBoolean closed = new AtomicBoolean(true);
    private final AtomicReference<SpeechRun> activeSpeech = new AtomicReference<>();

    private Context context;
    private Agent agent;
    private AudioOutput audioOutput;
    private TurnController controller;
    private InputPump inputPump;
    private UserTurnHooks userTurnHooks;
    private SpeechRun.Environment speechEnvironment;
    private SpeechResults speechResults;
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
        this.audioOutput = audioOutput;
        this.activityGeneration = context.activityGeneration();
        this.closed.set(false);
        ProviderSet providers = ProviderSet.from(agent, options);
        this.controller = newController(providers);
        this.speechResults = new SpeechResults(context);
        this.speechEnvironment = new SpeechRun.Environment(
                options,
                tasks,
                audioOutput,
                textOutput,
                speechResults::transition,
                this::reportProviderFailure);
        this.userTurnHooks = new UserTurnHooks(
                tasks, session, userdata, context.events(), closed::get);
        if (audioInput != null && (providers.vad() != null || providers.stt() != null)) {
            this.inputPump = new InputPump(
                    context.loop(),
                    tasks,
                    audioInput,
                    this::onVadEvent,
                    this::onSttEvent,
                    this::reportProviderFailure);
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
        if (!activeSpeech.compareAndSet(null, run)) {
            handle.interrupt();
            run.close();
            return;
        }
        try {
            String assistantText = request.generateReply() ? run.generateReply() : run.say();
            if (!assistantText.isBlank() && !handle.isDone() && !cancellationToken.isCancelled()) {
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
                activeSpeech.compareAndSet(run, null);
                speechResults.markListening(handle, request);
            }
        }
    }

    /** Aborts provider work and invokes the output owner's explicit interruption barrier. */
    @Override
    public void interruptActiveSpeech(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken) {
        SpeechRun run = activeSpeech.get();
        if (run != null) {
            run.abort();
        }
        AudioOutput output = audioOutput;
        if (output != null) {
            try {
                output.clearQueue().join();
            } catch (CancellationException ignored) {
                // Interruption is already the requested terminal state.
            } catch (Throwable failure) {
                reportProviderFailure(failure);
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

    /**
     * Fences pending input to the new activity. Long-lived audio streams intentionally remain
     * alive across handoff; provider-node rebinding is a Phase 5 handoff responsibility.
     */
    @Override
    public void onAgentChanged(Agent agent, long activityGeneration) {
        ensureLoopAndOpen();
        this.agent = Objects.requireNonNull(agent, "agent");
        if (activityGeneration < 0) {
            throw new IllegalArgumentException("activityGeneration must not be negative");
        }
        this.activityGeneration = activityGeneration;
        controller.clearUserTurn();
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
                });
    }

    private void onVadEvent(io.github.kongweiguang.livekit.agents.model.Vad.VadEvent event) {
        TurnController current = controller;
        if (current != null) {
            current.onVadEvent(event);
        }
    }

    private void onSttEvent(
            io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent event, String language) {
        TurnController current = controller;
        if (current != null) {
            current.onSttEvent(event, language);
        }
    }

    /** Commits an automatic turn once, then sequences its hook and optional reply off-loop. */
    private void onAutomaticTurn(String text) {
        ensureLoopAndOpen();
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

}
