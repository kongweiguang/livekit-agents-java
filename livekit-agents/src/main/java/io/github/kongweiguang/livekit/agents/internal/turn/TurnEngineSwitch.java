/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.engine.AgentHookExecutor;
import io.github.kongweiguang.livekit.agents.internal.engine.BasicTurnEngine;
import io.github.kongweiguang.livekit.agents.internal.engine.PipelineEngine;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.agents.internal.turn.UserTurnHooks.HookOutcome;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/** Stable scheduler seam that selects Basic or Pipeline once during session startup. */
public final class TurnEngineSwitch implements TurnEngine {
    private final SessionOptions options;
    private final TaskGroup tasks;
    private final AgentSession session;
    private final Map<String, Object> userdata;
    private final AgentHookExecutor hookExecutor;
    private final Consumer<CommittedTurn> replyScheduler;

    private volatile TurnEngine delegate;
    private volatile PipelineEngine pipeline;

    public TurnEngineSwitch(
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
        this.hookExecutor = Objects.requireNonNull(hookExecutor, "hookExecutor");
        this.replyScheduler = Objects.requireNonNull(replyScheduler, "replyScheduler");
    }

    /** Selects exactly one engine for the session lifetime, avoiding in-flight delegate swaps. */
    public void select(Agent candidate) {
        TurnEngine previous = delegate;
        delegate = null;
        pipeline = null;
        if (previous != null) {
            previous.close();
        }
        if (requiresPipeline(candidate)) {
            PipelineEngine selected = new PipelineEngine(
                    options, tasks, session, userdata, replyScheduler);
            pipeline = selected;
            delegate = selected;
        } else {
            delegate = new BasicTurnEngine();
        }
    }

    public boolean isPipeline() {
        PipelineEngine current = pipeline;
        return current != null && delegate == current;
    }

    public CompletableFuture<HookOutcome> invokeUserTurn(CommittedTurn turn) {
        PipelineEngine current = pipeline;
        if (current != null && delegate == current) {
            return current.invokeUserTurn(turn);
        }
        return hookExecutor.invokeUserTurn(turn).thenApply(ignored -> HookOutcome.PROCEED);
    }

    /** Runs a manual commit hook and schedules a reply only for provider-backed sessions. */
    public CompletableFuture<Void> commitManualTurn(CommittedTurn turn) {
        return invokeUserTurn(turn).thenCompose(outcome -> {
            if (outcome == HookOutcome.PROCEED && isPipeline()) {
                replyScheduler.accept(turn);
            }
            return CompletableFuture.completedFuture(null);
        });
    }

    /** Returns a terminal handle when an explicit reply is suppressed by its user-turn hook. */
    public static DefaultSpeechHandle stoppedSpeech() {
        DefaultSpeechHandle handle = new DefaultSpeechHandle(
                "speech-stopped-" + UUID.randomUUID(), 0, true);
        handle.accept();
        handle.authorize();
        handle.markRunning();
        handle.interrupt();
        return handle;
    }

    private boolean requiresPipeline(Agent candidate) {
        if (candidate.turnMode().orElse(options.turnMode()) != TurnMode.MANUAL) {
            return true;
        }
        return candidate.vad().isPresent() || options.vad().isPresent()
                || candidate.stt().isPresent() || options.stt().isPresent()
                || candidate.llm().isPresent() || options.llm().isPresent()
                || candidate.tts().isPresent() || options.tts().isPresent();
    }

    private TurnEngine delegate() {
        TurnEngine current = delegate;
        if (current == null) {
            throw new IllegalStateException("Turn engine has not been selected");
        }
        return current;
    }

    @Override
    public void start(Context context, Agent agent, AudioInput audioInput,
            AudioOutput audioOutput, TextOutput textOutput) {
        delegate().start(context, agent, audioInput, audioOutput, textOutput);
    }

    @Override
    public void executeSpeech(DefaultSpeechHandle handle, SpeechRequest request,
            CancellationToken cancellationToken) {
        delegate().executeSpeech(handle, request, cancellationToken);
    }

    @Override
    public void interruptActiveSpeech(DefaultSpeechHandle handle, SpeechRequest request,
            CancellationToken cancellationToken) {
        delegate().interruptActiveSpeech(handle, request, cancellationToken);
    }

    @Override
    public void onUserTextInput(String text) {
        delegate().onUserTextInput(text);
    }

    @Override
    public CommittedTurn commitUserTurn() {
        return delegate().commitUserTurn();
    }

    @Override
    public void clearUserTurn() {
        delegate().clearUserTurn();
    }

    @Override
    public void onHandoffStarted() {
        TurnEngine current = delegate;
        if (current != null) {
            current.onHandoffStarted();
        }
    }

    @Override
    public void onAgentChanged(Agent agent, long activityGeneration) {
        delegate().onAgentChanged(agent, activityGeneration);
    }

    @Override
    public void close() {
        TurnEngine current = delegate;
        if (current != null) {
            current.close();
        }
    }
}
