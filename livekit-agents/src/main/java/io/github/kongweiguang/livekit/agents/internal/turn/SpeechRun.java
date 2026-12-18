/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentConfigurationException;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallOutputItem;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptSynchronizer;
import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptSynchronizer.SynchronizationResult;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.internal.tools.ToolRunner;
import io.github.kongweiguang.livekit.agents.internal.tools.ToolRunner.ExecutionBatch;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.Llm.ToolChoice;
import io.github.kongweiguang.livekit.agents.model.Tts.SynthesizedAudio;
import io.github.kongweiguang.livekit.agents.model.Tts.TimedText;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsEvent;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsStream;
import io.github.kongweiguang.livekit.agents.tools.ToolResult;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** One bounded, cancellable direct-TTS or streaming-LLM speech execution. */
public final class SpeechRun implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(SpeechRun.class);
    private static final int TEXT_CHANNEL_CAPACITY = 8;

    private final Environment environment;
    private final DefaultSpeechHandle handle;
    private final SpeechRequest request;
    private final Agent agent;
    private final ProviderSet providers;
    private final ChatContext speechContext;
    private final CancellationToken.Source cancellation = CancellationToken.source();
    private final CancellationToken.Registration parentRegistration;
    private final AsyncChannel<String> textInput = new AsyncChannel<>(TEXT_CHANNEL_CAPACITY);
    private final List<TaskGroup.Task> workers = new CopyOnWriteArrayList<>();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final AtomicBoolean aborted = new AtomicBoolean();
    private final AtomicBoolean finalizationClaimed = new AtomicBoolean();
    private final CompletableFuture<SynchronizationResult> finalization = new CompletableFuture<>();
    private final AtomicReference<SynchronizationResult> finalResult = new AtomicReference<>();
    private final StringBuilder assistantText = new StringBuilder();
    private final TranscriptSynchronizer synchronizer;
    private final ToolRunner toolRunner;
    private final History history;
    private volatile int intermediateCommittedChars;

    private volatile TtsStream ttsStream;
    private volatile AsyncStream<LlmChunk> llmStream;
    private volatile AutoCloseable playheadRegistration;
    private volatile boolean normalCompletion;
    private boolean ttsEnabled;
    private boolean inputFinished;
    private boolean speaking;

    /** Creates one run; the parent token immediately aborts it when interruption wins. */
    public SpeechRun(
            Environment environment,
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken parent,
            Agent agent,
            ChatContext speechContext) {
        this.environment = Objects.requireNonNull(environment, "environment");
        this.handle = Objects.requireNonNull(handle, "handle");
        this.request = Objects.requireNonNull(request, "request");
        this.agent = Objects.requireNonNull(agent, "agent");
        this.providers = ProviderSet.from(agent, environment.options());
        this.speechContext = Objects.requireNonNull(speechContext, "speechContext");
        this.synchronizer = providers.tts() != null
                && environment.audioOutput() != null
                && environment.audioOutput().supportsPlayheadReporting()
                ? new TranscriptSynchronizer(environment.textOutput())
                : null;
        this.history = environment.history();
        this.toolRunner = new ToolRunner(
                agent.tools(), environment.session(), environment.userdata());
        this.parentRegistration = parent.onCancel(this::abort);
    }

    /** Streams direct text through optional TTS and ordered text output. */
    public String say() {
        try {
            beginSynchronizedSegment();
            startTtsWorkers();
            if (synchronizer != null) {
                synchronizer.pushText(request.text());
            }
            if (ttsEnabled) {
                textInput.send(request.text(), cancellation);
            }
            if (synchronizer == null
                    && environment.textOutput() != null
                    && !request.text().isEmpty()) {
                await(environment.textOutput().captureText(request.text()), cancellation);
            }
            finishInput();
            awaitWorkers();
            PlaybackFinishedEvent playout = awaitPlayout();
            finishNormal(playout);
            return synchronizer == null ? request.text() : normalResult().committedText();
        } catch (Throwable thrown) {
            throw propagateFailure(thrown);
        }
    }

    /** Pipes each LLM step into TTS, commits tool steps, and continues until a final or silent turn. */
    public String generateReply() {
        try {
            if (providers.llm() == null) {
                throw new AgentConfigurationException("llm is required to generate a reply");
            }
            beginSynchronizedSegment();
            startTtsWorkers();
            ChatContext workingContext = speechContext;
            int step = 0;
            while (true) {
                cancellation.throwIfCancelled();
                throwWorkerFailure();
                ToolRunner.ToolCallAssembler assembler = toolRunner.newAssembler();
                int stepStart = assistantText.length();
                llmStream = openLlmStream(workingContext);
                while (true) {
                    Optional<LlmChunk> next = llmStream.next();
                    if (next.isEmpty()) {
                        break;
                    }
                    cancellation.throwIfCancelled();
                    throwWorkerFailure();
                    LlmChunk chunk = next.get();
                    if (!chunk.toolCallDeltas().isEmpty()) {
                        assembler.accept(chunk);
                    }
                    String delta = chunk.deltaText();
                    if (!delta.isEmpty()) {
                        emitTextDelta(delta);
                    }
                }

                ToolRunner.AssemblyResult assembled = assembler.finish();
                if (assembled.calls().isEmpty() && assembled.errors().isEmpty()) {
                    return finishSpeech();
                }
                String preamble = assistantText.substring(stepStart);
                ChatContext committedContext = history.commitToolRequest(
                        handle, request, preamble, assembled.calls());
                if (committedContext == null) {
                    throw new CancellationException("Speech generation is stale");
                }
                if (!preamble.isBlank()) {
                    intermediateCommittedChars += preamble.length();
                }
                try {
                    ToolRunner.checkStepBudget(step, environment.options().maxToolSteps());
                } catch (IllegalStateException exhausted) {
                    LOGGER.warn("Stopping tool loop: {}", exhausted.getMessage());
                    environment.errorReporter().accept(exhausted);
                    return finishSpeech();
                }

                ExecutionBatch batch = assembled.calls().isEmpty()
                        ? null
                        : toolRunner.execute(assembled.calls(), cancellation);
                List<FunctionCallOutputItem> outputs = new ArrayList<>();
                List<SessionEvent.FunctionToolExecution> executions = new ArrayList<>();
                for (FunctionCallOutputItem error : assembled.errors()) {
                    outputs.add(error);
                    executions.add(new SessionEvent.FunctionToolExecution(
                            error.callId(), "unknown", ToolResult.error(error.output())));
                }
                if (batch != null) {
                    for (int index = 0; index < batch.outputs().size(); index++) {
                        FunctionCallItem call = assembled.calls().get(index);
                        outputs.add(batch.outputs().get(index));
                        executions.add(new SessionEvent.FunctionToolExecution(
                                call.callId(), call.name(), batch.results().get(index)));
                    }
                    for (Throwable unexpected : batch.errors()) {
                        LOGGER.warn("Tool execution failed unexpectedly", unexpected);
                        environment.errorReporter().accept(unexpected);
                    }
                }
                ChatContext afterTools = history.commitToolOutputs(
                        handle, request, outputs, executions);
                if (afterTools == null) {
                    throw new CancellationException("Speech generation is stale");
                }
                if (batch != null && batch.handoffAgent().isPresent()) {
                    environment.handoff().accept(batch.handoffAgent().orElseThrow());
                    throw new CancellationException("Agent handoff requested by tool");
                }
                boolean replyRequired = !assembled.errors().isEmpty()
                        || batch != null && batch.replyRequired();
                if (!replyRequired) {
                    return finishSpeech();
                }
                workingContext = afterTools;
                step++;
            }
        } catch (Throwable thrown) {
            throw propagateFailure(thrown);
        }
    }

    /** Opens one streaming completion against the latest generation-fenced snapshot. */
    private AsyncStream<LlmChunk> openLlmStream(ChatContext context) {
        LlmRequest llmRequest = buildLlmRequest(agent, context);
        AsyncStream<LlmChunk> stream;
        if (agent.llmNode().isPresent()) {
            stream = agent.llmNode().orElseThrow().chat(
                    providers.llm(), llmRequest, cancellation);
        } else {
            stream = providers.llm().chat(llmRequest, cancellation);
        }
        return Objects.requireNonNull(stream, "llm.chat() returned null");
    }

    /** Streams one model delta concurrently into TTS and the streaming transcript lane. */
    private void emitTextDelta(String delta) {
        if (!speaking) {
            speaking = true;
            if (!environment.transition().transition(
                    handle, request, cancellation, AgentState.SPEAKING)) {
                throw new CancellationException("Speech generation is stale");
            }
        }
        assistantText.append(delta);
        if (synchronizer != null) {
            synchronizer.pushText(delta);
        }
        if (ttsEnabled) {
            textInput.send(delta, cancellation);
        }
        if (synchronizer == null && environment.textOutput() != null) {
            await(environment.textOutput().sendTranscription(delta, false), cancellation);
        }
    }

    /** Completes ordered TTS/caption output and returns only the not-yet-committed assistant suffix. */
    private String finishSpeech() {
        finishInput();
        awaitWorkers();
        PlaybackFinishedEvent playout = awaitPlayout();
        finishNormal(playout);
        String full = synchronizer == null
                ? assistantText.toString()
                : normalResult().committedText();
        return uncommittedAssistantText(full);
    }

    /** Removes assistant prefixes already committed by earlier tool steps from a final segment. */
    public String uncommittedAssistantText(String fullText) {
        Objects.requireNonNull(fullText, "fullText");
        int committed = intermediateCommittedChars;
        if (committed <= 0) {
            return fullText;
        }
        if (fullText.length() <= committed) {
            return "";
        }
        return fullText.substring(committed);
    }

    /** Starts a fresh publisher/synchronizer segment and subscribes to monotonic playhead snapshots. */
    private void beginSynchronizedSegment() {
        if (synchronizer == null) {
            return;
        }
        if (environment.textOutput() != null) {
            await(environment.textOutput().startSegment(), cancellation);
        }
        synchronizer.beginSegment();
        playheadRegistration = environment.audioOutput().onPlayhead(
                position -> synchronizer.advancePlayhead(position));
    }

    /** Opens TTS off-loop and starts feeder/audio consumers before producing text. */
    private void startTtsWorkers() {
        ttsEnabled = providers.tts() != null && environment.audioOutput() != null;
        if (!ttsEnabled) {
            return;
        }
        TtsOptions options = TtsOptions.defaults();
        if (agent.ttsNode().isPresent()) {
            ttsStream = agent.ttsNode().orElseThrow().openStream(
                    providers.tts(), options, cancellation);
        } else {
            ttsStream = providers.tts().openStream(options, cancellation);
        }
        ttsStream = Objects.requireNonNull(ttsStream, "tts.openStream() returned null");
        workers.add(spawnWorker("tts-feeder", this::feedTts));
        workers.add(spawnWorker("tts-audio", this::drainTtsAudio));
    }

    private void feedTts() {
        while (true) {
            Optional<String> next = textInput.next();
            if (next.isEmpty()) {
                ttsStream.flush();
                ttsStream.endInput();
                return;
            }
            ttsStream.pushText(next.get());
        }
    }

    private void drainTtsAudio() {
        AsyncStream<TtsEvent> events = ttsStream.events();
        while (true) {
            Optional<TtsEvent> next = events.next();
            if (next.isEmpty()) {
                if (synchronizer != null) {
                    /* TTS production is complete even if conversion/playout is still draining. */
                    synchronizer.endAudio();
                }
                await(environment.audioOutput().flush(), cancellation);
                return;
            }
            TtsEvent event = next.get();
            if (event instanceof SynthesizedAudio audio) {
                if (synchronizer != null) {
                    synchronizer.pushAudioDuration(audio.frame().duration());
                }
                await(environment.audioOutput().captureFrame(audio.frame()), cancellation);
            } else if (event instanceof TimedText timedText && synchronizer != null) {
                synchronizer.pushTimedText(timedText);
            }
        }
    }

    private TaskGroup.Task spawnWorker(String name, Runnable action) {
        return environment.tasks().spawn(name, taskToken -> {
            CancellationToken.Registration registration = taskToken.onCancel(cancellation::cancel);
            try {
                action.run();
            } catch (Throwable thrown) {
                fail(thrown);
            } finally {
                registration.close();
            }
        });
    }

    private void finishInput() {
        if (inputFinished) {
            return;
        }
        inputFinished = true;
        if (ttsEnabled) {
            textInput.complete();
        }
        if (synchronizer != null) {
            synchronizer.endText();
        } else if (environment.textOutput() != null) {
            await(environment.textOutput().flush(), cancellation);
        }
    }

    private void awaitWorkers() {
        for (TaskGroup.Task worker : workers) {
            worker.completion().join();
        }
        throwWorkerFailure();
    }

    private PlaybackFinishedEvent awaitPlayout() {
        if (ttsEnabled) {
            return await(environment.audioOutput().waitForPlayout(), cancellation);
        }
        return new PlaybackFinishedEvent(0, Duration.ZERO, false);
    }

    /** Claims normal completion before publishing it, then flushes the full generated transcript. */
    private void finishNormal(PlaybackFinishedEvent playout) {
        if (synchronizer == null) {
            return;
        }
        if (!handle.markCompleted()) {
            throw new CancellationException("Speech generation is stale");
        }
        if (!finalizationClaimed.compareAndSet(false, true)) {
            awaitFinalization();
            return;
        }
        try {
            SynchronizationResult result = synchronizer.finish(playout.playedDuration(), false);
            synchronizer.awaitOutput();
            finalResult.set(result);
            normalCompletion = true;
            finalization.complete(result);
        } catch (Throwable thrown) {
            finalization.completeExceptionally(thrown);
            throw thrown;
        }
    }

    /**
     * Finishes an interrupted segment from the exact post-barrier playhead. Repeated callers share
     * one result, and a normal completion that already won is never truncated or committed twice.
     */
    public SynchronizationResult finishInterrupted(PlaybackFinishedEvent playout) {
        if (synchronizer == null) {
            return null;
        }
        if (handle.state() == DefaultSpeechHandle.State.COMPLETED) {
            return awaitFinalization();
        }
        if (!handle.isInterrupted() && !handle.interrupt()
                && handle.state() != DefaultSpeechHandle.State.INTERRUPTED) {
            return null;
        }
        if (!finalizationClaimed.compareAndSet(false, true)) {
            return awaitFinalization();
        }
        Duration position = playout == null
                ? environment.audioOutput().playedDuration()
                : playout.playedDuration();
        try {
            SynchronizationResult result = synchronizer.finish(position, true);
            synchronizer.awaitOutput();
            finalResult.set(result);
            finalization.complete(result);
            return result;
        } catch (Throwable thrown) {
            finalization.completeExceptionally(thrown);
            throw thrown;
        }
    }

    private SynchronizationResult awaitFinalization() {
        return finalization.join();
    }

    /** Returns the normal result only after its full transcript has been flushed. */
    public SynchronizationResult normalResult() {
        SynchronizationResult result = finalResult.get();
        return normalCompletion ? result : null;
    }

    /** Returns whether this run uses authoritative playhead-synchronized captions and history. */
    public boolean isSynchronized() {
        return synchronizer != null;
    }

    private void throwWorkerFailure() {
        Throwable workerFailure = failure.get();
        if (workerFailure != null) {
            throw propagate(workerFailure);
        }
    }

    private RuntimeException propagateFailure(Throwable thrown) {
        Throwable workerFailure = failure.get();
        return propagate(workerFailure == null ? thrown : workerFailure);
    }

    /** First worker failure wins and wakes the LLM producer plus both TTS workers. */
    private void fail(Throwable thrown) {
        Throwable cause = unwrap(thrown);
        if (cause instanceof CancellationException && failure.get() == null) {
            return;
        }
        if (failure.compareAndSet(null, cause)) {
            abort();
        }
    }

    /** Cancellation-only path used by interruption and main-task cleanup; never joins workers. */
    public void abort() {
        if (!aborted.compareAndSet(false, true)) {
            return;
        }
        textInput.abort();
        cancellation.cancel();
        closeQuietly(llmStream);
        closeQuietly(ttsStream);
    }

    /** Aborts providers, then joins only from the main speech task, never a worker itself. */
    @Override
    public void close() {
        abort();
        parentRegistration.close();
        closeQuietly(playheadRegistration);
        playheadRegistration = null;
        for (TaskGroup.Task worker : workers) {
            try {
                worker.completion().join();
            } catch (Throwable cleanupFailure) {
                environment.errorReporter().accept(cleanupFailure);
            }
        }
    }

    /** Builds a request-only system prefix without mutating immutable session history. */
    private static LlmRequest buildLlmRequest(Agent agent, ChatContext snapshot) {
        ChatContext requestContext = snapshot;
        if (!agent.instructions().isBlank()) {
            List<ChatItem> items = new ArrayList<>(snapshot.items().size() + 1);
            items.add(ChatMessage.system(agent.instructions()));
            items.addAll(snapshot.items());
            requestContext = new ChatContext(items);
        }
        return new LlmRequest(
                requestContext, List.copyOf(agent.tools().values()), new ToolChoice.Auto());
    }

    /** Races output/provider completion against cancellation without cancelling shielded I/O. */
    private static <T> T await(CompletableFuture<T> future, CancellationToken cancellation) {
        Objects.requireNonNull(future, "future");
        CompletableFuture<T> result = new CompletableFuture<>();
        CancellationToken.Registration registration = cancellation.onCancel(() ->
                result.completeExceptionally(new CancellationException("Operation cancelled")));
        try {
            cancellation.throwIfCancelled();
            future.whenComplete((value, failure) -> {
                if (failure == null) {
                    result.complete(value);
                } else {
                    result.completeExceptionally(unwrap(failure));
                }
            });
            cancellation.throwIfCancelled();
            return result.join();
        } finally {
            registration.close();
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable ignored) {
            // Provider teardown is best-effort.
        }
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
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

    /** Shared immutable services; I/O remains nullable for headless sessions. */
    public record Environment(
            SessionOptions options,
            TaskGroup tasks,
            AudioOutput audioOutput,
            TextOutput textOutput,
            StateTransition transition,
            Consumer<Throwable> errorReporter,
            History history,
            Consumer<Agent> handoff,
            AgentSession session,
            Map<String, Object> userdata) {
        public Environment {
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(tasks, "tasks");
            Objects.requireNonNull(transition, "transition");
            Objects.requireNonNull(errorReporter, "errorReporter");
            Objects.requireNonNull(history, "history");
            Objects.requireNonNull(handoff, "handoff");
            Objects.requireNonNull(session, "session");
            Objects.requireNonNull(userdata, "userdata");
        }
    }

    /** Loop-gated history commits used by multi-step tool execution. */
    public interface History {
        ChatContext commitToolRequest(
                DefaultSpeechHandle handle,
                SpeechRequest request,
                String assistantPreamble,
                List<FunctionCallItem> calls);

        ChatContext commitToolOutputs(
                DefaultSpeechHandle handle,
                SpeechRequest request,
                List<FunctionCallOutputItem> outputs,
                List<SessionEvent.FunctionToolExecution> executions);
    }

    /** Loop-side state transition port, keeping SpeechRun independent of the runtime state owner. */
    @FunctionalInterface
    public interface StateTransition {
        boolean transition(
                DefaultSpeechHandle handle,
                SpeechRequest request,
                CancellationToken cancellationToken,
                AgentState state);
    }
}
