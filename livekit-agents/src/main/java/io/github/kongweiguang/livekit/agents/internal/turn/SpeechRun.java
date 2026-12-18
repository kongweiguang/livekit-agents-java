/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentConfigurationException;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.Llm.ToolChoice;
import io.github.kongweiguang.livekit.agents.model.Tts.SynthesizedAudio;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsEvent;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsStream;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/** One bounded, cancellable direct-TTS or streaming-LLM speech execution. */
public final class SpeechRun implements AutoCloseable {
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
    private final StringBuilder assistantText = new StringBuilder();

    private volatile TtsStream ttsStream;
    private volatile AsyncStream<LlmChunk> llmStream;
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
        this.parentRegistration = parent.onCancel(this::abort);
    }

    /** Streams direct text through optional TTS and ordered text output. */
    public String say() {
        try {
            startTtsWorkers();
            if (ttsEnabled) {
                textInput.send(request.text(), cancellation);
            }
            if (environment.textOutput() != null && !request.text().isEmpty()) {
                await(environment.textOutput().captureText(request.text()), cancellation);
            }
            finishInput();
            awaitWorkers();
            awaitPlayout();
            return request.text();
        } catch (Throwable thrown) {
            throw propagateFailure(thrown);
        }
    }

    /** Pipes each LLM delta concurrently into bounded TTS input and streaming text output. */
    public String generateReply() {
        try {
            if (providers.llm() == null) {
                throw new AgentConfigurationException("llm is required to generate a reply");
            }
            startTtsWorkers();
            LlmRequest llmRequest = buildLlmRequest(agent, speechContext);
            if (agent.llmNode().isPresent()) {
                llmStream = agent.llmNode().orElseThrow().chat(
                        providers.llm(), llmRequest, cancellation);
            } else {
                llmStream = providers.llm().chat(llmRequest, cancellation);
            }
            llmStream = Objects.requireNonNull(llmStream, "llm.chat() returned null");
            while (true) {
                Optional<LlmChunk> next = llmStream.next();
                if (next.isEmpty()) {
                    break;
                }
                cancellation.throwIfCancelled();
                throwWorkerFailure();
                String delta = next.get().deltaText();
                if (delta.isEmpty()) {
                    continue;
                }
                if (!speaking) {
                    speaking = true;
                    if (!environment.transition().transition(
                            handle, request, cancellation, AgentState.SPEAKING)) {
                        throw new CancellationException("Speech generation is stale");
                    }
                }
                assistantText.append(delta);
                if (ttsEnabled) {
                    textInput.send(delta, cancellation);
                }
                if (environment.textOutput() != null) {
                    await(environment.textOutput().sendTranscription(delta, false), cancellation);
                }
            }
            finishInput();
            awaitWorkers();
            awaitPlayout();
            return assistantText.toString();
        } catch (Throwable thrown) {
            throw propagateFailure(thrown);
        }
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
                await(environment.audioOutput().flush(), cancellation);
                return;
            }
            if (next.get() instanceof SynthesizedAudio audio) {
                await(environment.audioOutput().captureFrame(audio.frame()), cancellation);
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
        if (environment.textOutput() != null) {
            await(environment.textOutput().flush(), cancellation);
        }
    }

    private void awaitWorkers() {
        for (TaskGroup.Task worker : workers) {
            worker.completion().join();
        }
        throwWorkerFailure();
    }

    private void awaitPlayout() {
        if (ttsEnabled) {
            await(environment.audioOutput().waitForPlayout(), cancellation);
        }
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
            Consumer<Throwable> errorReporter) {
        public Environment {
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(tasks, "tasks");
            Objects.requireNonNull(transition, "transition");
            Objects.requireNonNull(errorReporter, "errorReporter");
        }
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
