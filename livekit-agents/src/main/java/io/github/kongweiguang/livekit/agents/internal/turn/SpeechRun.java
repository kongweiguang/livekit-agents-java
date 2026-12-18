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
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptSynchronizer;
import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptSynchronizer.SynchronizationResult;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.Tts.SynthesizedAudio;
import io.github.kongweiguang.livekit.agents.model.Tts.TimedText;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsEvent;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsStream;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * One bounded, cancellable direct-TTS, echo, or single-pass streaming-LLM speech execution.
 *
 * <p>Provider stream handoff is coordinated under {@link #streamLock}: an interruption that wins
 * before a provider returns closes the late stream immediately without spawning workers, and
 * {@link #close()} always closes every registered stream before joining worker tasks.
 */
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
    private final AtomicBoolean finalizationClaimed = new AtomicBoolean();
    private final CompletableFuture<SynchronizationResult> finalization = new CompletableFuture<>();
    private final AtomicReference<SynchronizationResult> finalResult = new AtomicReference<>();
    private final StringBuilder assistantText = new StringBuilder();
    private final ReentrantLock streamLock = new ReentrantLock();
    private final TranscriptSynchronizer synchronizer;

    private volatile AsyncStream<String> textStream;
    private TtsStream ttsStream;
    private AsyncStream<LlmChunk> llmStream;
    private volatile AutoCloseable playheadRegistration;
    private volatile boolean normalCompletion;
    private volatile boolean aborted;
    private volatile boolean segmentStarted;
    private boolean ttsEnabled;
    private boolean inputFinished;
    private boolean speaking;
    private boolean streamedTranscription;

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
        this.textStream = request.textStream();
        this.parentRegistration = parent.onCancel(this::abort);
    }

    /** Streams direct text, an echo reply, or an external text-token stream through optional TTS. */
    public String say() {
        try {
            beginSynchronizedSegment();
            startTtsWorkers();
            String fullText;
            AsyncStream<String> stream = request.textStream();
            if (stream != null) {
                fullText = streamText(stream);
            } else {
                emitDirectText(request.text());
                fullText = request.text();
            }
            finishInput();
            awaitWorkers();
            PlaybackFinishedEvent playout = awaitPlayout();
            finishNormal(playout);
            return synchronizer == null ? fullText : normalResult().committedText();
        } catch (Throwable thrown) {
            throw propagateFailure(thrown);
        }
    }

    /**
     * Streams one LLM completion into TTS and captions, or echoes the request text when the
     * effective agent has neither an LLM provider nor an llmNode.
     */
    public String generateReply() {
        try {
            beginSynchronizedSegment();
            startTtsWorkers();
            if (providers.llm() == null && agent.llmNode().isEmpty()) {
                emitDirectText(request.text());
                return finishSpeech();
            }
            AsyncStream<LlmChunk> stream = openLlmStream(speechContext);
            while (true) {
                cancellation.throwIfCancelled();
                throwWorkerFailure();
                Optional<LlmChunk> next = stream.next();
                if (next.isEmpty()) {
                    break;
                }
                cancellation.throwIfCancelled();
                throwWorkerFailure();
                String delta = next.get().text();
                if (!delta.isEmpty()) {
                    emitTextDelta(delta);
                }
            }
            return finishSpeech();
        } catch (Throwable thrown) {
            throw propagateFailure(thrown);
        }
    }

    /** Consumes an externally produced token stream and mirrors each accepted token to outputs. */
    private String streamText(AsyncStream<String> stream) {
        StringBuilder accumulated = new StringBuilder();
        while (true) {
            cancellation.throwIfCancelled();
            throwWorkerFailure();
            Optional<String> next = stream.next();
            if (next.isEmpty()) {
                break;
            }
            cancellation.throwIfCancelled();
            throwWorkerFailure();
            String delta = Objects.requireNonNull(next.get(), "textStream item");
            if (delta.isEmpty()) {
                continue;
            }
            accumulated.append(delta);
            if (synchronizer != null) {
                synchronizer.pushText(delta);
            }
            if (ttsEnabled) {
                textInput.send(delta, cancellation);
            }
            if (synchronizer == null && environment.textOutput() != null) {
                streamedTranscription = true;
                await(environment.textOutput().sendTranscription(delta, false), cancellation);
            }
        }
        return accumulated.toString();
    }

    /** Sends direct string speech as one indivisible segment to TTS and transcript sinks. */
    private void emitDirectText(String text) {
        if (text.isEmpty()) {
            return;
        }
        assistantText.append(text);
        if (synchronizer != null) {
            synchronizer.pushText(text);
        }
        if (ttsEnabled) {
            textInput.send(text, cancellation);
        }
        if (synchronizer == null && environment.textOutput() != null) {
            await(environment.textOutput().captureText(text), cancellation);
        }
    }

    /** Opens one streaming completion and registers it only if interruption has not already won. */
    private AsyncStream<LlmChunk> openLlmStream(ChatContext context) {
        LlmRequest llmRequest = buildLlmRequest(agent, context, cancellation);
        AsyncStream<LlmChunk> stream;
        if (agent.llmNode().isPresent()) {
            stream = agent.llmNode().orElseThrow().chat(
                    providers.llm(), llmRequest, cancellation);
        } else {
            Llm llm = providers.llm();
            if (llm == null) {
                throw new AgentConfigurationException("llm is required to generate a reply");
            }
            stream = llm.chat(llmRequest, cancellation);
        }
        AsyncStream<LlmChunk> opened =
                Objects.requireNonNull(stream, "llm.chat() returned null");
        return registerLlmStream(opened);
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
            streamedTranscription = true;
            await(environment.textOutput().sendTranscription(delta, false), cancellation);
        }
    }

    /** Completes ordered TTS/caption output and returns the not-yet-committed assistant text. */
    private String finishSpeech() {
        finishInput();
        awaitWorkers();
        PlaybackFinishedEvent playout = awaitPlayout();
        finishNormal(playout);
        return synchronizer == null
                ? assistantText.toString()
                : normalResult().committedText();
    }

    /** Starts a fresh publisher/synchronizer segment and subscribes to monotonic playhead snapshots. */
    private void beginSynchronizedSegment() {
        if (synchronizer == null) {
            return;
        }
        if (environment.textOutput() != null) {
            await(environment.textOutput().startSegment(), cancellation);
            cancellation.throwIfCancelled();
        }
        synchronizer.beginSegment();
        segmentStarted = true;
        playheadRegistration = environment.audioOutput().onPlayhead(
                position -> synchronizer.advancePlayhead(position));
    }

    /** Opens TTS off-loop and starts feeder/audio consumers before producing text. */
    private void startTtsWorkers() {
        ttsEnabled = providers.tts() != null && environment.audioOutput() != null;
        if (!ttsEnabled) {
            return;
        }
        cancellation.throwIfCancelled();
        TtsOptions options = providers.ttsOptions();
        TtsStream opened;
        if (agent.ttsNode().isPresent()) {
            opened = agent.ttsNode().orElseThrow().openStream(
                    providers.tts(), options, cancellation);
        } else {
            opened = providers.tts().openStream(options, cancellation);
        }
        opened = Objects.requireNonNull(opened, "tts.openStream() returned null");
        TtsStream stream = registerTtsStream(opened);
        cancellation.throwIfCancelled();
        workers.add(spawnWorker("tts-feeder", () -> feedTts(stream)));
        cancellation.throwIfCancelled();
        workers.add(spawnWorker("tts-audio", () -> drainTtsAudio(stream)));
    }

    /** Feeds accepted text to one already-registered TTS stream and terminates its input. */
    private void feedTts(TtsStream stream) {
        while (true) {
            Optional<String> next = textInput.next();
            if (next.isEmpty()) {
                stream.flush();
                stream.endInput();
                return;
            }
            stream.pushText(next.get());
        }
    }

    /** Drains synthesized audio/timed text from one registered TTS stream into the output barrier. */
    private void drainTtsAudio(TtsStream stream) {
        AsyncStream<TtsEvent> events = stream.events();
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

    /** Stores one opened TTS stream under the abort lock or closes it immediately when aborted. */
    private TtsStream registerTtsStream(TtsStream opened) {
        boolean accepted;
        streamLock.lock();
        try {
            accepted = !aborted && !cancellation.isCancelled();
            if (accepted) {
                ttsStream = opened;
            }
        } finally {
            streamLock.unlock();
        }
        if (!accepted) {
            closeQuietly(opened);
            throw new CancellationException("Speech interrupted");
        }
        return opened;
    }

    /** Stores one opened LLM stream under the abort lock or closes it immediately when aborted. */
    private AsyncStream<LlmChunk> registerLlmStream(AsyncStream<LlmChunk> opened) {
        boolean accepted;
        streamLock.lock();
        try {
            accepted = !aborted && !cancellation.isCancelled();
            if (accepted) {
                llmStream = opened;
            }
        } finally {
            streamLock.unlock();
        }
        if (!accepted) {
            closeQuietly(opened);
            throw new CancellationException("Speech interrupted");
        }
        return opened;
    }

    /** Runs one owned worker and routes its failure into the shared first-failure fence. */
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

    /** Completes text/TTS input once and mirrors the output-specific final transcription boundary. */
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
        } else if (environment.textOutput() != null
                && (ttsEnabled || streamedTranscription)) {
            await(environment.textOutput().flush(), cancellation);
        }
    }

    /** Waits for every spawned worker and rethrows the first recorded failure, if any. */
    private void awaitWorkers() {
        for (TaskGroup.Task worker : workers) {
            worker.completion().join();
        }
        throwWorkerFailure();
    }

    /** Waits for normal playout or returns an empty cursor when this run produced no audio. */
    private PlaybackFinishedEvent awaitPlayout() {
        if (ttsEnabled) {
            return await(environment.audioOutput().waitForPlayout(), cancellation);
        }
        return new PlaybackFinishedEvent(0, Duration.ZERO, false);
    }

    /** Claims normal completion before publishing it, then flushes the full generated transcript. */
    private void finishNormal(PlaybackFinishedEvent playout) {
        if (!handle.markCompleted()) {
            throw new CancellationException("Speech generation is stale");
        }
        if (!finalizationClaimed.compareAndSet(false, true)) {
            awaitFinalization();
            return;
        }
        if (synchronizer == null) {
            finalResult.set(null);
            normalCompletion = false;
            finalization.complete(null);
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
     * An interruption that lands before {@code beginSegment()} finalizes an empty interrupted
     * result instead of asking the synchronizer to finish a non-existent segment.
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
        if (!segmentStarted) {
            SynchronizationResult empty =
                    new SynchronizationResult("", true, Duration.ZERO);
            finalResult.set(empty);
            finalization.complete(empty);
            return empty;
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

    /** Joins the single shared finalization outcome created by normal or interrupted completion. */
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

    /** Returns whether interruption has already won this run. */
    public boolean isAborted() {
        return aborted || cancellation.isCancelled();
    }

    /** Rethrows the first recorded worker failure before inspecting provider output. */
    private void throwWorkerFailure() {
        Throwable workerFailure = failure.get();
        if (workerFailure != null) {
            throw Exceptions.propagate(workerFailure);
        }
    }

    /** Prefers the first worker failure over the main-loop exception that observed it. */
    private RuntimeException propagateFailure(Throwable thrown) {
        Throwable workerFailure = failure.get();
        return Exceptions.propagate(workerFailure == null ? thrown : workerFailure);
    }

    /** First worker failure wins and wakes the LLM producer plus both TTS workers. */
    private void fail(Throwable thrown) {
        Throwable cause = Exceptions.unwrap(thrown);
        if (cause instanceof CancellationException && failure.get() == null) {
            return;
        }
        if (failure.compareAndSet(null, cause)) {
            abort();
        }
    }

    /** Cancellation-only path used by interruption and main-task cleanup; never joins workers. */
    public void abort() {
        boolean first;
        streamLock.lock();
        try {
            first = !aborted;
            aborted = true;
        } finally {
            streamLock.unlock();
        }
        if (first) {
            textInput.abort();
            cancellation.cancel();
        }
        closeStreams();
    }

    /** Aborts providers, then joins only from the main speech task, never a worker itself. */
    @Override
    public void close() {
        abort();
        /* Re-close even when abort already won, covering any stream published in the race window. */
        closeStreams();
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

    /** Atomically detaches and closes every provider stream registered on this run. */
    private void closeStreams() {
        List<AutoCloseable> closing = new ArrayList<>(3);
        streamLock.lock();
        try {
            if (ttsStream != null) {
                closing.add(ttsStream);
                ttsStream = null;
            }
            if (llmStream != null) {
                closing.add(llmStream);
                llmStream = null;
            }
            if (textStream != null) {
                closing.add(textStream);
                textStream = null;
            }
        } finally {
            streamLock.unlock();
        }
        for (AutoCloseable closeable : closing) {
            closeQuietly(closeable);
        }
    }

    /** Builds a request-only system prefix without mutating immutable session history. */
    private static LlmRequest buildLlmRequest(
            Agent agent, ChatContext snapshot, CancellationToken cancellationToken) {
        ChatContext requestContext = snapshot;
        if (!agent.instructions().isBlank()) {
            List<ChatItem> items = new ArrayList<>(snapshot.items().size() + 1);
            items.add(ChatMessage.system(agent.instructions()));
            items.addAll(snapshot.items());
            requestContext = new ChatContext(items);
        }
        return new LlmRequest(requestContext, cancellationToken);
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
                    result.completeExceptionally(Exceptions.unwrap(failure));
                }
            });
            cancellation.throwIfCancelled();
            return result.join();
        } finally {
            registration.close();
        }
    }

    /** Closes provider resources without allowing teardown failures to mask speech outcomes. */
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
