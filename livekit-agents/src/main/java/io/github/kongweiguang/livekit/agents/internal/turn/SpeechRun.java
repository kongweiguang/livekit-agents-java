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
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptOutputTail;
import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptSynchronizer;
import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptSynchronizer.SynchronizationResult;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.PlaybackResult;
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
import java.util.function.Supplier;

/**
 * One bounded, cancellable direct-TTS, echo, or single-pass streaming-LLM speech execution.
 *
 * <p>Provider stream handoff is coordinated under {@link #streamLock}: an interruption that wins
 * before a provider returns closes the late stream immediately without spawning workers, and
 * {@link #close()} always closes every registered stream before joining worker tasks. Both
 * synchronized and unsynchronized caption writes route through bounded {@link TranscriptOutputTail}
 * isolation so slow or throwing {@link TextOutput} sinks never stall playback or history commits.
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
    private final CompletableFuture<PlaybackResult> finalization = new CompletableFuture<>();
    private final AtomicReference<PlaybackResult> finalResult = new AtomicReference<>();
    private final StringBuilder assistantText = new StringBuilder();
    private final ReentrantLock streamLock = new ReentrantLock();
    private final TranscriptSynchronizer synchronizer;
    private final TranscriptOutputTail unsyncOutputTail;

    private volatile AsyncStream<String> textStream;
    private PreemptiveGeneration.SpeculativeMatch pendingSpeculativeMatch;
    private AsyncStream<LlmChunk> pendingSpeculativeStream;
    private TtsStream ttsStream;
    private AsyncStream<LlmChunk> llmStream;
    private volatile AutoCloseable playheadRegistration;
    private volatile long segmentGeneration;
    private volatile boolean normalCompletion;
    private volatile boolean aborted;
    private volatile boolean paused;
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
        // B30: Keep playhead ledger/synchronizer active whenever playhead reporting is supported,
        // even when remote caption output (textOutput) is disabled.
        this.synchronizer = providers.tts() != null
                && environment.audioOutput() != null
                && environment.audioOutput().supportsPlayheadReporting()
                ? (environment.sharedOutputTail() != null
                        ? new TranscriptSynchronizer(
                                environment.sharedOutputTail(), environment.syncTranscription())
                        : new TranscriptSynchronizer(
                                environment.textOutput(),
                                TranscriptOutputTail.DEFAULT_AWAIT_TIMEOUT,
                                environment.errorReporter(),
                                environment.syncTranscription()))
                : null;
        // P1-09 / P1-L: Isolate unsynchronized TextOutput writes via the shared session FIFO worker.
        this.unsyncOutputTail = this.synchronizer == null && environment.textOutput() != null
                ? (environment.sharedOutputTail() != null
                        ? environment.sharedOutputTail()
                        : new TranscriptOutputTail(
                                environment.textOutput(),
                                TranscriptOutputTail.DEFAULT_AWAIT_TIMEOUT,
                                environment.errorReporter()))
                : null;
        // P0-08: Atomically claim ownership of any request-attached streams on execution start.
        this.textStream = request.claimTextStream();
        this.pendingSpeculativeMatch = request.claimSpeculativeMatch();
        this.pendingSpeculativeStream = this.pendingSpeculativeMatch != null
                ? this.pendingSpeculativeMatch.stream()
                : request.claimSpeculativeLlmStream();
        this.parentRegistration = parent.onCancel(this::abort);
    }

    /** Streams direct text, an echo reply, or an external text-token stream through optional TTS. */
    public String say() {
        try {
            beginSynchronizedSegment();
            startTtsWorkers();
            String fullText;
            AsyncStream<String> stream = textStream;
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
            if (providers.llm() == null
                    && agent.llmNode().isEmpty()
                    && !hasPendingSpeculative()) {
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
            if (unsyncOutputTail != null) {
                streamedTranscription = true;
                unsyncOutputTail.sendTranscription(delta, false);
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
        if (unsyncOutputTail != null) {
            CompletableFuture<Void> caption = unsyncOutputTail.captureText(text);
            if (!ttsEnabled) {
                try {
                    await(caption, cancellation);
                } catch (CancellationException cancelled) {
                    if (cancellation.isCancelled()) {
                        throw cancelled;
                    }
                    // Caption cancellation must not interrupt speech execution (P1-G).
                } catch (Throwable ignored) {
                    // Non-fatal caption error already isolated by TranscriptOutputTail (P1-09).
                }
            }
        }
    }

    /**
     * Opens one streaming completion or reuses a speculative stream only after revalidating its
     * immutable snapshot against live agent identity, instructions, generation, and authoritative
     * current history resolved immediately before consumption (P1-11, P1-H).
     */
    private AsyncStream<LlmChunk> openLlmStream(ChatContext fallbackContext) {
        ChatContext liveContext = resolveLiveChatContext(fallbackContext);
        DetachedSpeculative detached = detachSpeculative();
        if (detached.match() != null) {
            if (isSpeculativeMatchValid(detached.match(), liveContext)) {
                return registerLlmStream(detached.match().stream());
            }
            closeQuietly(detached.match().stream());
        } else if (detached.stream() != null) {
            return registerLlmStream(detached.stream());
        }
        LlmRequest llmRequest = buildLlmRequest(agent, liveContext, cancellation);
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

    private ChatContext resolveLiveChatContext(ChatContext fallback) {
        Supplier<ChatContext> supplier = environment.liveChatContextSupplier();
        if (supplier == null) {
            return fallback;
        }
        ChatContext live = supplier.get();
        return live == null ? fallback : live;
    }

    /**
     * Revalidates a claimed speculative match immediately before consumption.
     *
     * <p>At execution time the committed user message has already been appended to
     * {@code liveContext}, so {@code liveContext.items()} must equal the snapshot's pre-commit
     * items followed by exactly that single matching {@link ChatRole#USER} message. Any
     * intervening announcement, extra user turn, handoff, or instruction change invalidates reuse.
     */
    private boolean isSpeculativeMatchValid(
            PreemptiveGeneration.SpeculativeMatch match, ChatContext liveContext) {
        ReplySnapshot snapshot = match.snapshot();
        if (agent.llmNode().isPresent()
                || snapshot.activityGeneration() != request.activityGeneration()
                || !snapshot.agentId().equals(agent.id())
                || !snapshot.instructions().equals(agent.instructions())) {
            return false;
        }
        List<ChatItem> preItems = snapshot.chatContextItems();
        List<ChatItem> liveItems = liveContext.items();
        if (liveItems.size() != preItems.size() + 1) {
            return false;
        }
        if (!liveItems.subList(0, preItems.size()).equals(preItems)) {
            return false;
        }
        ChatItem last = liveItems.get(preItems.size());
        return last instanceof ChatMessage message
                && message.role() == ChatRole.USER
                && message.content().equals(snapshot.transcript());
    }

    private boolean hasPendingSpeculative() {
        streamLock.lock();
        try {
            return pendingSpeculativeMatch != null || pendingSpeculativeStream != null;
        } finally {
            streamLock.unlock();
        }
    }

    private DetachedSpeculative detachSpeculative() {
        streamLock.lock();
        try {
            PreemptiveGeneration.SpeculativeMatch match = pendingSpeculativeMatch;
            AsyncStream<LlmChunk> stream = pendingSpeculativeStream;
            pendingSpeculativeMatch = null;
            pendingSpeculativeStream = null;
            return new DetachedSpeculative(match, stream);
        } finally {
            streamLock.unlock();
        }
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
        if (unsyncOutputTail != null) {
            streamedTranscription = true;
            unsyncOutputTail.sendTranscription(delta, false);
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

    /** Starts a fresh fenced output/synchronizer segment so playhead cursors begin at zero (B14, B15). */
    private void beginSynchronizedSegment() {
        AudioOutput output = environment.audioOutput();
        if (synchronizer == null) {
            if (output != null) {
                segmentGeneration = output.beginSegmentGeneration();
            }
            if (unsyncOutputTail != null) {
                unsyncOutputTail.reset();
            }
            return;
        }
        // B14/B15: Reset segment playhead accounting and capture its generation fence before TTS.
        segmentGeneration = output.beginSegmentGeneration();
        synchronizer.beginSegment();
        if (environment.textOutput() != null) {
            // P1-G: Start caption initialization asynchronously so hanging or cancelled captions
            // never block TTS startup or abort speech execution.
            try {
                // TranscriptOutputTail reports startup failures once via its error callback (P2-F).
                synchronizer.startOutputSegment();
            } catch (CancellationException ignored) {
                // Caption startup cancellation must never interrupt speech execution.
            } catch (Throwable startFailure) {
                environment.errorReporter().accept(Exceptions.unwrap(startFailure));
            }
        }
        segmentStarted = true;
        playheadRegistration = output.onPlayhead(position -> {
            if (!paused) {
                synchronizer.advancePlayhead(position);
            }
        });
    }

    /** Returns whether the attached audio output supports non-destructive pause and resume. */
    public boolean supportsPauseResume() {
        AudioOutput output = environment.audioOutput();
        return output != null && output.supportsPauseResume();
    }

    /**
     * Pauses audio playout and freezes caption releases without destroying buffered unplayed audio.
     */
    public CompletableFuture<PlaybackFinishedEvent> pausePlayout() {
        AudioOutput output = environment.audioOutput();
        if (output == null || !output.supportsPauseResume()) {
            return CompletableFuture.failedFuture(
                    new UnsupportedOperationException("AudioOutput does not support pause/resume"));
        }
        paused = true;
        if (synchronizer != null) {
            synchronizer.pause();
        }
        return output.pausePlayout();
    }

    /** Resumes playout and caption progression from the exact paused offset without duplicates. */
    public CompletableFuture<Void> resumePlayout() {
        AudioOutput output = environment.audioOutput();
        if (output == null || !output.supportsPauseResume()) {
            return CompletableFuture.completedFuture(null);
        }
        paused = false;
        CompletableFuture<Void> resumed = output.resumePlayout();
        resumed.whenComplete((ignored, failure) -> {
            if (failure == null && !aborted && synchronizer != null) {
                synchronizer.resume();
            }
        });
        return resumed;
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

    /** Drains synthesized audio/timed text using the segment's monotonic generation fence (B15). */
    private void drainTtsAudio(TtsStream stream) {
        long generation = segmentGeneration;
        AsyncStream<TtsEvent> events = stream.events();
        while (true) {
            Optional<TtsEvent> next = events.next();
            if (next.isEmpty()) {
                if (synchronizer != null) {
                    /* TTS production is complete even if conversion/playout is still draining. */
                    synchronizer.endAudio();
                }
                await(environment.audioOutput().flush(generation), cancellation);
                return;
            }
            TtsEvent event = next.get();
            if (event instanceof SynthesizedAudio audio) {
                if (synchronizer != null) {
                    synchronizer.pushAudioDuration(audio.frame().duration());
                }
                await(environment.audioOutput().captureFrame(audio.frame(), generation),
                        cancellation);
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
        } else if (unsyncOutputTail != null && (ttsEnabled || streamedTranscription)) {
            unsyncOutputTail.flush();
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

    /** Claims normal completion and materializes {@link PlaybackResult} before caption waiting (B18). */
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
            SynchronizationResult synced = synchronizer.finish(playout.playedDuration(), false);
            PlaybackResult result = PlaybackResult.completed(
                    synced.committedText(), synced.playedPosition(), playout.playedSamples());
            finalResult.set(result);
            normalCompletion = true;
            finalization.complete(result);
        } catch (Throwable thrown) {
            finalization.completeExceptionally(thrown);
            throw thrown;
        }
    }

    /**
     * Finishes an interrupted segment from the exact post-barrier playhead. Materializes the
     * authoritative {@link PlaybackResult} before waiting on caption I/O so caption transport
     * errors can never discard committed history (B18).
     */
    public PlaybackResult finishInterruptedPlayback(PlaybackFinishedEvent playout) {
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
            PlaybackResult empty = PlaybackResult.interrupted("", Duration.ZERO, 0L);
            finalResult.set(empty);
            finalization.complete(empty);
            return empty;
        }
        Duration position = playout == null
                ? environment.audioOutput().playedDuration()
                : playout.playedDuration();
        long playedSamples = playout == null ? 0L : playout.playedSamples();
        try {
            SynchronizationResult synced = synchronizer.finish(position, true);
            PlaybackResult result = PlaybackResult.interrupted(
                    synced.committedText(), synced.playedPosition(), playedSamples);
            finalResult.set(result);
            finalization.complete(result);
            return result;
        } catch (Throwable thrown) {
            finalization.completeExceptionally(thrown);
            throw thrown;
        }
    }

    /** Compatibility wrapper returning the legacy synchronization record for interrupted runs. */
    public SynchronizationResult finishInterrupted(PlaybackFinishedEvent playout) {
        PlaybackResult result = finishInterruptedPlayback(playout);
        if (result == null) {
            return null;
        }
        awaitCaptionOutput();
        return new SynchronizationResult(
                result.committedText(), result.interrupted(), result.playedDuration());
    }

    /**
     * Waits bounded for caption output after history has already been committed; failures are
     * isolated via the non-fatal error reporter and never thrown (B18, P1-09). Finalized
     * interrupted segments with non-empty committed text still await their enqueued terminal flush
     * so callers observing interruption completion see settled captions, while unstarted or empty
     * aborts skip waiting on potentially hanging {@code startSegment()} calls.
     */
    public void awaitCaptionOutput() {
        try {
            if (synchronizer != null) {
                PlaybackResult result = finalResult.get();
                boolean hasFinalizedCaption = result != null && !result.committedText().isEmpty();
                if (hasFinalizedCaption || !isAborted()) {
                    synchronizer.awaitOutput();
                }
            } else if (unsyncOutputTail != null && !isAborted()) {
                unsyncOutputTail.await();
            }
        } catch (Throwable failure) {
            environment.errorReporter().accept(Exceptions.unwrap(failure));
        }
    }

    /** Joins the single shared finalization outcome created by normal or interrupted completion. */
    private PlaybackResult awaitFinalization() {
        return finalization.join();
    }

    /** Returns the authoritative normal {@link PlaybackResult} once finalized. */
    public PlaybackResult normalPlaybackResult() {
        PlaybackResult result = finalResult.get();
        return normalCompletion ? result : null;
    }

    /** Returns the normal result only after normal completion won. */
    public SynchronizationResult normalResult() {
        PlaybackResult result = normalPlaybackResult();
        return result == null
                ? null
                : new SynchronizationResult(
                        result.committedText(), result.interrupted(), result.playedDuration());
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
            paused = false;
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
        List<AutoCloseable> closing = new ArrayList<>(4);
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
            if (pendingSpeculativeStream != null) {
                closing.add(pendingSpeculativeStream);
                pendingSpeculativeStream = null;
            }
            pendingSpeculativeMatch = null;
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

    private record DetachedSpeculative(
            PreemptiveGeneration.SpeculativeMatch match, AsyncStream<LlmChunk> stream) {
    }

    /** Shared immutable services; I/O remains nullable for headless sessions. */
    public record Environment(
            SessionOptions options,
            TaskGroup tasks,
            AudioOutput audioOutput,
            TextOutput textOutput,
            StateTransition transition,
            Consumer<Throwable> errorReporter,
            boolean syncTranscription,
            Supplier<ChatContext> liveChatContextSupplier,
            TranscriptOutputTail sharedOutputTail) {
        public Environment {
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(tasks, "tasks");
            Objects.requireNonNull(transition, "transition");
            Objects.requireNonNull(errorReporter, "errorReporter");
        }

        /** Convenience constructor defaulting {@code sharedOutputTail} to {@code null}. */
        public Environment(
                SessionOptions options,
                TaskGroup tasks,
                AudioOutput audioOutput,
                TextOutput textOutput,
                StateTransition transition,
                Consumer<Throwable> errorReporter,
                boolean syncTranscription,
                Supplier<ChatContext> liveChatContextSupplier) {
            this(
                    options,
                    tasks,
                    audioOutput,
                    textOutput,
                    transition,
                    errorReporter,
                    syncTranscription,
                    liveChatContextSupplier,
                    null);
        }

        /** Convenience constructor defaulting {@code liveChatContextSupplier} to {@code null}. */
        public Environment(
                SessionOptions options,
                TaskGroup tasks,
                AudioOutput audioOutput,
                TextOutput textOutput,
                StateTransition transition,
                Consumer<Throwable> errorReporter,
                boolean syncTranscription) {
            this(
                    options,
                    tasks,
                    audioOutput,
                    textOutput,
                    transition,
                    errorReporter,
                    syncTranscription,
                    null);
        }

        /** Convenience constructor defaulting {@code syncTranscription} to {@code true}. */
        public Environment(
                SessionOptions options,
                TaskGroup tasks,
                AudioOutput audioOutput,
                TextOutput textOutput,
                StateTransition transition,
                Consumer<Throwable> errorReporter) {
            this(options, tasks, audioOutput, textOutput, transition, errorReporter, true, null);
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
