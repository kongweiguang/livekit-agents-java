/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.internal.roomio.AudioOutputTypes.CaptureCommand;
import io.github.kongweiguang.livekit.agents.internal.roomio.AudioOutputTypes.GenerationRequest;
import io.github.kongweiguang.livekit.agents.internal.roomio.AudioOutputTypes.NativeCapture;
import io.github.kongweiguang.livekit.agents.internal.roomio.AudioOutputTypes.PlayoutWait;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.AudioSourcePort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.PublicationPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.ResamplerPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.RoomTransport;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Single platform-thread owner for one published AudioSource and its sample/playout ledger.
 *
 * <p>The owner never joins a native capture. Clear and close therefore remain executable while an
 * old native future is in flight. A generation barrier holds new submissions until old captures
 * settle and a second native clear has run; a hard timeout fails waiters rather than risking old
 * and new audio being mixed. Native synchronized calls stay on this small platform thread instead
 * of pinning virtual-thread carriers.
 */
public final class ParticipantAudioOutput implements AudioOutput {
    private static final Logger LOGGER = LoggerFactory.getLogger(ParticipantAudioOutput.class);
    private static final int QUEUE_SIZE_MS = 200;
    private static final int FRAME_SIZE_MS = 20;
    private static final long RECONCILE_TIMEOUT_MS = 250;

    private final RoomTransport transport;
    private final int sampleRate;
    private final int numChannels;
    private final LinkedBlockingQueue<Runnable> commands = new LinkedBlockingQueue<>();
    private final ExecutorService owner;
    private final ScheduledExecutorService scheduler;
    private final Runnable closeCommand = this::handleClose;
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean playheadPollQueued = new AtomicBoolean();
    private final CompletableFuture<Void> subscribed = new CompletableFuture<>();
    private final CompletableFuture<String> trackId = new CompletableFuture<>();
    private final Set<CaptureCommand> captures = ConcurrentHashMap.newKeySet();
    private final PlayoutWaitTracker playoutWaitTracker = new PlayoutWaitTracker();
    private final Set<CompletableFuture<Void>> clearWaiters = ConcurrentHashMap.newKeySet();
    private final AudioPlayheadReporter playhead = new AudioPlayheadReporter();

    private final AudioByteStream byteStream;
    private final ReentrantLock generationLock = new ReentrantLock();
    private final AudioReplacementGate replacementGate =
            new AudioReplacementGate(generationLock);
    private volatile long generation;
    private volatile CompletableFuture<Void> captureBarrier =
            CompletableFuture.completedFuture(null);
    private volatile long submittedSamples;
    private volatile double queuedDurationSeconds;

    // Owner-confined state below this point.
    private AudioSourcePort source;
    private PublicationPort publication;
    private ResamplerPort resampler;
    private int resamplerInputRate = -1;
    private final List<NativeCapture> inFlight = new ArrayList<>();
    private volatile long generationSubmittedSamples;
    private volatile long generationFailedSamples;
    private boolean reconciling;
    private boolean reconciliationTimedOut;
    private ScheduledFuture<?> reconcileTimer;
    private CompletableFuture<PlaybackFinishedEvent> pendingStrongClear;
    private long pendingStrongClearPlayedSamples;

    /** Creates an output owner; native source creation is deferred to {@link #start()}. */
    public ParticipantAudioOutput(RoomTransport transport, RoomOptions options) {
        this.transport = Objects.requireNonNull(transport, "transport");
        Objects.requireNonNull(options, "options");
        this.sampleRate = options.outputSampleRate();
        this.numChannels = options.outputChannels();
        int frameSamples = Math.max(1, sampleRate * FRAME_SIZE_MS / 1000);
        this.byteStream = new AudioByteStream(sampleRate, numChannels, frameSamples);
        this.owner = Executors.newSingleThreadExecutor(runnable -> {
            Thread thread = new Thread(runnable, "roomio-audio-output-owner");
            thread.setDaemon(true);
            return thread;
        });
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "roomio-audio-output-barrier");
            thread.setDaemon(true);
            return thread;
        });
        owner.execute(this::runOwner);
        scheduler.scheduleAtFixedRate(
                () -> {
                    if (playheadPollQueued.compareAndSet(false, true)) {
                        commands.offer(() -> {
                            playheadPollQueued.set(false);
                            updateQueuedDuration();
                            publishPlayhead();
                        });
                    }
                },
                FRAME_SIZE_MS,
                FRAME_SIZE_MS,
                TimeUnit.MILLISECONDS);
    }

    @Override
    public int sampleRate() {
        return sampleRate;
    }

    @Override
    public int numChannels() {
        return numChannels;
    }

    /** Starts source creation and publication; the returned future tracks first subscription. */
    public CompletableFuture<Void> start() {
        if (closed.get()) {
            return CompletableFuture.failedFuture(
                    new CancellationException("Audio output is closed"));
        }
        if (started.compareAndSet(false, true)) {
            commands.offer(this::handleStart);
        }
        return subscribed;
    }

    /** Completes after publication (before subscription), or is cancelled by close. */
    public CompletableFuture<String> trackId() {
        return trackId;
    }

    /** Completes after the first remote subscriber, with a close/cancellation escape. */
    public CompletableFuture<Void> subscribed() {
        return subscribed;
    }

    /**
     * Resamples/channel-converts and slices a frame, then resolves after its native submissions
     * settle. Waiting for subscription and the clear barrier is fully asynchronous and close-aware.
     */
    @Override
    public CompletableFuture<Void> captureFrame(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        return enqueueCapture(frame, false);
    }

    /** Flushes resampler state and the final partial 20 ms slicer frame without waiting for playout. */
    public CompletableFuture<Void> flush() {
        return enqueueCapture(null, true);
    }

    /** Alias for the output-barrier terminology used by the interruption pipeline. */
    @Override
    public CompletableFuture<Void> clearQueue() {
        return clearBuffer();
    }

    /**
     * Fences early replacements and resolves from one atomic owner clear command.
     *
     * <p>The strong waiter is passed directly into {@code beginClear}, so it can never race an
     * independent {@code waitForPlayout()} completion before reconciliation starts. It resolves with
     * the pre-clear played cursor only after reconciliation settles (or fails with the owning
     * timeout/close failure while replacements stay fenced).
     */
    @Override
    public CompletableFuture<PlaybackFinishedEvent> clearBufferAndWait() {
        return replacementGate.strong(() -> {
            if (closed.get()) {
                return CompletableFuture.failedFuture(
                        new CancellationException("Audio output is closed"));
            }
            CompletableFuture<PlaybackFinishedEvent> strongWaiter = new CompletableFuture<>();
            commands.offer(() -> {
                if (closed.get()) {
                    strongWaiter.completeExceptionally(
                            new CancellationException("Audio output is closed"));
                    return;
                }
                try {
                    beginClear(strongWaiter);
                } catch (Throwable failure) {
                    strongWaiter.completeExceptionally(failure);
                    close();
                }
            });
            return strongWaiter;
        });
    }

    /**
     * Immediately fences the old generation and clears native audio on the owner. The returned
     * future completes after that first clear, not after a potentially stalled old native capture.
     */
    public CompletableFuture<Void> clearBuffer() {
        return replacementGate.await(this::clearBufferInternal);
    }

    private CompletableFuture<Void> clearBufferInternal() {
        if (closed.get()) {
            return CompletableFuture.failedFuture(
                    new CancellationException("Audio output is closed"));
        }
        CompletableFuture<Void> future = new CompletableFuture<>();
        clearWaiters.add(future);
        commands.offer(() -> {
            if (closed.get()) {
                completeClear(future, new CancellationException("Audio output is closed"));
                return;
            }
            try {
                beginClear(null);
                completeClear(future, null);
            } catch (Throwable failure) {
                completeClear(future, failure);
            }
        });
        return future;
    }

    /** Waits for the current generation's submitted prefix and reports its played-sample cursor. */
    @Override
    public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
        if (closed.get()) {
            return CompletableFuture.failedFuture(
                    new CancellationException("Audio output is closed"));
        }
        GenerationRequest request = currentGenerationRequest();
        PlayoutWait waiter = playoutWaitTracker.create(request.generation(), request.barrier());
        afterSubscription(waiter.requestedGeneration, waiter.barrier, failure -> {
            if (failure != null) {
                completePlayoutExceptionally(waiter, failure);
                return;
            }
            commands.offer(() -> handlePlayoutWait(waiter));
        });
        return waiter.future;
    }

    /** Monotonic count of samples submitted over this output's lifetime, per channel. */
    public long submittedSamples() {
        return submittedSamples;
    }

    /** Last owner-side native queue estimate; use waitForPlayout for a barrier, not this snapshot. */
    public double queuedDurationSeconds() {
        return queuedDurationSeconds;
    }

    @Override
    public boolean supportsPlayheadReporting() {
        return true;
    }

    @Override
    public Duration playedDuration() {
        return playhead.playedDuration();
    }

    /** Registers a non-blocking playhead listener and replays the latest snapshot on the owner. */
    @Override
    public AutoCloseable onPlayhead(Consumer<Duration> listener) {
        Objects.requireNonNull(listener, "listener");
        AutoCloseable registration = playhead.onPlayhead(listener);
        commands.offer(() -> publishPlayhead(listener));
        return registration;
    }

    /**
     * Cancels all logical waiters immediately and queues native teardown. No caller joins the
     * owner, a subscriber future, or a capture future, so close cannot hang on those conditions.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        playhead.close();
        CancellationException cancellation = new CancellationException("Audio output closed");
        subscribed.completeExceptionally(cancellation);
        trackId.completeExceptionally(cancellation);
        CompletableFuture<Void> barrier;
        generationLock.lock();
        try {
            barrier = captureBarrier;
            captureBarrier = CompletableFuture.failedFuture(cancellation);
        } finally {
            generationLock.unlock();
        }
        replacementGate.close(cancellation);
        barrier.completeExceptionally(cancellation);
        for (CaptureCommand capture : captures) {
            completeCapture(capture, cancellation);
        }
        captures.clear();
        playoutWaitTracker.failAll(cancellation);
        for (CompletableFuture<Void> waiter : clearWaiters) {
            completeClear(waiter, cancellation);
        }
        clearWaiters.clear();
        commands.offer(closeCommand);
    }

    private CompletableFuture<Void> enqueueCapture(AudioFrame frame, boolean flush) {
        return replacementGate.await(() -> enqueueCaptureInternal(frame, flush));
    }

    private CompletableFuture<Void> enqueueCaptureInternal(AudioFrame frame, boolean flush) {
        if (closed.get()) {
            return CompletableFuture.failedFuture(
                    new CancellationException("Audio output is closed"));
        }
        GenerationRequest request = currentGenerationRequest();
        CaptureCommand capture = new CaptureCommand(
                frame, flush, request.generation(), request.barrier());
        captures.add(capture);
        afterSubscription(capture.requestedGeneration, capture.barrier, failure -> {
            if (failure != null) {
                completeCapture(capture, failure);
                return;
            }
            commands.offer(() -> handleCapture(capture));
        });
        return capture.future;
    }

    /** Returns one atomic generation/barrier snapshot for all subsequent fencing checks. */
    private GenerationRequest currentGenerationRequest() {
        generationLock.lock();
        try {
            return new GenerationRequest(generation, captureBarrier);
        } finally {
            generationLock.unlock();
        }
    }

    /** Chains subscription and the captured generation barrier without blocking any thread. */
    private void afterSubscription(
            long requestedGeneration,
            CompletableFuture<Void> barrier,
            Consumer<Throwable> callback) {
        subscribed.whenComplete((ignored, subscriptionFailure) -> {
            if (subscriptionFailure != null) {
                callback.accept(unwrap(subscriptionFailure));
                return;
            }
            if (closed.get() || requestedGeneration != generation) {
                callback.accept(new CancellationException("Audio generation was cleared"));
                return;
            }
            barrier.whenComplete((barrierIgnored, barrierFailure) -> {
                if (barrierFailure != null) {
                    callback.accept(unwrap(barrierFailure));
                } else if (closed.get() || requestedGeneration != generation) {
                    callback.accept(new CancellationException("Audio generation was cleared"));
                } else {
                    callback.accept(null);
                }
            });
        });
    }

    private void runOwner() {
        try {
            while (true) {
                Runnable command = commands.take();
                if (command == closeCommand) {
                    handleClose();
                    break;
                }
                if (closed.get()) {
                    continue;
                }
                try {
                    command.run();
                } catch (Throwable failure) {
                    LOGGER.warn("Audio output owner command failed", failure);
                    subscribed.completeExceptionally(failure);
                    trackId.completeExceptionally(failure);
                    close();
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            handleClose();
        } finally {
            scheduler.shutdownNow();
            owner.shutdown();
        }
    }

    private void handleStart() {
        if (closed.get()) {
            return;
        }
        try {
            source = transport.createAudioSource(sampleRate, numChannels, QUEUE_SIZE_MS);
            CompletableFuture<PublicationPort> published =
                    transport.publishAudioTrack(source, LiveKitWire.AUDIO_TRACK_NAME);
            Objects.requireNonNull(published, "publishAudioTrack future");
            published.whenComplete((result, failure) -> {
                if (closed.get()) {
                    if (result != null) {
                        result.unpublish();
                    }
                    return;
                }
                Runnable command = () -> handlePublished(result, failure);
                commands.offer(command);
                if (closed.get() && commands.remove(command) && result != null) {
                    result.unpublish();
                }
            });
        } catch (Throwable failure) {
            handleStartFailure(failure);
        }
    }

    private void handlePublished(PublicationPort result, Throwable failure) {
        if (closed.get()) {
            if (result != null) {
                result.unpublish();
            }
            return;
        }
        if (failure != null) {
            handleStartFailure(unwrap(failure));
            return;
        }
        try {
            publication = Objects.requireNonNull(result, "publication");
            trackId.complete(publication.trackId());
            CompletableFuture<Void> subscription = publication.waitForSubscription();
            Objects.requireNonNull(subscription, "waitForSubscription future");
            subscription.whenComplete((ignored, subscriptionFailure) -> {
                if (closed.get()) {
                    return;
                }
                commands.offer(() -> {
                    if (subscriptionFailure == null) {
                        subscribed.complete(null);
                    } else {
                        handleStartFailure(unwrap(subscriptionFailure));
                    }
                });
            });
        } catch (Throwable startFailure) {
            handleStartFailure(startFailure);
        }
    }

    private void handleStartFailure(Throwable failure) {
        subscribed.completeExceptionally(failure);
        trackId.completeExceptionally(failure);
        close();
    }

    private void handleCapture(CaptureCommand capture) {
        if (capture.done.get()) {
            return;
        }
        if (closed.get()) {
            completeCapture(capture, new CancellationException("Audio output is closed"));
            return;
        }
        if (capture.requestedGeneration != generation) {
            completeCapture(capture, new CancellationException("Stale audio generation"));
            return;
        }
        if (reconciling) {
            completeCapture(capture, new IllegalStateException(
                    "Previous native capture has not cleared; retry after the barrier"));
            return;
        }
        try {
            List<AudioFrame> frames = capture.flush
                    ? flushConversionState()
                    : convertAndSlice(capture.frame);
            for (AudioFrame frame : frames) {
                submit(capture, frame);
            }
            if (capture.remaining == 0) {
                completeCapture(capture, null);
            }
        } catch (Throwable failure) {
            completeCapture(capture, failure);
        }
    }

    /** Converts channel geometry and resamples before pushing output-rate bytes into the slicer. */
    private List<AudioFrame> convertAndSlice(AudioFrame input) {
        AudioFrame frame = convertChannels(input);
        List<AudioFrame> output = new ArrayList<>();
        if (frame.sampleRate() == sampleRate) {
            if (resampler != null) {
                pushSlicer(resampler.flush(), output);
                closeResampler();
            }
            pushSlicer(List.of(frame), output);
            return output;
        }
        if (resampler == null || resamplerInputRate != frame.sampleRate()) {
            if (resampler != null) {
                pushSlicer(resampler.flush(), output);
                closeResampler();
            }
            resampler = transport.createResampler(frame.sampleRate(), sampleRate, numChannels);
            resamplerInputRate = frame.sampleRate();
        }
        pushSlicer(resampler.push(frame), output);
        return output;
    }

    /** Flushes delayed resampler samples before the byte slicer's incomplete final frame. */
    private List<AudioFrame> flushConversionState() {
        List<AudioFrame> output = new ArrayList<>();
        if (resampler != null) {
            pushSlicer(resampler.flush(), output);
            closeResampler();
        }
        output.addAll(byteStream.flush());
        byteStream.resetProgressive();
        return output;
    }

    private static void pushSlicer(
            List<AudioFrame> input, AudioByteStream stream, List<AudioFrame> output) {
        for (AudioFrame frame : input) {
            output.addAll(stream.push(frame));
        }
    }

    private void pushSlicer(List<AudioFrame> input, List<AudioFrame> output) {
        pushSlicer(input, byteStream, output);
    }

    /** Submits without waiting and records one independently reconciled native in-flight operation. */
    private void submit(CaptureCommand capture, AudioFrame frame) {
        if (frame.samplesPerChannel() == 0) {
            return;
        }
        if (source == null) {
            throw new IllegalStateException("Audio source is not published");
        }
        capture.remaining++;
        long samples = frame.samplesPerChannel();
        submittedSamples += samples;
        generationSubmittedSamples += samples;
        NativeCapture nativeCapture = new NativeCapture(capture, generation, samples);
        inFlight.add(nativeCapture);
        CompletableFuture<Void> future;
        try {
            future = Objects.requireNonNull(
                    source.captureFrame(frame), "captureFrame future");
        } catch (Throwable failure) {
            future = CompletableFuture.failedFuture(failure);
        }
        updateQueuedDuration();
        publishPlayhead();
        future.whenComplete((ignored, failure) ->
                commands.offer(() -> handleNativeCompleted(nativeCapture, failure)));
    }

    private void handleNativeCompleted(NativeCapture nativeCapture, Throwable failure) {
        inFlight.remove(nativeCapture);
        CaptureCommand capture = nativeCapture.capture;
        if (!capture.done.get()) {
            if (failure != null && nativeCapture.generation == generation) {
                generationFailedSamples += nativeCapture.samples;
                capture.failure = unwrap(failure);
            }
            capture.remaining--;
            if (capture.remaining == 0) {
                completeCapture(capture, capture.failure);
            }
        }
        updateQueuedDuration();
        publishPlayhead();
        if (reconciling && inFlight.isEmpty()) {
            finishReconciliation();
        }
    }

    /**
     * Snapshots the old playout cursor before clearing, fences old callers, and holds the next
     * generation behind a barrier until every old native submission has settled. An optional
     * strong waiter is bound directly to this clear's reconciliation lifecycle.
     */
    private void beginClear(CompletableFuture<PlaybackFinishedEvent> strongWaiter) {
        if (pendingStrongClear != null) {
            pendingStrongClear.completeExceptionally(
                    new CancellationException("Audio clear was superseded"));
            pendingStrongClear = null;
        }
        completeClearedPlayouts(new CancellationException("Audio clear was superseded"));
        double queued = source == null ? queuedDurationSeconds : source.queuedDurationSeconds();
        long queuedSamples = Math.max(0, Math.round(queued * sampleRate));
        /* The cursor is captured before the native queue is destroyed. */
        long played = playhead.snapshot(Math.max(0,
                generationSubmittedSamples - generationFailedSamples - queuedSamples), sampleRate);
        publishPlayhead();
        boolean shouldReconcile = !inFlight.isEmpty();
        if (reconcileTimer != null) {
            reconcileTimer.cancel(false);
            reconcileTimer = null;
        }
        long oldGeneration;
        long barrierGeneration;
        CompletableFuture<Void> previousBarrier;
        generationLock.lock();
        try {
            oldGeneration = generation;
            previousBarrier = captureBarrier;
            generation++;
            barrierGeneration = generation;
            reconciling = shouldReconcile && !closed.get();
            reconciliationTimedOut = false;
            captureBarrier = closed.get()
                    ? CompletableFuture.failedFuture(
                            new CancellationException("Audio output is closed"))
                    : reconciling
                            ? new CompletableFuture<>()
                            : CompletableFuture.completedFuture(null);
        } finally {
            generationLock.unlock();
        }

        // Install the new atomic pair before releasing old callbacks, so new callers can never
        // attach themselves to the barrier being cancelled here.
        for (CaptureCommand capture : captures) {
            if (capture.requestedGeneration <= oldGeneration) {
                completeCapture(capture, new CancellationException("Audio buffer cleared"));
            }
        }
        playoutWaitTracker.deferCleared(
                oldGeneration, generationSubmittedSamples, played);
        previousBarrier.completeExceptionally(
                new CancellationException("Previous audio generation cleared"));

        byteStream.clear();
        closeResampler();
        generationSubmittedSamples = 0;
        generationFailedSamples = 0;
        if (source != null) {
            source.clearQueue();
        }
        queuedDurationSeconds = 0.0;
        playhead.reset();
        if (reconciling) {
            if (strongWaiter != null) {
                pendingStrongClear = strongWaiter;
                pendingStrongClearPlayedSamples = played;
            }
            reconcileTimer = scheduler.schedule(
                    () -> commands.offer(() -> handleReconcileTimeout(barrierGeneration)),
                    RECONCILE_TIMEOUT_MS,
                    TimeUnit.MILLISECONDS);
        } else {
            completeClearedPlayouts(null);
            if (strongWaiter != null) {
                if (closed.get()) {
                    strongWaiter.completeExceptionally(
                            new CancellationException("Audio output is closed"));
                } else {
                    strongWaiter.complete(new PlaybackFinishedEvent(
                            played, durationOfSamples(played), true));
                }
            }
        }
    }

    /** A timeout fails barrier waiters but never releases new audio into an unsettled old queue. */
    private void handleReconcileTimeout(long barrierGeneration) {
        CompletableFuture<Void> barrier;
        generationLock.lock();
        try {
            if (!reconciling || barrierGeneration != generation || closed.get()) {
                return;
            }
            reconciliationTimedOut = true;
            barrier = captureBarrier;
        } finally {
            generationLock.unlock();
        }
        TimeoutException timeout = new TimeoutException(
                "Previous native audio capture did not settle before the clear barrier timeout");
        CompletableFuture<PlaybackFinishedEvent> strongWaiter = pendingStrongClear;
        pendingStrongClear = null;
        completeClearedPlayouts(timeout);
        if (strongWaiter != null) {
            strongWaiter.completeExceptionally(timeout);
        }
        barrier.completeExceptionally(timeout);
    }

    /** Runs the required second clear before releasing any new-generation submission. */
    private void finishReconciliation() {
        reconciling = false;
        if (reconcileTimer != null) {
            reconcileTimer.cancel(false);
            reconcileTimer = null;
        }
        CompletableFuture<PlaybackFinishedEvent> strongWaiter = pendingStrongClear;
        long strongPlayedSamples = pendingStrongClearPlayedSamples;
        pendingStrongClear = null;
        CompletableFuture<Void> barrier;
        try {
            if (source != null) {
                source.clearQueue();
            }
            queuedDurationSeconds = 0.0;
            generationLock.lock();
            try {
                barrier = captureBarrier;
                captureBarrier = closed.get()
                        ? CompletableFuture.failedFuture(
                                new CancellationException("Audio output is closed"))
                        : CompletableFuture.completedFuture(null);
            } finally {
                generationLock.unlock();
            }
            if (!reconciliationTimedOut && !closed.get()) {
                /* Acknowledge the new generation before releasing its interruption waiters. */
                barrier.complete(null);
            }
            completeClearedPlayouts(reconciliationTimedOut
                    ? new TimeoutException("Previous native audio capture clear timed out")
                    : null);
            if (strongWaiter != null) {
                if (closed.get()) {
                    strongWaiter.completeExceptionally(
                            new CancellationException("Audio output is closed"));
                } else if (reconciliationTimedOut) {
                    strongWaiter.completeExceptionally(new TimeoutException(
                            "Previous native audio capture clear timed out"));
                } else {
                    strongWaiter.complete(new PlaybackFinishedEvent(
                            strongPlayedSamples,
                            durationOfSamples(strongPlayedSamples),
                            true));
                }
            }
        } catch (Throwable failure) {
            generationLock.lock();
            try {
                barrier = captureBarrier;
                captureBarrier = CompletableFuture.failedFuture(failure);
            } finally {
                generationLock.unlock();
            }
            barrier.completeExceptionally(failure);
            if (strongWaiter != null) {
                strongWaiter.completeExceptionally(failure);
            }
            close();
        }
    }

    private void handlePlayoutWait(PlayoutWait waiter) {
        if (waiter.done.get() || waiter.clearPending) {
            return;
        }
        if (closed.get()) {
            completePlayoutExceptionally(waiter,
                    new CancellationException("Audio output is closed"));
            return;
        }
        if (waiter.requestedGeneration != generation) {
            completePlayout(waiter, new PlaybackFinishedEvent(
                    0, Duration.ZERO, true));
            return;
        }
        waiter.targetSamples = generationSubmittedSamples;
        if (waiter.targetSamples == 0) {
            completePlayout(waiter, new PlaybackFinishedEvent(0, Duration.ZERO, false));
            return;
        }
        try {
            CompletableFuture<Void> nativeWait = source.waitForPlayout();
            nativeWait.whenComplete((ignored, failure) ->
                    commands.offer(() -> handlePlayoutCompleted(waiter, failure)));
        } catch (Throwable failure) {
            completePlayoutExceptionally(waiter, failure);
        }
    }

    private void handlePlayoutCompleted(PlayoutWait waiter, Throwable failure) {
        if (waiter.done.get() || waiter.clearPending) {
            return;
        }
        if (failure != null) {
            completePlayoutExceptionally(waiter, unwrap(failure));
            return;
        }
        if (waiter.requestedGeneration != generation) {
            completePlayout(waiter, new PlaybackFinishedEvent(
                    0, Duration.ZERO, true));
            return;
        }
        long played = Math.min(waiter.targetSamples,
                Math.max(0, generationSubmittedSamples - generationFailedSamples));
        completePlayout(waiter,
                new PlaybackFinishedEvent(played, durationOfSamples(played), false));
    }

    private void handleClose() {
        reconciling = false;
        if (reconcileTimer != null) {
            reconcileTimer.cancel(false);
            reconcileTimer = null;
        }
        CompletableFuture<PlaybackFinishedEvent> strongWaiter = pendingStrongClear;
        pendingStrongClear = null;
        if (strongWaiter != null) {
            strongWaiter.completeExceptionally(
                    new CancellationException("Audio output is closed"));
        }
        inFlight.clear();
        playoutWaitTracker.clearCleared();
        byteStream.clear();
        closeResampler();
        if (publication != null) {
            try {
                publication.unpublish();
            } catch (Throwable failure) {
                LOGGER.debug("Failed to unpublish RoomIO audio", failure);
            }
            publication = null;
        }
        if (source != null) {
            try {
                source.close();
            } catch (Throwable failure) {
                LOGGER.debug("Failed to close RoomIO audio source", failure);
            }
            source = null;
        }
        queuedDurationSeconds = 0.0;
    }

    private void closeResampler() {
        if (resampler != null) {
            try {
                resampler.close();
            } catch (Throwable failure) {
                LOGGER.debug("Failed to close audio resampler", failure);
            }
            resampler = null;
            resamplerInputRate = -1;
        }
    }

    /** Converts stereo/multi-channel to mono or duplicates mono; other remixes fail explicitly. */
    private AudioFrame convertChannels(AudioFrame frame) {
        if (frame.numChannels() == numChannels) {
            return frame;
        }
        short[] input = frame.pcm16();
        if (numChannels == 1) {
            int channels = frame.numChannels();
            short[] mono = new short[frame.samplesPerChannel()];
            for (int sample = 0; sample < mono.length; sample++) {
                int sum = 0;
                int offset = sample * channels;
                for (int channel = 0; channel < channels; channel++) {
                    sum += input[offset + channel];
                }
                mono[sample] = (short) (sum / channels);
            }
            return AudioFrame.fromPcm16(mono, frame.sampleRate(), 1)
                    .withUserData(frame.userData());
        }
        if (frame.numChannels() == 1) {
            short[] expanded = new short[frame.samplesPerChannel() * numChannels];
            for (int sample = 0; sample < frame.samplesPerChannel(); sample++) {
                for (int channel = 0; channel < numChannels; channel++) {
                    expanded[sample * numChannels + channel] = input[sample];
                }
            }
            return AudioFrame.fromPcm16(expanded, frame.sampleRate(), numChannels)
                    .withUserData(frame.userData());
        }
        throw new IllegalArgumentException("Unsupported channel conversion from "
                + frame.numChannels() + " to " + numChannels);
    }

    private void updateQueuedDuration() {
        queuedDurationSeconds = source == null ? 0.0 : source.queuedDurationSeconds();
        playhead.update(
                generationSubmittedSamples,
                generationFailedSamples,
                queuedDurationSeconds,
                sampleRate);
    }

    /** Publishes only monotonic snapshots; listener failures are isolated from native ownership. */
    private void publishPlayhead() {
        playhead.publish();
    }

    private void publishPlayhead(Consumer<Duration> listener) {
        playhead.publish(listener);
    }

    /** Completes old-generation waiters only after the required native clear barrier. */
    private void completeClearedPlayouts(Throwable failure) {
        playoutWaitTracker.completeCleared(failure, this::durationOfSamples);
    }

    private Duration durationOfSamples(long samples) {
        return Duration.ofNanos(Math.round(samples * 1_000_000_000.0 / sampleRate));
    }

    private void completeCapture(CaptureCommand capture, Throwable failure) {
        if (!capture.done.compareAndSet(false, true)) {
            return;
        }
        captures.remove(capture);
        if (failure == null) {
            capture.future.complete(null);
        } else {
            capture.future.completeExceptionally(failure);
        }
    }

    private void completePlayout(PlayoutWait waiter, PlaybackFinishedEvent event) {
        playoutWaitTracker.complete(waiter, event);
    }

    private void completePlayoutExceptionally(PlayoutWait waiter, Throwable failure) {
        playoutWaitTracker.completeExceptionally(waiter, failure);
    }

    private void completeClear(CompletableFuture<Void> waiter, Throwable failure) {
        if (!clearWaiters.remove(waiter)) {
            return;
        }
        if (failure == null) {
            waiter.complete(null);
        } else {
            waiter.completeExceptionally(failure);
        }
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof java.util.concurrent.CompletionException
                || current instanceof java.util.concurrent.ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }


}
