/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.roomio.PlayoutWaitTracker.PlayoutWait;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioSourcePort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.PublicationPort;
import io.github.kongweiguang.livekit.agents.internal.speech.PlaybackSegment;
import io.github.kongweiguang.livekit.agents.internal.speech.ReplayableAudioBuffer;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Single platform-thread FIFO owner for one published AudioSource and its sample/playout ledger.
 *
 * <p>Every mutable field below the owner-state divider belongs to the owner platform thread.
 * Public calls enqueue ordered commands: audio data operations stay in an owner-local FIFO until
 * remote subscription and recovery settle, while control operations ({@code clear},
 * {@code clearBufferAndWait}, {@code pausePlayout}, {@code resumePlayout}, {@code close}) run
 * immediately on the owner so unsubscribed clears never deadlock.
 */
public final class ParticipantAudioOutput implements AudioOutput {
    private static final Logger LOGGER = LoggerFactory.getLogger(ParticipantAudioOutput.class);
    private static final int QUEUE_SIZE_MS = 200;
    private static final int FRAME_SIZE_MS = 20;
    private static final long RECONCILE_TIMEOUT_MS = 250;
    private static final long CLOSE_TIMEOUT_MS = 2_000;
    private static final Duration DEFAULT_RECOVERY_SUBSCRIBER_TIMEOUT = Duration.ofSeconds(15);
    private static final int MAX_RECOVERY_ATTEMPTS = 2;
    private static final long UNFENCED_GENERATION = -1L;
    private static final Cmd CLOSE = new Cmd(() -> { }, null, null, false);

    private enum State {
        ACTIVE,
        RECONCILING,
        RECOVERING,
        CLOSED
    }

    private enum ReconcileKind {
        NONE,
        CLEAR,
        PAUSE
    }

    private final RoomTransport transport;
    private final int sampleRate;
    private final int numChannels;
    private final Duration subscriberWaitTimeout;
    private final AudioOutputPipeline pipeline;
    private final AudioPlayheadReporter playhead = new AudioPlayheadReporter();
    private final PlayoutWaitTracker playoutWaitTracker = new PlayoutWaitTracker();
    private final LinkedBlockingQueue<Cmd> commands = new LinkedBlockingQueue<>();
    private final CopyOnWriteArrayList<Consumer<RecoveryOutcome>> recoveryListeners =
            new CopyOnWriteArrayList<>();
    private final ReentrantLock stateLock = new ReentrantLock();
    private final AtomicBoolean playheadPollQueued = new AtomicBoolean();
    private final CompletableFuture<Void> subscribed = new CompletableFuture<>();
    private final AtomicReference<CompletableFuture<String>> trackIdRef =
            new AtomicReference<>(new CompletableFuture<>());
    private final CompletableFuture<Void> closeDone = new CompletableFuture<>();
    private boolean accepting = true;
    private boolean started;
    private long activePlaybackGeneration;
    private long lastRevokedGeneration;
    private volatile ExecutorService owner;
    private volatile ScheduledExecutorService timer;
    private volatile Thread ownerThread;
    private volatile CompletableFuture<Void> unpublishFuture;
    private volatile long globalSubmittedSamples;
    private volatile double queuedDurationSeconds;
    private volatile long segmentQueuedDurationNanos;

    // Owner-confined state below this line.
    private State state = State.ACTIVE;
    private ReconcileKind reconcileKind = ReconcileKind.NONE;
    private boolean paused;
    private boolean closing;
    private boolean closedHandled;
    private boolean subscribedFlag;
    private AudioSourcePort source;
    private AudioSourcePort recoveryCandidateSource;
    private PublicationPort publication;
    private long generation;
    private volatile long sourceRecoveryEpoch;
    private boolean terminalOutcomeEmitted;
    private int recoveryAttempt;
    private long segmentId;
    private long globalLogicalSubmittedSamples;
    private long globalPlayedSamples;
    private PlaybackSegment currentSegment = new PlaybackSegment(0, 0, 0);
    private final ReplayableAudioBuffer replayBuffer;
    private final ArrayDeque<Cmd> pending = new ArrayDeque<>();
    private final ArrayDeque<QueuedNativeFrame> nativeQueue = new ArrayDeque<>();
    private final Set<CaptureOp> activeCaptures = new HashSet<>();
    private final List<NativeCapture> inFlight = new ArrayList<>();
    private final List<SegmentWaitEntry> segmentWaiters = new ArrayList<>();
    private boolean pumping;
    private boolean rearmWaitersWhenReplayDrains;
    private long generationSubmittedSamples;
    private long generationCapturedSamples;
    private long generationBaseSegmentSamples;
    private long pausedSegmentSamples;
    private long recoveringRetiredEpoch = -1L;
    private ScheduledFuture<?> reconcileTimer;
    private ScheduledFuture<?> subscriberTimer;
    private CompletableFuture<PlaybackFinishedEvent> pendingBarrierFuture;
    private long pendingBarrierPlayedSamples;
    private CompletableFuture<Void> pendingResumeFuture;

    /** Creates an unstarted output; owner/timer threads and timer task start lazily in start(). */
    public ParticipantAudioOutput(RoomTransport transport, RoomOptions options) {
        this(transport, options, Objects.requireNonNull(options, "options").outputSubscriberTimeout());
    }

    /**
     * Creates an unstarted output with an explicit remote subscription wait policy.
     * {@link Duration#ZERO} waits indefinitely for the initial subscriber while still bounding
     * post-recovery resubscription by {@link #DEFAULT_RECOVERY_SUBSCRIBER_TIMEOUT}.
     */
    public ParticipantAudioOutput(
            RoomTransport transport, RoomOptions options, Duration subscriberWaitTimeout) {
        this.transport = Objects.requireNonNull(transport, "transport");
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(subscriberWaitTimeout, "subscriberWaitTimeout");
        if (subscriberWaitTimeout.isNegative()) {
            throw new IllegalArgumentException("subscriberWaitTimeout must not be negative");
        }
        this.sampleRate = options.outputSampleRate();
        this.numChannels = options.outputChannels();
        this.subscriberWaitTimeout = subscriberWaitTimeout;
        this.pipeline = new AudioOutputPipeline(transport, sampleRate, numChannels);
        this.replayBuffer = new ReplayableAudioBuffer(sampleRate, numChannels);
    }

    @Override
    public int sampleRate() {
        return sampleRate;
    }

    @Override
    public int numChannels() {
        return numChannels;
    }

    /** Completes after publication (before subscription), refreshed on recovery, or fails on close. */
    public CompletableFuture<String> trackId() {
        return trackIdRef.get();
    }

    /** Completes after the first remote subscriber, or fails when closed. */
    public CompletableFuture<Void> subscribed() {
        return subscribed;
    }

    /** Monotonic count of successfully submitted samples over this output's lifetime. */
    public long submittedSamples() {
        return globalSubmittedSamples;
    }

    /** Last owner-side native queue estimate; use waitForPlayout for a barrier. */
    public double queuedDurationSeconds() {
        return queuedDurationSeconds;
    }

    /** Playhead ledger stays active regardless of remote transcription sync settings. */
    @Override
    public boolean supportsPlayheadReporting() {
        return true;
    }

    @Override
    public boolean supportsPauseResume() {
        return true;
    }

    @Override
    public Duration playedDuration() {
        return playhead.playedDuration();
    }

    @Override
    public Duration queuedDuration() {
        return Duration.ofNanos(segmentQueuedDurationNanos);
    }

    @Override
    public long currentOutputEpoch() {
        return sourceRecoveryEpoch;
    }

    @Override
    public AutoCloseable onRecoveryOutcome(Consumer<RecoveryOutcome> listener) {
        Objects.requireNonNull(listener, "listener");
        recoveryListeners.add(listener);
        AtomicBoolean removed = new AtomicBoolean();
        return () -> {
            if (removed.compareAndSet(false, true)) {
                recoveryListeners.remove(listener);
            }
        };
    }

    @Override
    public CompletableFuture<Void> clearQueue() {
        return clearBuffer();
    }

    /** Starts owner threads lazily and resolves after the first remote subscription. */
    public CompletableFuture<Void> start() {
        stateLock.lock();
        try {
            if (!accepting) {
                return failedClosed();
            }
            if (!started) {
                started = true;
                owner = Executors.newSingleThreadExecutor(
                        r -> daemon(r, "roomio-audio-output-owner"));
                timer = Executors.newSingleThreadScheduledExecutor(
                        r -> daemon(r, "roomio-audio-output-timer"));
                commands.offer(Cmd.control(this::handleStart));
                timer.scheduleAtFixedRate(
                        this::schedulePlayheadPoll,
                        FRAME_SIZE_MS,
                        FRAME_SIZE_MS,
                        TimeUnit.MILLISECONDS);
                owner.execute(this::runOwner);
            }
            return subscribed;
        } finally {
            stateLock.unlock();
        }
    }

    private static Thread daemon(Runnable runnable, String name) {
        Thread thread = new Thread(runnable, name);
        thread.setDaemon(true);
        return thread;
    }

    @Override
    public void beginSegment() {
        beginSegmentGeneration();
    }

    /**
     * Atomically advances the monotonic playback generation so any prior segment producers are
     * rejected immediately at admission once this segment begins.
     */
    @Override
    public long beginSegmentGeneration() {
        stateLock.lock();
        try {
            if (!accepting) {
                return activePlaybackGeneration;
            }
            long nextGeneration = ++activePlaybackGeneration;
            commands.offer(new Cmd(this::handleBeginSegment, null, null, true));
            return nextGeneration;
        } finally {
            stateLock.unlock();
        }
    }

    @Override
    public CompletableFuture<Void> captureFrame(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        return enqueueCapture(new CaptureOp(frame, false, UNFENCED_GENERATION));
    }

    @Override
    public CompletableFuture<Void> captureFrame(AudioFrame frame, long generation) {
        Objects.requireNonNull(frame, "frame");
        if (generation < 0L) {
            return CompletableFuture.failedFuture(revokedGeneration());
        }
        return enqueueCapture(new CaptureOp(frame, false, generation));
    }

    /** Flushes resampler state and the final partial frame without waiting for playout. */
    @Override
    public CompletableFuture<Void> flush() {
        return enqueueCapture(new CaptureOp(null, true, UNFENCED_GENERATION));
    }

    @Override
    public CompletableFuture<Void> flush(long generation) {
        if (generation < 0L) {
            return CompletableFuture.failedFuture(revokedGeneration());
        }
        return enqueueCapture(new CaptureOp(null, true, generation));
    }

    private CompletableFuture<Void> enqueueCapture(CaptureOp capture) {
        Cmd cmd = new Cmd(
                () -> handleCapture(capture),
                cause -> completeCapture(capture, cause),
                played -> completeCapture(
                        capture, new CancellationException("Audio buffer cleared")),
                true);
        stateLock.lock();
        try {
            if (!accepting) {
                return failedClosed();
            }
            if (capture.playbackGeneration != UNFENCED_GENERATION
                    && capture.playbackGeneration != activePlaybackGeneration) {
                return CompletableFuture.failedFuture(revokedGeneration());
            }
            commands.offer(cmd);
            return capture.future;
        } finally {
            stateLock.unlock();
        }
    }

    /** Clears queued audio immediately on the owner without waiting for remote subscription. */
    public CompletableFuture<Void> clearBuffer() {
        ClearOp clear = new ClearOp(false);
        return enqueueClear(clear) ? clear.clearFuture : failedClosed();
    }

    /**
     * Fences replacement until stale native captures settle and the trailing native clear runs,
     * completing immediately when no remote subscriber or in-flight capture exists.
     */
    @Override
    public CompletableFuture<PlaybackFinishedEvent> clearBufferAndWait() {
        ClearOp clear = new ClearOp(true);
        return enqueueClear(clear) ? clear.strongFuture : failedClosed();
    }

    /**
     * Advances and revokes the active playback generation under {@code stateLock} at clear
     * admission so suspended old TTS producers cannot sneak a frame into the next generation.
     */
    private boolean enqueueClear(ClearOp clear) {
        Cmd cmd = new Cmd(() -> handleClear(clear), clear::fail, null, false);
        stateLock.lock();
        try {
            if (!accepting) {
                return false;
            }
            long nextGeneration = ++activePlaybackGeneration;
            lastRevokedGeneration = nextGeneration - 1L;
            commands.offer(cmd);
            return true;
        } finally {
            stateLock.unlock();
        }
    }

    /** Pauses playout non-destructively and retains unplayed audio for zero-duplicate resume. */
    @Override
    public CompletableFuture<PlaybackFinishedEvent> pausePlayout() {
        CompletableFuture<PlaybackFinishedEvent> future = new CompletableFuture<>();
        return enqueue(new Cmd(
                () -> handlePause(future), future::completeExceptionally, null, false))
                ? future
                : failedClosed();
    }

    /** Resumes playout from the exact paused sample offset and drains deferred audio commands. */
    @Override
    public CompletableFuture<Void> resumePlayout() {
        CompletableFuture<Void> future = new CompletableFuture<>();
        return enqueue(new Cmd(
                () -> handleResume(future), future::completeExceptionally, null, false))
                ? future
                : failedClosed();
    }

    @Override
    public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
        CompletableFuture<PlaybackFinishedEvent> future = new CompletableFuture<>();
        Cmd cmd = new Cmd(
                () -> handlePlayoutWait(future),
                future::completeExceptionally,
                played -> future.complete(
                        new PlaybackFinishedEvent(played, durationOfSamples(played), true)),
                true);
        return enqueue(cmd) ? future : failedClosed();
    }

    /** Registers a non-blocking playhead listener and replays the latest snapshot on the owner. */
    @Override
    public AutoCloseable onPlayhead(Consumer<Duration> listener) {
        Objects.requireNonNull(listener, "listener");
        AutoCloseable registration = playhead.onPlayhead(listener);
        if (!enqueue(Cmd.control(() -> {
            if (!closing) {
                playhead.publish(listener);
            }
        }))) {
            try {
                registration.close();
            } catch (Exception ignored) {
            }
        }
        return registration;
    }

    /**
     * Requests teardown and waits bounded for owner close, avoiding self-join from owner callbacks.
     * Every pending future is failed by the close handler before native resources are released.
     */
    @Override
    public void close() {
        boolean initiate;
        stateLock.lock();
        try {
            initiate = accepting;
            if (initiate) {
                accepting = false;
                if (started && owner != null) {
                    commands.offer(CLOSE);
                }
            }
        } finally {
            stateLock.unlock();
        }
        playhead.close();
        if (initiate && !(started && owner != null)) {
            closeUnstarted();
            return;
        }
        if (Thread.currentThread() == ownerThread) {
            if (initiate) {
                handleCloseOnOwner();
            }
            return;
        }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(CLOSE_TIMEOUT_MS);
        try {
            closeDone.get(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            CompletableFuture<Void> pendingUnpublish = unpublishFuture;
            if (pendingUnpublish != null) {
                pendingUnpublish.get(
                        Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            }
        } catch (TimeoutException timeout) {
            LOGGER.warn("Timed out waiting for RoomIO audio output teardown");
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | CancellationException ignored) {
        }
    }

    private void closeUnstarted() {
        CancellationException cancellation = closedCancellation();
        drainQueuedCommands(cancellation);
        subscribed.completeExceptionally(cancellation);
        trackIdRef.get().completeExceptionally(cancellation);
        pipeline.clear();
        replayBuffer.clear();
        segmentQueuedDurationNanos = 0L;
        closeDone.complete(null);
    }

    /** Serialized admission gate for public and callback-submitted commands. */
    private boolean enqueue(Cmd command) {
        stateLock.lock();
        try {
            if (!accepting) {
                return false;
            }
            commands.offer(command);
            return true;
        } finally {
            stateLock.unlock();
        }
    }

    private void schedulePlayheadPoll() {
        if (playheadPollQueued.compareAndSet(false, true)
                && !enqueue(new Cmd(
                        () -> {
                            playheadPollQueued.set(false);
                            if (!closing) {
                                releasePlayhead();
                            }
                        },
                        cause -> playheadPollQueued.set(false),
                        null,
                        false))) {
            playheadPollQueued.set(false);
        }
    }

    /** Drains commands in FIFO order; all owner state transitions happen on this thread. */
    private void runOwner() {
        ownerThread = Thread.currentThread();
        try {
            while (true) {
                Cmd command = commands.take();
                if (command == CLOSE) {
                    handleCloseOnOwner();
                    break;
                }
                if (closing) {
                    command.fail(closedCancellation());
                    continue;
                }
                try {
                    if (command.audio) {
                        submitOnOwner(command);
                    } else {
                        command.run.run();
                    }
                } catch (Throwable failure) {
                    LOGGER.warn("Audio output owner command failed", failure);
                    command.fail(Exceptions.unwrap(failure));
                    failOwner(failure);
                }
                if (closing) {
                    drainQueuedCommands(closedCancellation());
                    break;
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            handleCloseOnOwner();
        } finally {
            drainQueuedCommands(closedCancellation());
            if (timer != null) {
                timer.shutdownNow();
            }
            if (owner != null) {
                owner.shutdown();
            }
        }
    }

    /** Marks the owner failed and tears down every waiter exactly once. */
    private void failOwner(Throwable failure) {
        Throwable cause = Exceptions.unwrap(failure);
        subscribed.completeExceptionally(cause);
        trackIdRef.get().completeExceptionally(cause);
        stateLock.lock();
        try {
            accepting = false;
        } finally {
            stateLock.unlock();
        }
        handleCloseOnOwner(cause);
    }

    private void handleCloseOnOwner() {
        handleCloseOnOwner(closedCancellation());
    }

    private void handleCloseOnOwner(Throwable terminalCause) {
        if (closedHandled) {
            return;
        }
        closedHandled = true;
        closing = true;
        state = State.CLOSED;
        reconcileKind = ReconcileKind.NONE;
        sourceRecoveryEpoch++;
        cancelSubscriberTimer();
        drainQueuedCommands(terminalCause);
        retireGeneration(terminalCause, true, true);
        subscribed.completeExceptionally(terminalCause);
        trackIdRef.get().completeExceptionally(terminalCause);
        pipeline.close();
        PublicationPort oldPublication = publication;
        publication = null;
        if (oldPublication != null) {
            try {
                unpublishFuture = oldPublication.unpublish();
            } catch (Throwable failure) {
                LOGGER.debug("Failed to unpublish RoomIO audio", failure);
            }
        }
        closeQuietly(recoveryCandidateSource);
        recoveryCandidateSource = null;
        closeQuietly(source);
        source = null;
        queuedDurationSeconds = 0.0;
        segmentQueuedDurationNanos = 0L;
        playhead.close();
        closeDone.complete(null);
    }

    /**
     * Retires the current logical playback generation in one place so clear timeouts, pause
     * timeouts, and close settle every capture, waiter, pause/resume future, and barrier without
     * stranding callers.
     */
    private void retireGeneration(Throwable cause, boolean failAllWaiters, boolean clearPending) {
        revokeActiveGeneration();
        paused = false;
        cancelReconcileTimer();
        if (clearPending) {
            while (!pending.isEmpty()) {
                pending.pollFirst().fail(cause);
            }
        }
        nativeQueue.clear();
        rearmWaitersWhenReplayDrains = false;
        for (CaptureOp capture : List.copyOf(activeCaptures)) {
            completeCapture(capture, cause);
        }
        activeCaptures.clear();
        inFlight.clear();
        if (failAllWaiters) {
            for (SegmentWaitEntry entry : List.copyOf(segmentWaiters)) {
                if (entry.waiter != null && !entry.waiter.done) {
                    playoutWaitTracker.completeExceptionally(entry.waiter, cause);
                } else {
                    entry.callerFuture.completeExceptionally(cause);
                }
                segmentWaiters.remove(entry);
            }
            playoutWaitTracker.failAll(cause);
        } else {
            failSegmentWaiters(cause);
            completeClearedPlayouts(cause);
        }
        if (pendingBarrierFuture != null) {
            pendingBarrierFuture.completeExceptionally(cause);
            pendingBarrierFuture = null;
        }
        if (pendingResumeFuture != null) {
            pendingResumeFuture.completeExceptionally(cause);
            pendingResumeFuture = null;
        }
        pipeline.clear();
        resetSegmentState();
        queuedDurationSeconds = 0.0;
        segmentQueuedDurationNanos = 0L;
    }

    private void revokeActiveGeneration() {
        stateLock.lock();
        try {
            long nextGeneration = ++activePlaybackGeneration;
            lastRevokedGeneration = nextGeneration - 1L;
        } finally {
            stateLock.unlock();
        }
    }

    private boolean isCaptureGenerationRevoked(CaptureOp capture) {
        if (capture.playbackGeneration == UNFENCED_GENERATION) {
            return false;
        }
        stateLock.lock();
        try {
            return capture.playbackGeneration <= lastRevokedGeneration;
        } finally {
            stateLock.unlock();
        }
    }

    private void drainQueuedCommands(Throwable failure) {
        for (Cmd queued; (queued = commands.poll()) != null; ) {
            if (queued != CLOSE) {
                queued.fail(failure);
            }
        }
    }

    /** Routes an audio operation through the owner FIFO or executes it immediately. */
    private void submitOnOwner(Cmd op) {
        if (!subscribedFlag || state != State.ACTIVE || paused
                || !inFlight.isEmpty() || !nativeQueue.isEmpty()) {
            pending.addLast(op);
        } else {
            executeAudioOp(op);
        }
    }

    private void executeAudioOp(Cmd op) {
        if (closing || state == State.CLOSED) {
            op.fail(closedCancellation());
        } else {
            op.run.run();
        }
    }

    /**
     * Strictly serializes native {@code AudioSource.captureFrame} calls so at most one capture is
     * in flight at a time, matching LiveKit FFI's single-slot backpressure contract.
     */
    private void pumpAndDrain() {
        if (pumping) {
            return;
        }
        pumping = true;
        try {
            while (!closing && subscribedFlag && state == State.ACTIVE && !paused) {
                if (inFlight.isEmpty() && !nativeQueue.isEmpty()) {
                    QueuedNativeFrame next = nativeQueue.pollFirst();
                    if (next.capture != null
                            && (next.capture.done || isCaptureGenerationRevoked(next.capture))) {
                        if (!next.capture.done) {
                            next.capture.remaining--;
                            if (next.capture.remaining == 0) {
                                completeCapture(
                                        next.capture,
                                        next.capture.failure != null
                                                ? next.capture.failure
                                                : revokedGeneration());
                            }
                        }
                        continue;
                    }
                    dispatchNativeFrame(next);
                    continue;
                }
                if (!inFlight.isEmpty() || !nativeQueue.isEmpty()) {
                    break;
                }
                if (rearmWaitersWhenReplayDrains) {
                    rearmWaitersWhenReplayDrains = false;
                    rearmPausedWaiters();
                }
                if (pending.isEmpty()) {
                    break;
                }
                executeAudioOp(pending.pollFirst());
            }
        } finally {
            pumping = false;
        }
    }

    private void handleStart() {
        if (closing) {
            return;
        }
        long startEpoch = sourceRecoveryEpoch;
        try {
            source = Objects.requireNonNull(
                    transport.createAudioSource(sampleRate, numChannels, QUEUE_SIZE_MS),
                    "createAudioSource returned null");
            CompletableFuture<PublicationPort> published = transport.publishAudioTrack(
                    source, LiveKitWire.AUDIO_TRACK_NAME);
            Objects.requireNonNull(published, "publishAudioTrack future");
            published.whenComplete((result, failure) -> {
                Cmd cmd = new Cmd(
                        () -> handlePublished(startEpoch, result, failure),
                        cause -> unpublishQuietly(result),
                        null,
                        false);
                if (!enqueue(cmd)) {
                    unpublishQuietly(result);
                }
            });
        } catch (Throwable failure) {
            failTerminalOwner(startEpoch, failure);
        }
    }

    private void handlePublished(long subEpoch, PublicationPort result, Throwable failure) {
        if (closing || subEpoch != sourceRecoveryEpoch) {
            unpublishQuietly(result);
            return;
        }
        if (failure != null) {
            failTerminalOwner(subEpoch, failure);
            return;
        }
        if (result == null) {
            failTerminalOwner(subEpoch, new IllegalStateException("Missing audio publication"));
            return;
        }
        try {
            publication = result;
            trackIdRef.get().complete(result.trackId());
            CompletableFuture<Void> subscription = Objects.requireNonNull(
                    result.waitForSubscription(), "waitForSubscription future");
            if (!subscription.isDone()) {
                scheduleSubscriberTimeout(subEpoch, false);
            }
            subscription.whenComplete((ignored, subscriptionFailure) -> enqueue(Cmd.control(() -> {
                if (closing || subEpoch != sourceRecoveryEpoch) {
                    return;
                }
                cancelSubscriberTimer();
                if (subscriptionFailure != null) {
                    failTerminalOwner(subEpoch, subscriptionFailure);
                    return;
                }
                if (!subscribedFlag) {
                    subscribedFlag = true;
                    subscribed.complete(null);
                    pumpAndDrain();
                }
            })));
        } catch (Throwable startFailure) {
            failTerminalOwner(subEpoch, startFailure);
        }
    }

    private void unpublishQuietly(PublicationPort result) {
        if (result == null) {
            return;
        }
        try {
            CompletableFuture<Void> future = result.unpublish();
            if (future != null) {
                future.whenComplete((ignored, failure) -> {
                    if (failure != null) {
                        LOGGER.debug("Failed to unpublish late RoomIO audio", failure);
                    }
                });
            }
        } catch (Throwable failure) {
            LOGGER.debug("Failed to unpublish late RoomIO audio", failure);
        }
    }

    private void handleBeginSegment() {
        if (closing) {
            return;
        }
        resetSegmentState();
    }

    private void handleCapture(CaptureOp capture) {
        if (closing) {
            completeCapture(capture, closedCancellation());
            return;
        }
        if (capture.done) {
            return;
        }
        if (isCaptureGenerationRevoked(capture)) {
            completeCapture(capture, revokedGeneration());
            return;
        }
        activeCaptures.add(capture);
        try {
            List<AudioFrame> frames =
                    capture.flush ? pipeline.flush() : pipeline.push(capture.frame);
            int queuedCount = 0;
            for (AudioFrame frame : frames) {
                if (frame.samplesPerChannel() <= 0) {
                    continue;
                }
                if (source == null) {
                    throw new IllegalStateException("Audio source is not published");
                }
                capture.remaining++;
                nativeQueue.addLast(new QueuedNativeFrame(capture, frame, true));
                queuedCount++;
            }
            if (queuedCount == 0 && capture.remaining == 0) {
                completeCapture(capture, capture.failure);
                return;
            }
            updateQueuedDuration();
            pumpAndDrain();
        } catch (Throwable failure) {
            completeCapture(capture, Exceptions.unwrap(failure));
        }
    }

    /** Counts success only on native completion so failed captures never advance the playhead. */
    private void dispatchNativeFrame(QueuedNativeFrame item) {
        AudioFrame frame = item.frame;
        if (frame.samplesPerChannel() == 0) {
            return;
        }
        if (source == null) {
            throw new IllegalStateException("Audio source is not published");
        }
        CaptureOp capture = item.capture;
        boolean recordInSegment = item.recordInSegment;
        long samples = frame.samplesPerChannel();
        generationCapturedSamples += samples;
        ReplayableAudioBuffer.Slot replaySlot = recordInSegment ? replayBuffer.reserve(frame) : null;
        AudioSourcePort activeSource = source;
        NativeCapture nativeCapture = new NativeCapture(
                capture, generation, activeSource, frame, samples, recordInSegment, replaySlot);
        inFlight.add(nativeCapture);
        CompletableFuture<Void> future;
        try {
            future = Objects.requireNonNull(
                    activeSource.captureFrame(frame), "captureFrame future");
        } catch (Throwable failure) {
            future = CompletableFuture.failedFuture(failure);
        }
        queuedDurationSeconds = activeSource.queuedDurationSeconds();
        updateQueuedDuration();
        if (future.isDone()) {
            Throwable immediateFailure = null;
            try {
                future.join();
            } catch (Throwable failure) {
                immediateFailure = Exceptions.unwrap(failure);
            }
            settleNative(nativeCapture, immediateFailure);
            if (capture != null && !capture.done && capture.remaining == 0) {
                completeCapture(capture, capture.failure);
            }
        } else {
            future.whenComplete((ignored, failure) -> enqueue(
                    Cmd.control(() -> handleNativeCompleted(nativeCapture, failure))));
        }
    }

    private void settleNative(NativeCapture nativeCapture, Throwable failure) {
        // Isolate callbacks originating from a destroyed/wedged AudioSource replaced by recovery.
        if (nativeCapture.source != source) {
            return;
        }
        inFlight.remove(nativeCapture);
        CaptureOp capture = nativeCapture.capture;
        if (failure == null) {
            globalSubmittedSamples += nativeCapture.samples;
            if (nativeCapture.generation == generation && (capture == null || !capture.done)) {
                generationSubmittedSamples += nativeCapture.samples;
                if (nativeCapture.recordInSegment) {
                    acceptIntoSegment(nativeCapture.replaySlot, nativeCapture.samples);
                }
            } else if (nativeCapture.recordInSegment
                    && state == State.RECONCILING
                    && reconcileKind == ReconcileKind.PAUSE) {
                acceptIntoSegment(nativeCapture.replaySlot, nativeCapture.samples);
            } else if (nativeCapture.replaySlot != null) {
                replayBuffer.settle(nativeCapture.replaySlot, false);
            }
        } else {
            if (nativeCapture.replaySlot != null) {
                replayBuffer.settle(nativeCapture.replaySlot, false);
            }
            if (nativeCapture.generation == generation) {
                generationCapturedSamples = Math.max(
                        0L, generationCapturedSamples - nativeCapture.samples);
            }
            if (capture != null && !capture.done && capture.failure == null) {
                capture.failure = Exceptions.unwrap(failure);
            }
        }
        releasePlayhead();
        updateQueuedDuration();
        if (capture != null && !capture.done) {
            capture.remaining--;
        }
    }

    private void acceptIntoSegment(ReplayableAudioBuffer.Slot replaySlot, long samples) {
        replayBuffer.settle(replaySlot, true);
        globalLogicalSubmittedSamples += samples;
        currentSegment = currentSegment.withAdditionalSamples(samples);
    }

    private void handleNativeCompleted(NativeCapture nativeCapture, Throwable failure) {
        if (closing || nativeCapture.source != source) {
            return;
        }
        settleNative(nativeCapture, failure);
        CaptureOp capture = nativeCapture.capture;
        if (capture != null && !capture.done && capture.remaining == 0) {
            completeCapture(capture, capture.failure);
        }
        if (state == State.RECONCILING && inFlight.isEmpty()) {
            finishReconciliation();
        } else if (state == State.ACTIVE && !paused && inFlight.isEmpty()) {
            pumpAndDrain();
        }
    }

    private void handleClear(ClearOp op) {
        if (closing || state == State.CLOSED) {
            op.fail(closedCancellation());
            return;
        }
        if (pendingBarrierFuture != null) {
            pendingBarrierFuture.completeExceptionally(
                    new CancellationException("Audio clear was superseded"));
            pendingBarrierFuture = null;
        }
        if (pendingResumeFuture != null) {
            pendingResumeFuture.completeExceptionally(
                    new CancellationException("Audio clear was superseded"));
            pendingResumeFuture = null;
        }
        completeClearedPlayouts(new CancellationException("Audio clear was superseded"));

        long played = paused ? pausedSegmentSamples : snapshotSegmentPlayedSamples();
        playhead.publish();

        while (!pending.isEmpty()) {
            pending.pollFirst().clear(played);
        }
        nativeQueue.clear();
        rearmWaitersWhenReplayDrains = false;
        paused = false;
        long oldGeneration = generation;
        generation++;
        cancelReconcileTimer();

        for (CaptureOp capture : List.copyOf(activeCaptures)) {
            completeCapture(capture, new CancellationException("Audio buffer cleared"));
        }
        if (!segmentWaiters.isEmpty()) {
            for (SegmentWaitEntry entry : List.copyOf(segmentWaiters)) {
                if (entry.detachedForPause) {
                    entry.callerFuture.complete(
                            new PlaybackFinishedEvent(played, durationOfSamples(played), true));
                    segmentWaiters.remove(entry);
                }
            }
        }
        playoutWaitTracker.deferCleared(oldGeneration, currentSegment.submittedSamples(), played);
        pipeline.clear();
        resetSegmentState();

        if (state == State.RECOVERING) {
            // Wedged old source was already discarded; complete immediately while rebuild finishes.
            completeClearedPlayouts(null);
            if (op.strong) {
                op.strongFuture.complete(
                        new PlaybackFinishedEvent(played, durationOfSamples(played), true));
            }
            op.clearFuture.complete(null);
            return;
        }

        if (source != null) {
            source.clearQueue();
        }
        queuedDurationSeconds = 0.0;
        segmentQueuedDurationNanos = 0L;

        boolean needReconcile = !inFlight.isEmpty();
        if (needReconcile) {
            state = State.RECONCILING;
            reconcileKind = ReconcileKind.CLEAR;
            if (op.strong) {
                pendingBarrierFuture = op.strongFuture;
                pendingBarrierPlayedSamples = played;
            }
            long barrierGeneration = generation;
            if (timer != null) {
                reconcileTimer = timer.schedule(
                        () -> enqueue(Cmd.control(() -> handleReconcileTimeout(barrierGeneration))),
                        RECONCILE_TIMEOUT_MS,
                        TimeUnit.MILLISECONDS);
            }
        } else {
            state = State.ACTIVE;
            reconcileKind = ReconcileKind.NONE;
            completeClearedPlayouts(null);
            if (op.strong) {
                op.strongFuture.complete(
                        new PlaybackFinishedEvent(played, durationOfSamples(played), true));
            }
        }
        op.clearFuture.complete(null);
    }

    private void handlePause(CompletableFuture<PlaybackFinishedEvent> future) {
        if (closing || state == State.CLOSED) {
            future.completeExceptionally(closedCancellation());
            return;
        }
        if (paused) {
            if (state == State.RECONCILING && reconcileKind == ReconcileKind.PAUSE
                    && pendingBarrierFuture != null) {
                pendingBarrierFuture.whenComplete((event, failure) -> {
                    if (failure != null) {
                        future.completeExceptionally(Exceptions.unwrap(failure));
                    } else {
                        future.complete(event);
                    }
                });
            } else {
                future.complete(new PlaybackFinishedEvent(
                        pausedSegmentSamples, durationOfSamples(pausedSegmentSamples), true));
            }
            return;
        }
        if (state == State.RECOVERING
                || (state == State.RECONCILING && reconcileKind == ReconcileKind.CLEAR)) {
            paused = true;
            pausedSegmentSamples = 0L;
            generationBaseSegmentSamples = 0L;
            future.complete(new PlaybackFinishedEvent(0L, Duration.ZERO, true));
            return;
        }

        long played = snapshotSegmentPlayedSamples();
        replayBuffer.trimPlayedPrefix(played);
        nativeQueue.removeIf(item -> !item.recordInSegment);
        rearmWaitersWhenReplayDrains = false;
        paused = true;
        pausedSegmentSamples = played;
        generationBaseSegmentSamples = played;
        generationSubmittedSamples = 0L;
        generationCapturedSamples = 0L;
        generation++;
        cancelReconcileTimer();

        for (SegmentWaitEntry entry : segmentWaiters) {
            if (!entry.detachedForPause && entry.waiter != null && !entry.waiter.done) {
                entry.detachedForPause = true;
                playoutWaitTracker.complete(
                        entry.waiter, new PlaybackFinishedEvent(0L, Duration.ZERO, false));
                entry.waiter = null;
            }
        }

        if (source != null) {
            source.clearQueue();
        }
        queuedDurationSeconds = 0.0;
        segmentQueuedDurationNanos = 0L;

        if (!inFlight.isEmpty()) {
            state = State.RECONCILING;
            reconcileKind = ReconcileKind.PAUSE;
            pendingBarrierFuture = future;
            pendingBarrierPlayedSamples = played;
            long barrierGeneration = generation;
            if (timer != null) {
                reconcileTimer = timer.schedule(
                        () -> enqueue(Cmd.control(() -> handleReconcileTimeout(barrierGeneration))),
                        RECONCILE_TIMEOUT_MS,
                        TimeUnit.MILLISECONDS);
            }
        } else {
            future.complete(new PlaybackFinishedEvent(
                    played, durationOfSamples(played), true));
        }
    }

    private void handleResume(CompletableFuture<Void> future) {
        if (closing || state == State.CLOSED) {
            future.completeExceptionally(closedCancellation());
            return;
        }
        if (state == State.RECONCILING && reconcileKind == ReconcileKind.PAUSE) {
            if (pendingResumeFuture == null) {
                pendingResumeFuture = future;
            } else {
                pendingResumeFuture.whenComplete((ignored, failure) -> {
                    if (failure != null) {
                        future.completeExceptionally(Exceptions.unwrap(failure));
                    } else {
                        future.complete(null);
                    }
                });
            }
            return;
        }
        if (!paused) {
            future.complete(null);
            return;
        }
        performResume(future);
    }

    private void performResume(CompletableFuture<Void> future) {
        paused = false;
        generationBaseSegmentSamples = pausedSegmentSamples;
        generationSubmittedSamples = 0L;
        generationCapturedSamples = 0L;

        if (!subscribedFlag || state != State.ACTIVE) {
            future.complete(null);
            return;
        }

        try {
            List<AudioFrame> unplayed = replayBuffer.sliceFrom(pausedSegmentSamples);
            // Prepend in reverse so unplayed replay frames play strictly before unsent captures.
            for (int i = unplayed.size() - 1; i >= 0; i--) {
                AudioFrame frame = unplayed.get(i);
                if (frame.samplesPerChannel() > 0) {
                    nativeQueue.addFirst(new QueuedNativeFrame(null, frame, false));
                }
            }
            rearmWaitersWhenReplayDrains = !segmentWaiters.isEmpty();
            updateQueuedDuration();
            pumpAndDrain();
            future.complete(null);
        } catch (Throwable failure) {
            future.completeExceptionally(Exceptions.unwrap(failure));
            failOwner(failure);
        }
    }

    private void rearmPausedWaiters() {
        if (segmentWaiters.isEmpty()) {
            return;
        }
        for (SegmentWaitEntry entry : List.copyOf(segmentWaiters)) {
            if (!entry.detachedForPause) {
                continue;
            }
            entry.detachedForPause = false;
            if (generationCapturedSamples == 0L) {
                segmentWaiters.remove(entry);
                long played = Math.min(entry.targetSamples, currentSegment.submittedSamples());
                entry.callerFuture.complete(
                        new PlaybackFinishedEvent(played, durationOfSamples(played), false));
                continue;
            }
            if (source == null) {
                segmentWaiters.remove(entry);
                entry.callerFuture.completeExceptionally(
                        new IllegalStateException("Audio source is not published"));
                continue;
            }
            registerPlayoutWait(entry);
        }
        if (segmentWaiters.isEmpty()) {
            resetSegmentState();
        }
    }

    /**
     * Fails the timed-out clear/pause barrier, retires the active generation (settling every
     * capture, waiter, pause/resume future, and barrier), destroys the wedged AudioSource, and
     * rebuilds + republishes a fresh AudioSource on the owner thread.
     */
    private void handleReconcileTimeout(long barrierGeneration) {
        if (state != State.RECONCILING || barrierGeneration != generation || closing) {
            return;
        }
        reconcileTimer = null;
        TimeoutException timeout = new TimeoutException(
                "Previous native audio capture did not settle before the clear barrier timeout");
        boolean failAllWaiters = reconcileKind == ReconcileKind.PAUSE;
        retireGeneration(timeout, failAllWaiters, false);
        enterRecoveryState();
        rebuildSourceOnOwner();
    }

    private void enterRecoveryState() {
        state = State.RECOVERING;
        reconcileKind = ReconcileKind.NONE;
        generation++;
        recoveringRetiredEpoch = sourceRecoveryEpoch;
        sourceRecoveryEpoch++;
        recoveryAttempt = 0;
        cancelSubscriberTimer();
        inFlight.clear();
        nativeQueue.clear();
        rearmWaitersWhenReplayDrains = false;
        AudioSourcePort oldCandidate = recoveryCandidateSource;
        recoveryCandidateSource = null;
        AudioSourcePort oldSource = source;
        source = null;
        PublicationPort oldPublication = publication;
        publication = null;
        /* Replace a completed trackId future so captions after recovery use the new track ID. */
        CompletableFuture<String> currentTrackId = trackIdRef.get();
        if (currentTrackId.isDone()) {
            trackIdRef.set(new CompletableFuture<>());
        }
        closeQuietly(oldCandidate);
        closeQuietly(oldSource);
        unpublishQuietly(oldPublication);
        queuedDurationSeconds = 0.0;
        segmentQueuedDurationNanos = 0L;
        pipeline.clear();
        resetSegmentState();
    }

    private void rebuildSourceOnOwner() {
        if (closing) {
            return;
        }
        long recoveryEpoch = sourceRecoveryEpoch;
        recoveryAttempt++;
        AudioSourcePort candidateSource = null;
        try {
            candidateSource = Objects.requireNonNull(
                    transport.createAudioSource(sampleRate, numChannels, QUEUE_SIZE_MS),
                    "createAudioSource returned null");
            recoveryCandidateSource = candidateSource;
            AudioSourcePort capturedCandidate = candidateSource;
            CompletableFuture<PublicationPort> published = Objects.requireNonNull(
                    transport.publishAudioTrack(capturedCandidate, LiveKitWire.AUDIO_TRACK_NAME),
                    "publishAudioTrack future");
            if (published.isDone()) {
                PublicationPort result = published.join();
                handleRecoveredPublished(recoveryEpoch, capturedCandidate, result, null);
            } else {
                published.whenComplete((result, failure) -> {
                    Cmd cmd = new Cmd(
                            () -> handleRecoveredPublished(
                                    recoveryEpoch, capturedCandidate, result, failure),
                            cause -> {
                                unpublishQuietly(result);
                                closeQuietly(capturedCandidate);
                            },
                            null,
                            false);
                    if (!enqueue(cmd)) {
                        unpublishQuietly(result);
                        closeQuietly(capturedCandidate);
                    }
                });
            }
        } catch (Throwable failure) {
            handleRecoveryFailure(recoveryEpoch, candidateSource, null, failure);
        }
    }

    private void handleRecoveryFailure(
            long recoveryEpoch,
            AudioSourcePort candidateSource,
            PublicationPort candidatePublication,
            Throwable failure) {
        if (closing || recoveryEpoch != sourceRecoveryEpoch) {
            unpublishQuietly(candidatePublication);
            closeQuietly(candidateSource);
            return;
        }
        if (recoveryCandidateSource == candidateSource) {
            recoveryCandidateSource = null;
        }
        Throwable cause = Exceptions.unwrap(failure);
        unpublishQuietly(candidatePublication);
        closeQuietly(candidateSource);
        if (recoveryAttempt < MAX_RECOVERY_ATTEMPTS) {
            LOGGER.warn("Audio output source recovery attempt {} failed; retrying",
                    recoveryAttempt, cause);
            rebuildSourceOnOwner();
            return;
        }
        LOGGER.warn("Audio output source recovery failed permanently after {} attempts",
                recoveryAttempt, cause);
        failTerminalOwner(recoveryEpoch, cause);
    }

    private void handleRecoveredPublished(
            long recoveryEpoch,
            AudioSourcePort candidateSource,
            PublicationPort result,
            Throwable failure) {
        if (closing || recoveryEpoch != sourceRecoveryEpoch) {
            unpublishQuietly(result);
            closeQuietly(candidateSource);
            return;
        }
        if (failure != null) {
            handleRecoveryFailure(recoveryEpoch, candidateSource, result, failure);
            return;
        }
        if (result == null) {
            handleRecoveryFailure(
                    recoveryEpoch,
                    candidateSource,
                    null,
                    new IllegalStateException("Missing audio publication during recovery"));
            return;
        }
        try {
            CompletableFuture<Void> subscription = Objects.requireNonNull(
                    result.waitForSubscription(), "waitForSubscription future");
            if (subscription.isDone()) {
                // Verify subscription before accepting candidate or publishing its trackId.
                subscription.join();
                acceptRecoveredCandidate(recoveryEpoch, candidateSource, result, true);
                pumpAndDrain();
            } else {
                acceptRecoveredCandidate(recoveryEpoch, candidateSource, result, false);
                scheduleSubscriberTimeout(recoveryEpoch, true);
                subscription.whenComplete((ignored, subscriptionFailure) -> enqueue(
                        Cmd.control(() -> {
                            if (closing || recoveryEpoch != sourceRecoveryEpoch) {
                                return;
                            }
                            cancelSubscriberTimer();
                            if (subscriptionFailure != null) {
                                failTerminalOwner(recoveryEpoch, subscriptionFailure);
                                return;
                            }
                            if (!subscribedFlag) {
                                subscribedFlag = true;
                                pumpAndDrain();
                            }
                        })));
            }
        } catch (Throwable recoveryFailure) {
            handleRecoveryFailure(recoveryEpoch, candidateSource, result, recoveryFailure);
        }
    }

    /** Atomically commits an accepted recovery candidate and publishes its track ID. */
    private void acceptRecoveredCandidate(
            long recoveryEpoch,
            AudioSourcePort candidateSource,
            PublicationPort candidatePublication,
            boolean isSubscribed) {
        if (recoveryCandidateSource == candidateSource) {
            recoveryCandidateSource = null;
        }
        source = candidateSource;
        publication = candidatePublication;
        subscribedFlag = isSubscribed;
        state = State.ACTIVE;
        trackIdRef.get().complete(candidatePublication.trackId());
        long recoveredEpoch = recoveringRetiredEpoch >= 0L ? recoveringRetiredEpoch : recoveryEpoch;
        recoveringRetiredEpoch = -1L;
        emitRecoveryOutcome(new RecoveryOutcome(recoveredEpoch, true, null));
    }

    private void scheduleSubscriberTimeout(long expectedEpoch, boolean duringRecovery) {
        cancelSubscriberTimer();
        Duration effectiveTimeout = !subscriberWaitTimeout.isZero()
                ? subscriberWaitTimeout
                : (duringRecovery ? DEFAULT_RECOVERY_SUBSCRIBER_TIMEOUT : Duration.ZERO);
        if (effectiveTimeout.isZero()) {
            return;
        }
        ScheduledExecutorService scheduler = timer;
        if (scheduler == null) {
            return;
        }
        long timeoutMs = Math.max(1L, effectiveTimeout.toMillis());
        subscriberTimer = scheduler.schedule(
                () -> enqueue(Cmd.control(
                        () -> handleSubscriberTimeout(expectedEpoch, timeoutMs))),
                timeoutMs,
                TimeUnit.MILLISECONDS);
    }

    private void handleSubscriberTimeout(long expectedEpoch, long timeoutMs) {
        if (closing || subscribedFlag || expectedEpoch != sourceRecoveryEpoch) {
            return;
        }
        subscriberTimer = null;
        TimeoutException timeout = new TimeoutException(
                "Timed out waiting for remote audio subscriber after " + timeoutMs + "ms");
        failTerminalOwner(expectedEpoch, timeout);
    }

    /**
     * Emits exactly one negative {@link RecoveryOutcome} tagged with {@code epoch} before closing
     * the owner so sessions never stay alive with permanently unusable output.
     */
    private void failTerminalOwner(long epoch, Throwable failure) {
        Throwable cause = Exceptions.unwrap(failure);
        if (!terminalOutcomeEmitted) {
            terminalOutcomeEmitted = true;
            emitRecoveryOutcome(new RecoveryOutcome(epoch, false, cause));
        }
        failOwner(cause);
    }

    private void cancelSubscriberTimer() {
        if (subscriberTimer != null) {
            subscriberTimer.cancel(false);
            subscriberTimer = null;
        }
    }

    private void emitRecoveryOutcome(RecoveryOutcome outcome) {
        for (Consumer<RecoveryOutcome> listener : recoveryListeners) {
            try {
                listener.accept(outcome);
            } catch (Throwable failure) {
                LOGGER.warn("Audio recovery outcome listener failed", failure);
            }
        }
    }

    /** Runs the trailing native clear and resumes deferred FIFO operations after late settlement. */
    private void finishReconciliation() {
        ReconcileKind kind = reconcileKind;
        state = State.ACTIVE;
        reconcileKind = ReconcileKind.NONE;
        cancelReconcileTimer();
        CompletableFuture<PlaybackFinishedEvent> barrier = pendingBarrierFuture;
        long barrierPlayed = pendingBarrierPlayedSamples;
        pendingBarrierFuture = null;
        try {
            if (source != null) {
                source.clearQueue();
            }
            queuedDurationSeconds = 0.0;
            if (kind == ReconcileKind.CLEAR) {
                completeClearedPlayouts(null);
            }
            if (barrier != null) {
                if (closing) {
                    barrier.completeExceptionally(closedCancellation());
                } else {
                    barrier.complete(new PlaybackFinishedEvent(
                            barrierPlayed, durationOfSamples(barrierPlayed), true));
                }
            }
        } catch (Throwable failure) {
            LOGGER.warn("Audio output reconciliation failed", failure);
            if (barrier != null) {
                barrier.completeExceptionally(Exceptions.unwrap(failure));
            }
            failOwner(failure);
            return;
        }
        if (closing) {
            return;
        }
        if (kind == ReconcileKind.PAUSE && pendingResumeFuture != null) {
            CompletableFuture<Void> resume = pendingResumeFuture;
            pendingResumeFuture = null;
            performResume(resume);
            return;
        }
        pumpAndDrain();
    }

    private void handlePlayoutWait(CompletableFuture<PlaybackFinishedEvent> future) {
        if (closing) {
            future.completeExceptionally(closedCancellation());
            return;
        }
        long targetSamples = currentSegment.submittedSamples()
                + pendingInFlightSegmentSamples();
        if (targetSamples == 0L) {
            future.complete(new PlaybackFinishedEvent(0L, Duration.ZERO, false));
            resetSegmentState();
            return;
        }
        if (source == null) {
            future.completeExceptionally(
                    new IllegalStateException("Audio source is not published"));
            return;
        }
        SegmentWaitEntry entry = new SegmentWaitEntry(future, targetSamples);
        segmentWaiters.add(entry);
        registerPlayoutWait(entry);
    }

    private void registerPlayoutWait(SegmentWaitEntry entry) {
        CompletableFuture<PlaybackFinishedEvent> trackerFuture = new CompletableFuture<>();
        PlayoutWait waiter = playoutWaitTracker.create(generation, trackerFuture);
        waiter.targetSamples = entry.targetSamples;
        entry.waiter = waiter;
        trackerFuture.whenComplete((event, failure) -> {
            if (entry.detachedForPause) {
                return;
            }
            segmentWaiters.remove(entry);
            if (failure == null && !event.interrupted() && segmentWaiters.isEmpty()) {
                resetSegmentState();
            }
            if (failure != null) {
                entry.callerFuture.completeExceptionally(failure);
            } else {
                entry.callerFuture.complete(event);
            }
        });
        try {
            CompletableFuture<Void> nativeWait = Objects.requireNonNull(
                    source.waitForPlayout(), "waitForPlayout future");
            nativeWait.whenComplete((ignored, failure) -> enqueue(
                    Cmd.control(() -> handlePlayoutCompleted(entry, waiter, failure))));
        } catch (Throwable failure) {
            playoutWaitTracker.completeExceptionally(waiter, Exceptions.unwrap(failure));
        }
    }

    private void handlePlayoutCompleted(
            SegmentWaitEntry entry, PlayoutWait waiter, Throwable failure) {
        if (waiter.done || waiter.clearPending || entry.detachedForPause) {
            return;
        }
        if (paused || (state == State.RECONCILING && reconcileKind == ReconcileKind.PAUSE)) {
            return;
        }
        if (failure != null) {
            if (waiter.requestedGeneration != generation) {
                return;
            }
            playoutWaitTracker.completeExceptionally(waiter, Exceptions.unwrap(failure));
            return;
        }
        if (waiter.requestedGeneration != generation) {
            playoutWaitTracker.complete(waiter, new PlaybackFinishedEvent(0L, Duration.ZERO, true));
            return;
        }
        long played = Math.min(waiter.targetSamples, currentSegment.submittedSamples());
        long candidateGlobal = currentSegment.startGlobalSample() + played;
        if (candidateGlobal > globalPlayedSamples) {
            globalPlayedSamples = candidateGlobal;
        }
        playhead.snapshot(played, sampleRate);
        playoutWaitTracker.complete(
                waiter, new PlaybackFinishedEvent(played, durationOfSamples(played), false));
    }

    private long pendingInFlightSegmentSamples() {
        long pendingSamples = 0L;
        for (NativeCapture nc : inFlight) {
            if (nc.generation == generation && nc.source == source && nc.recordInSegment) {
                pendingSamples += nc.samples;
            }
        }
        return pendingSamples;
    }

    private long snapshotSegmentPlayedSamples() {
        double queued = source == null ? queuedDurationSeconds : source.queuedDurationSeconds();
        long queuedSamples = Math.max(0L, Math.round(queued * sampleRate));
        long genPlayed = Math.max(0L, generationSubmittedSamples - queuedSamples);
        long rawSegmentPlayed = generationBaseSegmentSamples + genPlayed;
        long candidateGlobal = currentSegment.startGlobalSample()
                + Math.min(currentSegment.submittedSamples(), rawSegmentPlayed);
        if (candidateGlobal > globalPlayedSamples) {
            globalPlayedSamples = candidateGlobal;
        }
        long relative = currentSegment.relativePlayedSamples(globalPlayedSamples);
        return playhead.snapshot(relative, sampleRate);
    }

    private void resetSegmentState() {
        segmentId++;
        currentSegment = new PlaybackSegment(segmentId, globalLogicalSubmittedSamples, 0L);
        replayBuffer.clear();
        generationSubmittedSamples = 0L;
        generationCapturedSamples = 0L;
        generationBaseSegmentSamples = 0L;
        pausedSegmentSamples = 0L;
        segmentQueuedDurationNanos = 0L;
        playhead.reset();
    }

    private void failSegmentWaiters(Throwable failure) {
        for (SegmentWaitEntry entry : List.copyOf(segmentWaiters)) {
            if (entry.detachedForPause) {
                entry.callerFuture.completeExceptionally(failure);
                segmentWaiters.remove(entry);
            }
        }
    }

    private void cancelReconcileTimer() {
        if (reconcileTimer != null) {
            reconcileTimer.cancel(false);
            reconcileTimer = null;
        }
    }

    private void releasePlayhead() {
        if (closing || state != State.ACTIVE || paused) {
            return;
        }
        queuedDurationSeconds = source == null ? 0.0 : source.queuedDurationSeconds();
        long queuedSamples = Math.max(0L, Math.round(queuedDurationSeconds * sampleRate));
        long genPlayed = Math.max(0L, generationSubmittedSamples - queuedSamples);
        long rawSegmentPlayed = generationBaseSegmentSamples + genPlayed;
        long candidateGlobal = currentSegment.startGlobalSample()
                + Math.min(currentSegment.submittedSamples(), rawSegmentPlayed);
        if (candidateGlobal > globalPlayedSamples) {
            globalPlayedSamples = candidateGlobal;
        }
        long segmentPlayed = currentSegment.relativePlayedSamples(globalPlayedSamples);
        playhead.snapshot(segmentPlayed, sampleRate);
        replayBuffer.trimPlayedPrefix(segmentPlayed);
        updateQueuedDuration();
        playhead.publish();
    }

    private void updateQueuedDuration() {
        if (closing || state == State.CLOSED) {
            segmentQueuedDurationNanos = 0L;
            return;
        }
        long segmentPlayed = currentSegment.relativePlayedSamples(globalPlayedSamples);
        long unplayedSamples = Math.max(
                0L,
                (generationBaseSegmentSamples + generationCapturedSamples
                        + pendingNativeQueueSamples()) - segmentPlayed);
        long nativeQueuedSamples = Math.max(0L, Math.round(queuedDurationSeconds * sampleRate));
        long effectiveSamples = Math.max(unplayedSamples, nativeQueuedSamples);
        segmentQueuedDurationNanos = durationOfSamples(effectiveSamples).toNanos();
    }

    private long pendingNativeQueueSamples() {
        long samples = 0L;
        for (QueuedNativeFrame item : nativeQueue) {
            samples += item.frame.samplesPerChannel();
        }
        return samples;
    }

    private void completeClearedPlayouts(Throwable failure) {
        playoutWaitTracker.completeCleared(failure, this::durationOfSamples);
    }

    private Duration durationOfSamples(long samples) {
        return Duration.ofNanos(Math.round(samples * 1_000_000_000.0 / sampleRate));
    }

    private void completeCapture(CaptureOp capture, Throwable failure) {
        if (capture.done) {
            return;
        }
        capture.done = true;
        activeCaptures.remove(capture);
        if (failure == null) {
            capture.future.complete(null);
        } else {
            capture.future.completeExceptionally(failure);
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable failure) {
            LOGGER.debug("Failed to close RoomIO audio resource", failure);
        }
    }

    private static CancellationException closedCancellation() {
        return new CancellationException("Audio output is closed");
    }

    private static CancellationException revokedGeneration() {
        return new CancellationException("Audio output generation revoked");
    }

    private static <T> CompletableFuture<T> failedClosed() {
        return CompletableFuture.failedFuture(closedCancellation());
    }

    /** One owner command; audio commands participate in the pre-subscription/reconcile FIFO. */
    private record Cmd(
            Runnable run,
            Consumer<Throwable> onFail,
            Consumer<Long> onClear,
            boolean audio) {
        static Cmd control(Runnable run) {
            return new Cmd(run, null, null, false);
        }

        void fail(Throwable failure) {
            if (onFail != null) {
                onFail.accept(failure);
            }
        }

        void clear(long playedSamples) {
            if (onClear != null) {
                onClear.accept(playedSamples);
            }
        }
    }

    private static final class CaptureOp {
        private final AudioFrame frame;
        private final boolean flush;
        private final long playbackGeneration;
        private final CompletableFuture<Void> future = new CompletableFuture<>();
        private boolean done;
        private int remaining;
        private Throwable failure;

        private CaptureOp(AudioFrame frame, boolean flush, long playbackGeneration) {
            this.frame = frame;
            this.flush = flush;
            this.playbackGeneration = playbackGeneration;
        }
    }

    private static final class ClearOp {
        private final boolean strong;
        private final CompletableFuture<Void> clearFuture = new CompletableFuture<>();
        private final CompletableFuture<PlaybackFinishedEvent> strongFuture;

        private ClearOp(boolean strong) {
            this.strong = strong;
            this.strongFuture = strong ? new CompletableFuture<>() : null;
        }

        private void fail(Throwable failure) {
            clearFuture.completeExceptionally(failure);
            if (strongFuture != null) {
                strongFuture.completeExceptionally(failure);
            }
        }
    }

    private static final class SegmentWaitEntry {
        private final CompletableFuture<PlaybackFinishedEvent> callerFuture;
        private final long targetSamples;
        private PlayoutWait waiter;
        private boolean detachedForPause;

        private SegmentWaitEntry(
                CompletableFuture<PlaybackFinishedEvent> callerFuture, long targetSamples) {
            this.callerFuture = callerFuture;
            this.targetSamples = targetSamples;
        }
    }

    private record NativeCapture(
            CaptureOp capture,
            long generation,
            AudioSourcePort source,
            AudioFrame frame,
            long samples,
            boolean recordInSegment,
            ReplayableAudioBuffer.Slot replaySlot) {
    }

    private record QueuedNativeFrame(
            CaptureOp capture,
            AudioFrame frame,
            boolean recordInSegment) {
    }
}
