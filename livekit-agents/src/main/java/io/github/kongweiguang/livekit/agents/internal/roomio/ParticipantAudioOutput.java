/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.roomio.PlayoutWaitTracker.PlayoutWait;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioSourcePort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.PublicationPort;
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
import java.util.concurrent.ExecutionException;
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
 * Single platform-thread FIFO owner for one published AudioSource and its sample/playout ledger.
 *
 * <p>Every mutable field below the owner-state divider belongs to the owner platform thread.
 * Public calls enqueue ordered commands; work arriving before subscription or during clear
 * reconciliation stays in an owner-local FIFO and drains strictly in arrival order. Native calls
 * stay on this platform thread so virtual-thread carriers are never pinned.
 */
public final class ParticipantAudioOutput implements AudioOutput {
    private static final Logger LOGGER = LoggerFactory.getLogger(ParticipantAudioOutput.class);
    private static final int QUEUE_SIZE_MS = 200;
    private static final int FRAME_SIZE_MS = 20;
    private static final long RECONCILE_TIMEOUT_MS = 250;
    private static final long CLOSE_TIMEOUT_MS = 2_000;
    private static final Cmd CLOSE = new Cmd(() -> { }, null, false);
    private final RoomTransport transport;
    private final int sampleRate;
    private final int numChannels;
    private final boolean syncTranscription;
    private final AudioOutputPipeline pipeline;
    private final AudioPlayheadReporter playhead = new AudioPlayheadReporter();
    private final PlayoutWaitTracker playoutWaitTracker = new PlayoutWaitTracker();
    private final LinkedBlockingQueue<Cmd> commands = new LinkedBlockingQueue<>();
    private final ReentrantLock stateLock = new ReentrantLock();
    private final AtomicBoolean playheadPollQueued = new AtomicBoolean();
    private final CompletableFuture<Void> subscribed = new CompletableFuture<>();
    private final CompletableFuture<String> trackId = new CompletableFuture<>();
    private final CompletableFuture<Void> closeDone = new CompletableFuture<>();
    private boolean accepting = true;
    private boolean started;
    private volatile ExecutorService owner;
    private volatile ScheduledExecutorService timer;
    private volatile Thread ownerThread;
    private volatile CompletableFuture<Void> unpublishFuture;
    private volatile long submittedSamples;
    private volatile double queuedDurationSeconds;
    // Owner-confined state below this line.
    private boolean closing;
    private boolean closedHandled;
    private boolean subscribedFlag;
    private AudioSourcePort source;
    private PublicationPort publication;
    private long generation;
    private final ArrayDeque<Cmd> pending = new ArrayDeque<>();
    private final Set<CaptureOp> activeCaptures = new HashSet<>();
    private final List<NativeCapture> inFlight = new ArrayList<>();
    private long generationSubmittedSamples;
    private long generationCapturedSamples;
    private boolean reconciling;
    private boolean reconciliationTimedOut;
    private ScheduledFuture<?> reconcileTimer;
    private CompletableFuture<PlaybackFinishedEvent> pendingStrongClear;
    private long pendingStrongClearPlayedSamples;
    /** Creates an unstarted output; owner/timer threads and timer task start lazily in start(). */
    public ParticipantAudioOutput(RoomTransport transport, RoomOptions options) {
        this.transport = Objects.requireNonNull(transport, "transport");
        Objects.requireNonNull(options, "options");
        sampleRate = options.outputSampleRate(); numChannels = options.outputChannels();
        syncTranscription = options.syncTranscription();
        pipeline = new AudioOutputPipeline(transport, sampleRate, numChannels);
    }
    @Override public int sampleRate() { return sampleRate; }
    @Override public int numChannels() { return numChannels; }
    /** Completes after publication (before subscription), or fails when closed. */
    public CompletableFuture<String> trackId() { return trackId; }
    /** Completes after the first remote subscriber, or fails when closed. */
    public CompletableFuture<Void> subscribed() { return subscribed; }
    /** Monotonic count of successfully submitted samples over this output's lifetime. */
    public long submittedSamples() { return submittedSamples; }
    /** Last owner-side native queue estimate; use waitForPlayout for a barrier. */
    public double queuedDurationSeconds() { return queuedDurationSeconds; }
    @Override public boolean supportsPlayheadReporting() { return syncTranscription; }
    @Override public Duration playedDuration() { return playhead.playedDuration(); }
    @Override public CompletableFuture<Void> clearQueue() { return clearBuffer(); }
    /** Starts owner threads lazily and resolves after the first remote subscription. */
    public CompletableFuture<Void> start() {
        stateLock.lock();
        try {
            if (!accepting) return failedClosed();
            if (!started) {
                started = true;
                owner = Executors.newSingleThreadExecutor(r -> daemon(r, "roomio-audio-output-owner"));
                timer = Executors.newSingleThreadScheduledExecutor(r -> daemon(r, "roomio-audio-output-timer"));
                commands.offer(Cmd.control(this::handleStart));
                timer.scheduleAtFixedRate(this::schedulePlayheadPoll, FRAME_SIZE_MS, FRAME_SIZE_MS, TimeUnit.MILLISECONDS);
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
    public CompletableFuture<Void> captureFrame(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        return enqueueCapture(new CaptureOp(frame, false));
    }
    /** Flushes resampler state and the final partial frame without waiting for playout. */
    @Override public CompletableFuture<Void> flush() { return enqueueCapture(new CaptureOp(null, true)); }
    private CompletableFuture<Void> enqueueCapture(CaptureOp capture) {
        Cmd cmd = new Cmd(() -> handleCapture(capture),
                cause -> completeCapture(capture, cause), true);
        return enqueue(cmd) ? capture.future : failedClosed();
    }
    /** Clears native audio and resolves after the first queue clear, not reconciliation. */
    public CompletableFuture<Void> clearBuffer() {
        ClearOp clear = new ClearOp(false);
        return enqueue(new Cmd(() -> handleClear(clear), clear::fail, true))
                ? clear.clearFuture : failedClosed();
    }
    /** Fences replacement until stale captures settle and the trailing native clear runs. */
    @Override
    public CompletableFuture<PlaybackFinishedEvent> clearBufferAndWait() {
        ClearOp clear = new ClearOp(true);
        return enqueue(new Cmd(() -> handleClear(clear), clear::fail, true))
                ? clear.strongFuture : failedClosed();
    }
    @Override
    public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
        CompletableFuture<PlaybackFinishedEvent> future = new CompletableFuture<>();
        Cmd cmd = new Cmd(() -> handlePlayoutWait(future), future::completeExceptionally, true);
        return enqueue(cmd) ? future : failedClosed();
    }
    /** Registers a non-blocking playhead listener and replays the latest snapshot on the owner. */
    @Override
    public AutoCloseable onPlayhead(Consumer<Duration> listener) {
        Objects.requireNonNull(listener, "listener");
        AutoCloseable registration = playhead.onPlayhead(listener);
        if (!enqueue(Cmd.control(() -> { if (!closing) playhead.publish(listener); }))) {
            try { registration.close(); } catch (Exception ignored) { }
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
            if (initiate) { accepting = false; if (started && owner != null) commands.offer(CLOSE); }
        } finally { stateLock.unlock(); }
        playhead.close();
        if (initiate && !(started && owner != null)) { closeUnstarted(); return; }
        if (Thread.currentThread() == ownerThread) { if (initiate) handleCloseOnOwner(); return; }
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(CLOSE_TIMEOUT_MS);
        try {
            closeDone.get(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            CompletableFuture<Void> pending = unpublishFuture;
            if (pending != null) pending.get(Math.max(0L, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
        } catch (TimeoutException timeout) { LOGGER.warn("Timed out waiting for RoomIO audio output teardown"); }
        catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
        catch (ExecutionException | CancellationException ignored) { }
    }
    private void closeUnstarted() {
        CancellationException cancellation = closedCancellation();
        drainQueuedCommands(cancellation);
        subscribed.completeExceptionally(cancellation); trackId.completeExceptionally(cancellation);
        pipeline.clear(); closeDone.complete(null);
    }
    /** Serialized admission gate for public and callback-submitted commands. */
    private boolean enqueue(Cmd command) {
        stateLock.lock();
        try {
            if (!accepting) return false;
            commands.offer(command);
            return true;
        } finally { stateLock.unlock(); }
    }
    private void schedulePlayheadPoll() {
        if (playheadPollQueued.compareAndSet(false, true)
                && !enqueue(new Cmd(() -> { playheadPollQueued.set(false); if (!closing) releasePlayhead(); },
                        cause -> playheadPollQueued.set(false), false))) {
            playheadPollQueued.set(false);
        }
    }
    /** Drains commands in FIFO order; all owner state transitions happen on this thread. */
    private void runOwner() {
        ownerThread = Thread.currentThread();
        try {
            while (true) {
                Cmd command = commands.take();
                if (command == CLOSE) { handleCloseOnOwner(); break; }
                if (closing) { command.fail(closedCancellation()); continue; }
                try { if (command.audio) submitOnOwner(command); else command.run.run(); }
                catch (Throwable failure) {
                    LOGGER.warn("Audio output owner command failed", failure);
                    command.fail(Exceptions.unwrap(failure));
                    failOwner(failure);
                }
                if (closing) { drainQueuedCommands(closedCancellation()); break; }
            }
        } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); handleCloseOnOwner(); }
        finally {
            drainQueuedCommands(closedCancellation());
            if (timer != null) timer.shutdownNow();
            if (owner != null) owner.shutdown();
        }
    }
    /** Marks the owner failed and tears down every waiter exactly once. */
    private void failOwner(Throwable failure) {
        Throwable cause = Exceptions.unwrap(failure);
        subscribed.completeExceptionally(cause); trackId.completeExceptionally(cause);
        stateLock.lock(); try { accepting = false; } finally { stateLock.unlock(); }
        handleCloseOnOwner();
    }
    private void handleCloseOnOwner() {
        if (closedHandled) return;
        closedHandled = true; closing = true; cancelReconcileTimer(); reconciling = false;
        CancellationException cancellation = closedCancellation();
        drainQueuedCommands(cancellation);
        while (!pending.isEmpty()) pending.pollFirst().fail(cancellation);
        for (CaptureOp capture : List.copyOf(activeCaptures)) completeCapture(capture, cancellation);
        activeCaptures.clear(); inFlight.clear(); playoutWaitTracker.failAll(cancellation);
        if (pendingStrongClear != null) { pendingStrongClear.completeExceptionally(cancellation); pendingStrongClear = null; }
        subscribed.completeExceptionally(cancellation); trackId.completeExceptionally(cancellation);
        pipeline.close();
        PublicationPort oldPublication = publication; publication = null;
        if (oldPublication != null) { try { unpublishFuture = oldPublication.unpublish(); } catch (Throwable failure) { LOGGER.debug("Failed to unpublish RoomIO audio", failure); } }
        if (source != null) { try { source.close(); } catch (Throwable failure) { LOGGER.debug("Failed to close RoomIO audio source", failure); } source = null; }
        queuedDurationSeconds = 0.0; playhead.close(); closeDone.complete(null);
    }
    private void drainQueuedCommands(CancellationException cancellation) {
        for (Cmd queued; (queued = commands.poll()) != null; ) {
            if (queued != CLOSE) queued.fail(cancellation);
        }
    }
    /** Routes an audio operation through the owner FIFO or executes it immediately. */
    private void submitOnOwner(Cmd op) {
        if (!subscribedFlag || reconciling) pending.addLast(op); else executeAudioOp(op);
    }
    private void executeAudioOp(Cmd op) {
        if (closing) op.fail(closedCancellation()); else op.run.run();
    }
    private void drainPending() {
        while (!closing && subscribedFlag && !reconciling && !pending.isEmpty()) {
            executeAudioOp(pending.pollFirst());
        }
    }
    private void handleStart() {
        if (closing) return;
        try {
            source = transport.createAudioSource(sampleRate, numChannels, QUEUE_SIZE_MS);
            CompletableFuture<PublicationPort> published = transport.publishAudioTrack(source, LiveKitWire.AUDIO_TRACK_NAME);
            Objects.requireNonNull(published, "publishAudioTrack future");
            published.whenComplete((result, failure) -> {
                Cmd cmd = new Cmd(() -> handlePublished(result, failure), cause -> unpublishQuietly(result), false);
                if (!enqueue(cmd)) unpublishQuietly(result);
            });
        } catch (Throwable failure) { failOwner(failure); }
    }
    private void handlePublished(PublicationPort result, Throwable failure) {
        if (closing) { unpublishQuietly(result); return; }
        if (failure != null) { failOwner(failure); return; }
        if (result == null) { failOwner(new IllegalStateException("Missing audio publication")); return; }
        try {
            publication = result;
            trackId.complete(result.trackId());
            CompletableFuture<Void> subscription = Objects.requireNonNull(result.waitForSubscription(), "waitForSubscription future");
            subscription.whenComplete((ignored, subscriptionFailure) -> enqueue(Cmd.control(() -> {
                if (closing) return;
                if (subscriptionFailure != null) { failOwner(subscriptionFailure); return; }
                if (!subscribedFlag) { subscribedFlag = true; subscribed.complete(null); drainPending(); }
            })));
        } catch (Throwable startFailure) { failOwner(startFailure); }
    }
    private void unpublishQuietly(PublicationPort result) {
        if (result == null) return;
        try {
            CompletableFuture<Void> future = result.unpublish();
            if (future != null) future.whenComplete((ignored, failure) -> {
                if (failure != null) LOGGER.debug("Failed to unpublish late RoomIO audio", failure);
            });
        } catch (Throwable failure) { LOGGER.debug("Failed to unpublish late RoomIO audio", failure); }
    }
    private void handleCapture(CaptureOp capture) {
        if (closing) { completeCapture(capture, closedCancellation()); return; }
        if (capture.done) return;
        activeCaptures.add(capture);
        try {
            List<AudioFrame> frames = capture.flush ? pipeline.flush() : pipeline.push(capture.frame);
            for (AudioFrame frame : frames) {
                if (closing) { completeCapture(capture, closedCancellation()); return; }
                submit(capture, frame);
            }
            if (capture.remaining == 0) completeCapture(capture, capture.failure);
        } catch (Throwable failure) { completeCapture(capture, Exceptions.unwrap(failure)); }
    }
    /** Counts success only on native completion so failed captures never advance the playhead. */
    private void submit(CaptureOp capture, AudioFrame frame) {
        if (frame.samplesPerChannel() == 0) return;
        if (source == null) throw new IllegalStateException("Audio source is not published");
        capture.remaining++;
        long samples = frame.samplesPerChannel();
        generationCapturedSamples += samples;
        NativeCapture nativeCapture = new NativeCapture(capture, generation, samples);
        inFlight.add(nativeCapture);
        CompletableFuture<Void> future;
        try { future = Objects.requireNonNull(source.captureFrame(frame), "captureFrame future"); }
        catch (Throwable failure) { future = CompletableFuture.failedFuture(failure); }
        queuedDurationSeconds = source.queuedDurationSeconds();
        if (future.isDone()) {
            Throwable immediateFailure = null;
            try { future.join(); } catch (Throwable failure) { immediateFailure = Exceptions.unwrap(failure); }
            settleNative(nativeCapture, immediateFailure);
        } else future.whenComplete((ignored, failure) -> enqueue(Cmd.control(() -> handleNativeCompleted(nativeCapture, failure))));
    }
    private void settleNative(NativeCapture nativeCapture, Throwable failure) {
        inFlight.remove(nativeCapture);
        CaptureOp capture = nativeCapture.capture;
        if (failure == null) {
            submittedSamples += nativeCapture.samples;
            if (nativeCapture.generation == generation && !capture.done) generationSubmittedSamples += nativeCapture.samples;
        } else {
            if (nativeCapture.generation == generation) generationCapturedSamples = Math.max(0, generationCapturedSamples - nativeCapture.samples);
            if (!capture.done && capture.failure == null) capture.failure = Exceptions.unwrap(failure);
        }
        releasePlayhead();
        if (!capture.done) capture.remaining--;
    }
    private void handleNativeCompleted(NativeCapture nativeCapture, Throwable failure) {
        settleNative(nativeCapture, failure);
        CaptureOp capture = nativeCapture.capture;
        if (!capture.done && capture.remaining == 0) completeCapture(capture, capture.failure);
        if (reconciling && inFlight.isEmpty()) finishReconciliation();
    }
    private void handleClear(ClearOp op) {
        if (closing) { op.fail(closedCancellation()); return; }
        if (pendingStrongClear != null) {
            pendingStrongClear.completeExceptionally(new CancellationException("Audio clear was superseded"));
            pendingStrongClear = null;
        }
        completeClearedPlayouts(new CancellationException("Audio clear was superseded"));
        double queued = source == null ? queuedDurationSeconds : source.queuedDurationSeconds();
        long queuedSamples = Math.max(0, Math.round(queued * sampleRate));
        long played = playhead.snapshot(Math.max(0, generationSubmittedSamples - queuedSamples), sampleRate);
        playhead.publish();
        long oldGeneration = generation; generation++; cancelReconcileTimer();
        reconciling = !inFlight.isEmpty() && !closing; reconciliationTimedOut = false;
        for (CaptureOp capture : List.copyOf(activeCaptures)) completeCapture(capture, new CancellationException("Audio buffer cleared"));
        playoutWaitTracker.deferCleared(oldGeneration, generationSubmittedSamples, played);
        pipeline.clear();
        generationSubmittedSamples = 0; generationCapturedSamples = 0;
        if (source != null) source.clearQueue();
        queuedDurationSeconds = 0.0; playhead.reset();
        if (reconciling) {
            if (op.strong) { pendingStrongClear = op.strongFuture; pendingStrongClearPlayedSamples = played; }
            long barrierGeneration = generation;
            if (timer != null) reconcileTimer = timer.schedule(() -> enqueue(Cmd.control(() -> handleReconcileTimeout(barrierGeneration))), RECONCILE_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        } else {
            completeClearedPlayouts(null);
            if (op.strong) op.strongFuture.complete(new PlaybackFinishedEvent(played, durationOfSamples(played), true));
        }
        op.clearFuture.complete(null);
    }
    /** Fails only this clear waiter on timeout; replacements stay fenced until recovery finishes. */
    private void handleReconcileTimeout(long barrierGeneration) {
        if (!reconciling || barrierGeneration != generation || closing) return;
        reconciliationTimedOut = true;
        reconcileTimer = null;
        TimeoutException timeout = new TimeoutException("Previous native audio capture did not settle before the clear barrier timeout");
        CompletableFuture<PlaybackFinishedEvent> strong = pendingStrongClear;
        pendingStrongClear = null;
        if (strong != null) strong.completeExceptionally(timeout);
        completeClearedPlayouts(timeout);
    }
    /** Runs the trailing native clear and resumes deferred FIFO operations after late settlement. */
    private void finishReconciliation() {
        reconciling = false; cancelReconcileTimer();
        CompletableFuture<PlaybackFinishedEvent> strong = pendingStrongClear;
        long strongPlayed = pendingStrongClearPlayedSamples;
        pendingStrongClear = null;
        Throwable clearFailure = reconciliationTimedOut ? new TimeoutException("Previous native audio capture clear timed out") : null;
        try {
            if (source != null) source.clearQueue();
            queuedDurationSeconds = 0.0; completeClearedPlayouts(clearFailure);
            if (strong != null) {
                if (closing) strong.completeExceptionally(closedCancellation());
                else if (clearFailure != null) strong.completeExceptionally(clearFailure);
                else strong.complete(new PlaybackFinishedEvent(strongPlayed, durationOfSamples(strongPlayed), true));
            }
        } catch (Throwable failure) {
            LOGGER.warn("Audio output reconciliation failed", failure);
            if (strong != null) strong.completeExceptionally(Exceptions.unwrap(failure));
            failOwner(failure); return;
        }
        if (!closing) drainPending();
    }
    private void handlePlayoutWait(CompletableFuture<PlaybackFinishedEvent> future) {
        if (closing) { future.completeExceptionally(closedCancellation()); return; }
        PlayoutWait waiter = playoutWaitTracker.create(generation, future);
        waiter.targetSamples = generationCapturedSamples;
        if (waiter.targetSamples == 0) {
            playoutWaitTracker.complete(waiter, new PlaybackFinishedEvent(0, Duration.ZERO, false));
            return;
        }
        if (source == null) {
            playoutWaitTracker.completeExceptionally(waiter, new IllegalStateException("Audio source is not published"));
            return;
        }
        try {
            CompletableFuture<Void> nativeWait = Objects.requireNonNull(source.waitForPlayout(), "waitForPlayout future");
            nativeWait.whenComplete((ignored, failure) -> enqueue(Cmd.control(() -> handlePlayoutCompleted(waiter, failure))));
        } catch (Throwable failure) { playoutWaitTracker.completeExceptionally(waiter, Exceptions.unwrap(failure)); }
    }
    private void handlePlayoutCompleted(PlayoutWait waiter, Throwable failure) {
        if (waiter.done || waiter.clearPending) return;
        if (failure != null) { playoutWaitTracker.completeExceptionally(waiter, Exceptions.unwrap(failure)); return; }
        if (waiter.requestedGeneration != generation) {
            playoutWaitTracker.complete(waiter, new PlaybackFinishedEvent(0, Duration.ZERO, true));
            return;
        }
        long played = Math.min(waiter.targetSamples, Math.max(0, generationSubmittedSamples));
        playoutWaitTracker.complete(waiter, new PlaybackFinishedEvent(played, durationOfSamples(played), false));
    }
    private void cancelReconcileTimer() {
        if (reconcileTimer != null) { reconcileTimer.cancel(false); reconcileTimer = null; }
    }
    private void releasePlayhead() {
        queuedDurationSeconds = source == null ? 0.0 : source.queuedDurationSeconds();
        playhead.update(generationSubmittedSamples, queuedDurationSeconds, sampleRate); playhead.publish();
    }
    private void completeClearedPlayouts(Throwable failure) { playoutWaitTracker.completeCleared(failure, this::durationOfSamples); }
    private Duration durationOfSamples(long samples) { return Duration.ofNanos(Math.round(samples * 1_000_000_000.0 / sampleRate)); }
    private void completeCapture(CaptureOp capture, Throwable failure) {
        if (capture.done) return;
        capture.done = true; activeCaptures.remove(capture);
        if (failure == null) capture.future.complete(null); else capture.future.completeExceptionally(failure);
    }
    private static CancellationException closedCancellation() { return new CancellationException("Audio output is closed"); }
    private static <T> CompletableFuture<T> failedClosed() { return CompletableFuture.failedFuture(closedCancellation()); }
    /** One owner command; audio commands participate in the pre-subscription/reconcile FIFO. */
    private record Cmd(Runnable run, Consumer<Throwable> onFail, boolean audio) {
        static Cmd control(Runnable run) { return new Cmd(run, null, false); }
        void fail(Throwable failure) { if (onFail != null) onFail.accept(failure); }
    }
    private static final class CaptureOp {
        private final AudioFrame frame;
        private final boolean flush;
        private final CompletableFuture<Void> future = new CompletableFuture<>();
        private boolean done;
        private int remaining;
        private Throwable failure;
        private CaptureOp(AudioFrame frame, boolean flush) { this.frame = frame; this.flush = flush; }
    }
    private static final class ClearOp {
        private final boolean strong;
        private final CompletableFuture<Void> clearFuture = new CompletableFuture<>();
        private final CompletableFuture<PlaybackFinishedEvent> strongFuture;
        private ClearOp(boolean strong) { this.strong = strong; strongFuture = strong ? new CompletableFuture<>() : null; }
        private void fail(Throwable failure) {
            clearFuture.completeExceptionally(failure);
            if (strongFuture != null) strongFuture.completeExceptionally(failure);
        }
    }
    private record NativeCapture(CaptureOp capture, long generation, long samples) { }
}
