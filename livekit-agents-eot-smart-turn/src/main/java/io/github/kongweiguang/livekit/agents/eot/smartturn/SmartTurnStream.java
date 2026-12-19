/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eot.smartturn;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.audio.AudioFormatNormalizer;
import io.github.kongweiguang.livekit.agents.internal.audio.AudioTimeline;
import io.github.kongweiguang.livekit.agents.internal.audio.PcmRingBuffer;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.OptionalDouble;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Isolated per-session streaming audio state for {@link SmartTurnDetector}.
 *
 * <p>Each stream owns its own {@link AudioFormatNormalizer} (16 kHz mono), bounded {@link
 * PcmRingBuffer} sized for the model window plus prefix-padding headroom, monotonic and
 * turn-scoped sample coordinates, and an {@code inFlightRequests} cancellation registry.
 */
public final class SmartTurnStream implements TurnDetector.Stream {
    static final Duration PREFIX_PADDING = Duration.ofMillis(500);

    private final SmartTurnDetector detector;
    private final SmartTurnOptions options;
    private final TurnDetector.StreamOptions streamOptions;
    private final CancellationToken streamCancellationToken;
    private final int sampleRate;
    private final int maxWindowSamples;
    private final int prefixPaddingSamples;
    private final AudioFormatNormalizer normalizer;
    private final PcmRingBuffer ringBuffer;
    private final ReentrantLock stateLock = new ReentrantLock();
    private final ConcurrentHashMap<Long, InFlightPrediction> inFlightRequests =
            new ConcurrentHashMap<>();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicReference<CancellationToken.Registration> streamRegistration =
            new AtomicReference<>();

    private long totalSamples;
    private long turnSamples;
    private long turnStartSample = -1L;
    private boolean inTurn;
    private long activeTurnId = -1L;
    private long currentSpeechRevision;
    private boolean speechActive;
    private TurnDetector.SpeechBoundary lastSpeechEndBoundary;

    SmartTurnStream(
            SmartTurnDetector detector,
            SmartTurnOptions options,
            TurnDetector.StreamOptions streamOptions,
            CancellationToken streamCancellationToken) {
        this.detector = Objects.requireNonNull(detector, "detector");
        this.options = Objects.requireNonNull(options, "options");
        this.streamOptions = Objects.requireNonNull(streamOptions, "streamOptions");
        this.streamCancellationToken =
                Objects.requireNonNull(streamCancellationToken, "streamCancellationToken");
        this.sampleRate = options.sampleRate();
        this.maxWindowSamples = Math.multiplyExact(options.maxWindowSeconds(), sampleRate);
        this.prefixPaddingSamples = (int) AudioTimeline.toSamples(PREFIX_PADDING, sampleRate);
        int extraCapacity = Math.max(prefixPaddingSamples * 2, sampleRate);
        int ringCapacity = Math.addExact(maxWindowSamples, extraCapacity);
        this.normalizer = new AudioFormatNormalizer(sampleRate);
        this.ringBuffer = new PcmRingBuffer(sampleRate, ringCapacity);
    }

    /**
     * Attaches the stream-level cancellation hook after registration in {@code activeStreams}.
     *
     * <p>Deferring this call out of the constructor closes the race where synchronous cancellation
     * could attempt to unregister the stream before the detector finished inserting it.
     */
    void attachCancellation() {
        CancellationToken.Registration registration =
                streamCancellationToken.onCancel(this::close);
        stateLock.lock();
        try {
            if (closed.get()) {
                registration.close();
                return;
            }
            CancellationToken.Registration previous = streamRegistration.getAndSet(registration);
            closeQuietly(previous);
        } finally {
            stateLock.unlock();
        }
    }

    /** Returns the stream options supplied when opening this stream. */
    public TurnDetector.StreamOptions streamOptions() {
        return streamOptions;
    }

    @Override
    public void pushAudio(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        stateLock.lock();
        try {
            ensureActive();
            if (frame.samplesPerChannel() == 0) {
                return;
            }
            AudioFrame normalized = normalizer.normalize(frame);
            int normalizedSamples = normalized.samplesPerChannel();
            if (normalizedSamples == 0) {
                return;
            }
            ringBuffer.append(normalized);
            totalSamples += normalizedSamples;
            if (inTurn) {
                turnSamples += normalizedSamples;
            }
        } finally {
            stateLock.unlock();
        }
    }

    /**
     * Marks user speech start and, when entering a new turn, trims redundant pre-turn audio while
     * retaining at most {@link #PREFIX_PADDING} before the canonical turn start sample.
     *
     * <p>Accepts both canonical absolute timestamps (as emitted by {@code PipelineEngine}) and
     * relative speech-duration offsets for {@code boundary.elapsed()}, preventing multi-second
     * session timestamps from retaining prior-turn history.
     */
    @Override
    public void onUserSpeechStart(TurnDetector.SpeechBoundary boundary) {
        Objects.requireNonNull(boundary, "boundary");
        stateLock.lock();
        try {
            if (closed.get() || detector.isClosed()) {
                return;
            }
            boolean isNewTurn = !inTurn || boundary.turnId() != activeTurnId;
            if (isNewTurn) {
                long nextSample = ringBuffer.nextSampleIndex();
                long elapsedSamples = AudioTimeline.toSamples(boundary.elapsed(), sampleRate);
                long boundarySample = boundary.sampleIndex();
                long rawStartSample;
                if (boundarySample > 0L) {
                    long anchorSample = Math.min(boundarySample, nextSample);
                    // Distinguish absolute session timestamps from relative speech durations so
                    // long conversations never pull prior turns back into the inference window.
                    boolean elapsedIsAbsoluteTimestamp =
                            Math.abs(elapsedSamples - boundarySample) <= 1L;
                    long relativeSpeechSamples = elapsedIsAbsoluteTimestamp
                            ? 0L
                            : Math.min(elapsedSamples, maxWindowSamples);
                    rawStartSample = anchorSample - relativeSpeechSamples - prefixPaddingSamples;
                } else {
                    long retainLimit = Math.min(
                            ringBuffer.size(),
                            Math.min(elapsedSamples, maxWindowSamples) + prefixPaddingSamples);
                    rawStartSample = nextSample - retainLimit;
                }
                long clampedStart = Math.max(
                        ringBuffer.oldestSampleIndex(),
                        Math.min(nextSample, rawStartSample));
                long retainTarget = Math.min(
                        ringBuffer.capacitySamples(),
                        Math.max(0L, nextSample - clampedStart));
                ringBuffer.retainTail((int) retainTarget);
                inTurn = true;
                activeTurnId = boundary.turnId();
                turnStartSample = clampedStart;
                turnSamples = ringBuffer.size();
            }
            speechActive = true;
            currentSpeechRevision = Math.max(currentSpeechRevision, boundary.speechRevision());
        } finally {
            stateLock.unlock();
        }
    }

    @Override
    public void onUserSpeechEnd(TurnDetector.SpeechBoundary boundary) {
        Objects.requireNonNull(boundary, "boundary");
        stateLock.lock();
        try {
            if (closed.get() || detector.isClosed()) {
                return;
            }
            speechActive = false;
            lastSpeechEndBoundary = boundary;
            currentSpeechRevision = Math.max(currentSpeechRevision, boundary.speechRevision());
            if (!inTurn) {
                activeTurnId = boundary.turnId();
            }
        } finally {
            stateLock.unlock();
        }
    }

    /**
     * Schedules an asynchronous Whisper Log-Mel + ONNX prediction constrained to the canonical turn
     * sample window.
     *
     * <p>The bounded PCM window (at most {@code maxWindowSamples}) is snapshotted synchronously
     * under {@code stateLock} at call time so admission wait delays cannot let later audio
     * overwrite the requested interval, while Whisper FFT and float feature allocation still happen
     * after acquiring the detector-wide inference permit. Requests whose explicit speech-end
     * boundary has already been evicted fail immediately instead of running on empty audio.
     */
    @Override
    public CompletableFuture<TurnDetector.Prediction> predict(
            TurnDetector.PredictionRequest request, CancellationToken cancellationToken) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(cancellationToken, "cancellationToken");

        CompletableFuture<TurnDetector.Prediction> future = new CompletableFuture<>();
        if (cancellationToken.isCancelled() || streamCancellationToken.isCancelled()) {
            future.cancel(false);
            return future;
        }

        CancellationToken.Source requestSource = CancellationToken.source();
        InFlightPrediction inFlight =
                new InFlightPrediction(request.requestId(), requestSource, future);
        short[] pcmSnapshot;
        List<InFlightPrediction> superseded;

        stateLock.lock();
        try {
            if (closed.get() || detector.isClosed()) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("SmartTurnStream is closed"));
            }
            if (cancellationToken.isCancelled() || streamCancellationToken.isCancelled()) {
                future.cancel(false);
                return future;
            }
            long oldestSample = ringBuffer.oldestSampleIndex();
            long nextSample = ringBuffer.nextSampleIndex();
            boolean hasExplicitEndBoundary = lastSpeechEndBoundary != null
                    && lastSpeechEndBoundary.sampleIndex() > 0L
                    && lastSpeechEndBoundary.turnId() == request.turnId()
                    && lastSpeechEndBoundary.speechRevision() == request.speechRevision();
            long snapshotEnd = hasExplicitEndBoundary
                    ? Math.min(nextSample, lastSpeechEndBoundary.sampleIndex())
                    : nextSample;
            if (hasExplicitEndBoundary && oldestSample > 0L && snapshotEnd <= oldestSample) {
                return CompletableFuture.failedFuture(new IllegalStateException(
                        "Requested Smart Turn audio ending at sample "
                                + lastSpeechEndBoundary.sampleIndex()
                                + " has been evicted from ring buffer ["
                                + oldestSample
                                + ", "
                                + nextSample
                                + ")"));
            }
            long snapshotStart = Math.max(oldestSample, snapshotEnd - maxWindowSamples);
            if (inTurn && activeTurnId == request.turnId() && turnStartSample >= 0L) {
                snapshotStart = Math.max(snapshotStart, turnStartSample);
            }
            if (request.turnSamples() > 0L) {
                snapshotStart = Math.max(snapshotStart, snapshotEnd - request.turnSamples());
            }
            if (snapshotStart > snapshotEnd) {
                snapshotStart = snapshotEnd;
            }
            // Snapshot bounded PCM synchronously before admission wait so subsequent pushAudio
            // calls cannot overwrite the requested interval while queued on the semaphore.
            pcmSnapshot = ringBuffer.extractFrame(snapshotStart, snapshotEnd).pcm16();

            // Cancel superseded predictions for this stream before admission so only the newest
            // request competes for shared inference permits.
            superseded = inFlightRequests.isEmpty()
                    ? List.of()
                    : List.copyOf(inFlightRequests.values());
            inFlightRequests.clear();
            inFlightRequests.put(request.requestId(), inFlight);
        } finally {
            stateLock.unlock();
        }
        cancelAll(superseded);

        CancellationToken.Registration futureCancelReg = null;
        CancellationToken.Registration streamCancelReg = null;
        CancellationToken.Registration callerCancelReg = null;
        try {
            futureCancelReg = requestSource.onCancel(() -> {
                inFlightRequests.remove(request.requestId(), inFlight);
                future.cancel(false);
            });
            streamCancelReg = streamCancellationToken.onCancel(requestSource::cancel);
            callerCancelReg = cancellationToken.onCancel(requestSource::cancel);
            future.whenComplete((ignored, error) -> {
                if (future.isCancelled()) {
                    requestSource.cancel();
                }
            });

            if (requestSource.isCancelled() || closed.get() || detector.isClosed()) {
                inFlightRequests.remove(request.requestId(), inFlight);
                closeQuietly(callerCancelReg);
                closeQuietly(streamCancelReg);
                closeQuietly(futureCancelReg);
                future.cancel(false);
                return future;
            }

            CancellationToken.Registration finalFutureReg = futureCancelReg;
            CancellationToken.Registration finalStreamReg = streamCancelReg;
            CancellationToken.Registration finalCallerReg = callerCancelReg;

            Thread.ofVirtual()
                    .name("smart-turn-predict-" + request.requestId())
                    .start(() -> runPrediction(
                            request,
                            pcmSnapshot,
                            requestSource,
                            inFlight,
                            future,
                            finalCallerReg,
                            finalStreamReg,
                            finalFutureReg));
            return future;
        } catch (Throwable launchFailure) {
            inFlightRequests.remove(request.requestId(), inFlight);
            closeQuietly(callerCancelReg);
            closeQuietly(streamCancelReg);
            closeQuietly(futureCancelReg);
            future.completeExceptionally(launchFailure);
            return future;
        }
    }

    @Override
    public void cancelPrediction(long requestId) {
        InFlightPrediction inFlight = inFlightRequests.remove(requestId);
        if (inFlight != null) {
            inFlight.cancel();
        }
    }

    /**
     * Cancels all in-flight predictions and clears this stream's audio buffer and turn counters for
     * {@code turnId}, while keeping the monotonic {@link #totalSamples()} timeline intact.
     */
    @Override
    public void reset(long turnId) {
        if (turnId < 0) {
            throw new IllegalArgumentException("turnId must not be negative: " + turnId);
        }
        List<InFlightPrediction> toCancel;
        stateLock.lock();
        try {
            ensureActive();
            toCancel = List.copyOf(inFlightRequests.values());
            inFlightRequests.clear();
            ringBuffer.clear();
            turnSamples = 0L;
            turnStartSample = -1L;
            inTurn = false;
            activeTurnId = turnId;
            currentSpeechRevision = 0L;
            speechActive = false;
            lastSpeechEndBoundary = null;
        } finally {
            stateLock.unlock();
        }
        cancelAll(toCancel);
    }

    /** Idempotently closes this stream, cancels all in-flight predictions, and unregisters it. */
    @Override
    public void close() {
        List<InFlightPrediction> toCancel;
        CancellationToken.Registration registration;
        stateLock.lock();
        try {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            toCancel = List.copyOf(inFlightRequests.values());
            inFlightRequests.clear();
            registration = streamRegistration.getAndSet(null);
        } finally {
            stateLock.unlock();
        }
        closeQuietly(registration);
        cancelAll(toCancel);
        detector.unregister(this);
    }

    long totalSamples() {
        stateLock.lock();
        try {
            return totalSamples;
        } finally {
            stateLock.unlock();
        }
    }

    long turnSamples() {
        stateLock.lock();
        try {
            return turnSamples;
        } finally {
            stateLock.unlock();
        }
    }

    int bufferedSamples() {
        stateLock.lock();
        try {
            return ringBuffer.size();
        } finally {
            stateLock.unlock();
        }
    }

    boolean isClosed() {
        return closed.get();
    }

    int inFlightCount() {
        return inFlightRequests.size();
    }

    boolean isSpeechActive() {
        stateLock.lock();
        try {
            return speechActive;
        } finally {
            stateLock.unlock();
        }
    }

    TurnDetector.SpeechBoundary lastSpeechEndBoundary() {
        stateLock.lock();
        try {
            return lastSpeechEndBoundary;
        } finally {
            stateLock.unlock();
        }
    }

    long turnStartSample() {
        stateLock.lock();
        try {
            return turnStartSample;
        } finally {
            stateLock.unlock();
        }
    }

    private void runPrediction(
            TurnDetector.PredictionRequest request,
            short[] pcmSnapshot,
            CancellationToken.Source requestSource,
            InFlightPrediction inFlight,
            CompletableFuture<TurnDetector.Prediction> future,
            CancellationToken.Registration callerReg,
            CancellationToken.Registration streamReg,
            CancellationToken.Registration futureReg) {
        TurnDetector.Prediction result = null;
        Throwable failure = null;
        boolean cancelled = false;
        boolean permitAcquired = false;
        try {
            if (isAborted(requestSource) || !detector.acquireInferencePermit(requestSource, closed)) {
                cancelled = true;
            } else {
                permitAcquired = true;
                if (isAborted(requestSource)) {
                    cancelled = true;
                } else {
                    // Allocate Whisper FFT and Mel feature buffers only after permit admission.
                    long startNanos = System.nanoTime();
                    float[] features = detector.extractFeatures(pcmSnapshot);
                    if (isAborted(requestSource)) {
                        cancelled = true;
                    } else {
                        double probability = detector.inferProbability(features);
                        Duration inferenceDuration =
                                Duration.ofNanos(Math.max(0L, System.nanoTime() - startNanos));
                        if (isAborted(requestSource)) {
                            cancelled = true;
                        } else {
                            result = new TurnDetector.Prediction(
                                    request.requestId(),
                                    request.turnId(),
                                    request.speechRevision(),
                                    probability,
                                    OptionalDouble.empty(),
                                    options.threshold(),
                                    inferenceDuration,
                                    SmartTurnDetector.MODEL_NAME);
                        }
                    }
                }
            }
        } catch (Throwable error) {
            if (isAborted(requestSource) || error instanceof CancellationException) {
                cancelled = true;
            } else {
                failure = error;
            }
        } finally {
            // Release permit, in-flight entry, and cancellation registrations BEFORE completing
            // the public future so synchronous CompletableFuture callbacks cannot deadlock
            // detector admission when issuing follow-up predictions.
            if (permitAcquired) {
                detector.releaseInferencePermit();
            }
            inFlightRequests.remove(request.requestId(), inFlight);
            closeQuietly(callerReg);
            closeQuietly(streamReg);
            closeQuietly(futureReg);
        }

        if (cancelled || isAborted(requestSource)) {
            future.cancel(false);
        } else if (failure != null) {
            future.completeExceptionally(failure);
        } else {
            future.complete(result);
        }
    }

    private boolean isAborted(CancellationToken.Source requestSource) {
        return requestSource.isCancelled() || closed.get() || detector.isClosed();
    }

    private void ensureActive() {
        streamCancellationToken.throwIfCancelled();
        if (closed.get() || detector.isClosed()) {
            throw new IllegalStateException("SmartTurnStream is closed");
        }
    }

    private static void cancelAll(List<InFlightPrediction> predictions) {
        for (InFlightPrediction prediction : predictions) {
            prediction.cancel();
        }
    }

    private static void closeQuietly(CancellationToken.Registration registration) {
        if (registration != null) {
            registration.close();
        }
    }

    private record InFlightPrediction(
            long requestId,
            CancellationToken.Source source,
            CompletableFuture<TurnDetector.Prediction> future) {
        void cancel() {
            source.cancel();
            future.cancel(false);
        }
    }
}
