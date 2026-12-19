/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.model;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.audio.AudioFormatNormalizer;
import io.github.kongweiguang.livekit.agents.internal.audio.AudioSegment;
import io.github.kongweiguang.livekit.agents.internal.audio.AudioTimeline;
import io.github.kongweiguang.livekit.agents.internal.audio.PcmRingBuffer;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadStream;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Adapts {@link BatchStt} and VAD boundaries into a streaming {@link Stt} implementation.
 *
 * <p>Audio is normalized to 16 kHz mono PCM16 and stored in a bounded {@link PcmRingBuffer}
 * indexed by a monotonic {@link AudioTimeline}. Idle silence retains only a bounded pre-roll tail
 * (2 s), utterances are capped at 60 s and sliced by exact {@code [startSample, endSample)}
 * coordinates to prevent cross-turn swallowing, and {@code audioLock} never wraps blocking VAD,
 * channel, or batch-STT calls.
 */
public final class SttStreamAdapter implements Stt {
    static final int CANONICAL_SAMPLE_RATE = AudioTimeline.DEFAULT_SAMPLE_RATE;
    static final Duration DEFAULT_PRE_ROLL = Duration.ofSeconds(2);
    static final Duration DEFAULT_MAX_UTTERANCE = Duration.ofSeconds(60);

    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(1);

    private final BatchStt batchStt;
    private final Vad vad;

    /** Creates an adapter without opening a stream or starting any threads. */
    public SttStreamAdapter(BatchStt batchStt, Vad vad) {
        this.batchStt = Objects.requireNonNull(batchStt, "batchStt");
        this.vad = Objects.requireNonNull(vad, "vad");
    }

    public BatchStt batchStt() {
        return batchStt;
    }

    public Vad vad() {
        return vad;
    }

    @Override
    public SttStream openStream(SttOptions options, CancellationToken cancellationToken) {
        return new AdapterStream(
                batchStt,
                vad,
                Objects.requireNonNull(options, "options"),
                Objects.requireNonNull(cancellationToken, "cancellationToken"),
                DEFAULT_PRE_ROLL,
                DEFAULT_MAX_UTTERANCE);
    }

    /**
     * Opens a stream driven by externally supplied shared {@link VadEvent}s so callers such as
     * {@code InputPump} can reuse one VAD pass across turn control and batch STT.
     */
    public SharedVadStream openSharedStream(
            SttOptions options, CancellationToken cancellationToken) {
        return adaptWithSharedVad(batchStt, options, cancellationToken);
    }

    /**
     * Creates a batch-STT stream fed by external {@link VadEvent}s without opening a private VAD
     * stream.
     */
    public static SharedVadStream adaptWithSharedVad(
            BatchStt batchStt, SttOptions options, CancellationToken cancellationToken) {
        return new SharedVadStream(
                Objects.requireNonNull(batchStt, "batchStt"),
                Objects.requireNonNull(options, "options"),
                Objects.requireNonNull(cancellationToken, "cancellationToken"),
                DEFAULT_PRE_ROLL,
                DEFAULT_MAX_UTTERANCE);
    }

    /** Test seam allowing deterministic verification of bounded pre-roll and utterance limits. */
    static SttStream openBoundedStreamForTest(
            BatchStt batchStt,
            Vad vad,
            SttOptions options,
            CancellationToken cancellationToken,
            Duration preRoll,
            Duration maxUtterance) {
        return new AdapterStream(batchStt, vad, options, cancellationToken, preRoll, maxUtterance);
    }

    @Override
    public Capabilities capabilities() {
        return new Capabilities(true, false, true);
    }

    private enum PendingKind {
        START,
        END_SEGMENT,
        FORCED_SLICE
    }

    private record PendingSegment(PendingKind kind, AudioSegment segment) {
        private static PendingSegment start() {
            return new PendingSegment(PendingKind.START, null);
        }

        private static PendingSegment endSegment(AudioSegment segment) {
            return new PendingSegment(PendingKind.END_SEGMENT, Objects.requireNonNull(segment, "segment"));
        }

        private static PendingSegment forcedSlice(AudioSegment segment) {
            return new PendingSegment(PendingKind.FORCED_SLICE, Objects.requireNonNull(segment, "segment"));
        }
    }

    private enum InputType {
        FRAME,
        FLUSH,
        END
    }

    private record Input(InputType type, AudioFrame frame) {
        private static Input frame(AudioFrame frame) {
            return new Input(InputType.FRAME, Objects.requireNonNull(frame, "frame"));
        }

        private static Input flush() {
            return new Input(InputType.FLUSH, null);
        }

        private static Input end() {
            return new Input(InputType.END, null);
        }
    }

    /**
     * Streaming batch-STT session fed by shared {@link VadEvent}s from an upstream VAD pipeline.
     */
    public static final class SharedVadStream implements SttStream {
        private final RecognitionCore core;
        private final AsyncChannel<VadEvent> vadEvents = new AsyncChannel<>(256);
        private final ReentrantLock producerLock = new ReentrantLock();
        private final AtomicBoolean closed = new AtomicBoolean();
        private final AtomicBoolean inputEnded = new AtomicBoolean();
        private final AtomicBoolean vadCompleted = new AtomicBoolean();

        private SharedVadStream(
                BatchStt batchStt,
                SttOptions options,
                CancellationToken parent,
                Duration preRoll,
                Duration maxUtterance) {
            this.core = new RecognitionCore(
                    batchStt,
                    options,
                    parent,
                    preRoll,
                    maxUtterance,
                    vadEvents::abort,
                    closed);
            this.core.startRecognize(() -> consumeVadEvents(vadEvents, () -> {}));
        }

        @Override
        public void pushFrame(AudioFrame frame) {
            Objects.requireNonNull(frame, "frame");
            producerLock.lock();
            try {
                ensureActive();
                core.appendFrame(frame);
            } finally {
                producerLock.unlock();
            }
        }

        /** Feeds a shared {@link VadEvent} produced by the caller's single VAD stream. */
        public void onVadEvent(VadEvent event) {
            Objects.requireNonNull(event, "event");
            if (closed.get() || vadCompleted.get()) {
                return;
            }
            vadEvents.send(event, core.cancellation);
        }

        /** Marks the shared VAD event stream complete once upstream VAD has drained EOF. */
        public void completeVadEvents() {
            if (vadCompleted.compareAndSet(false, true)) {
                vadEvents.complete();
            }
        }

        @Override
        public void flush() {
            producerLock.lock();
            try {
                ensureActive();
            } finally {
                producerLock.unlock();
            }
        }

        @Override
        public void endInput() {
            producerLock.lock();
            try {
                core.cancellation.throwIfCancelled();
                if (closed.get()) {
                    throw new IllegalStateException("STT stream is closed");
                }
                inputEnded.set(true);
            } finally {
                producerLock.unlock();
            }
        }

        @Override
        public AsyncStream<SpeechEvent> events() {
            return core.view;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                core.beginClose();
            }
            vadEvents.abort();
            core.finishClose();
        }

        private void ensureActive() {
            core.cancellation.throwIfCancelled();
            if (closed.get()) {
                throw new IllegalStateException("STT stream is closed");
            }
            if (inputEnded.get()) {
                throw new IllegalStateException("STT input has ended");
            }
        }

        private void consumeVadEvents(AsyncStream<VadEvent> events, Runnable beforeComplete) {
            core.recognizeLoop(events, beforeComplete);
        }
    }

    /** Owns one private VAD stream, forward/recognize virtual threads, and bounded audio ring. */
    private static final class AdapterStream implements SttStream {
        private final VadStream vadStream;
        private final AsyncChannel<Input> input = new AsyncChannel<>(64);
        private final ReentrantLock producerLock = new ReentrantLock();
        private final AtomicBoolean closed = new AtomicBoolean();
        private final RecognitionCore core;
        private final TaskGroup.Task forwardTask;
        private boolean inputEnded;

        private AdapterStream(
                BatchStt batchStt,
                Vad vad,
                SttOptions options,
                CancellationToken parent,
                Duration preRoll,
                Duration maxUtterance) {
            parent.throwIfCancelled();
            CancellationToken.Source ownedCancellation = CancellationToken.source();
            this.vadStream = Objects.requireNonNull(
                    vad.openStream(ownedCancellation), "vad.openStream() returned null");
            final RecognitionCore createdCore;
            try {
                createdCore = new RecognitionCore(
                        batchStt,
                        options,
                        parent,
                        ownedCancellation,
                        preRoll,
                        maxUtterance,
                        () -> {
                            input.abort();
                            vadStream.close();
                        },
                        closed);
            } catch (RuntimeException | Error constructionFailure) {
                input.abort();
                vadStream.close();
                ownedCancellation.cancel();
                throw constructionFailure;
            }
            this.core = createdCore;
            try {
                this.forwardTask = createdCore.tasks.spawn(
                        "forward", token -> createdCore.runGuarded(this::forwardInput));
                createdCore.startRecognize(() -> createdCore.recognizeLoop(vadStream.events(), () -> {
                    createdCore.await(forwardTask.completion(), createdCore.cancellation);
                    vadStream.close();
                }));
            } catch (RuntimeException | Error constructionFailure) {
                close();
                throw constructionFailure;
            }
        }

        @Override
        public void pushFrame(AudioFrame frame) {
            Objects.requireNonNull(frame, "frame");
            produce(Input.frame(frame));
        }

        @Override
        public void flush() {
            produce(Input.flush());
        }

        @Override
        public void endInput() {
            producerLock.lock();
            try {
                ensureActive();
                if (inputEnded) {
                    return;
                }
                inputEnded = true;
                input.send(Input.end(), core.cancellation);
                input.complete();
            } finally {
                producerLock.unlock();
            }
        }

        @Override
        public AsyncStream<SpeechEvent> events() {
            return core.view;
        }

        /** Cancellation is non-blocking; only an explicit close waits for owned threads. */
        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                core.beginClose();
            }
            input.abort();
            vadStream.close();
            core.finishClose();
        }

        private void produce(Input value) {
            producerLock.lock();
            try {
                ensureActive();
                input.send(value, core.cancellation);
            } finally {
                producerLock.unlock();
            }
        }

        private void ensureActive() {
            core.cancellation.throwIfCancelled();
            if (closed.get()) {
                throw new IllegalStateException("STT stream is closed");
            }
            if (inputEnded) {
                throw new IllegalStateException("STT input has ended");
            }
        }

        /** Serializes input with VAD calls while leaving cancellation and output consumption free. */
        private void forwardInput() {
            while (true) {
                Optional<Input> next = input.next();
                if (next.isEmpty()) {
                    vadStream.endInput();
                    return;
                }
                Input value = next.get();
                switch (value.type()) {
                    case FRAME -> forwardFrame(value.frame());
                    case FLUSH -> vadStream.flush();
                    case END -> {
                        vadStream.endInput();
                        return;
                    }
                }
            }
        }

        /**
         * Appends normalized audio to the ring buffer under {@code audioLock} before invoking
         * {@code vadStream.pushFrame} outside the lock so synchronous VAD events never overtake
         * their samples and slow batch calls cannot deadlock producers.
         */
        private void forwardFrame(AudioFrame frame) {
            core.cancellation.throwIfCancelled();
            AudioFrame normalized = core.appendFrame(frame);
            if (normalized.samplesPerChannel() > 0) {
                vadStream.pushFrame(normalized);
            }
        }
    }

    /**
     * Shared bounded ring buffer, sample timeline, and recognition loop used by both private-VAD
     * and shared-VAD stream modes.
     */
    private static final class RecognitionCore {
        private final BatchStt batchStt;
        private final SttOptions options;
        private final CancellationToken.Source cancellation;
        private final TaskGroup tasks = new TaskGroup("stt-stream-adapter");
        private final AsyncChannel<SpeechEvent> output = new AsyncChannel<>(64);
        private final AsyncChannel<PendingSegment> pendingSegments = new AsyncChannel<>(64);
        private final ReentrantLock audioLock = new ReentrantLock(true);
        private final AudioFormatNormalizer normalizer =
                new AudioFormatNormalizer(CANONICAL_SAMPLE_RATE);
        private final AudioTimeline timeline = new AudioTimeline(CANONICAL_SAMPLE_RATE);
        private final PcmRingBuffer ringBuffer;
        private final int preRollSamples;
        private final int maxUtteranceSamples;
        private final AtomicBoolean closed;
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final Runnable extraAbort;
        private final CancellationToken.Registration cancellationRegistration;
        private final CancellationToken.Registration parentRegistration;
        private final AsyncStream<SpeechEvent> view;
        private volatile TaskGroup.Task transcribeTask;

        private boolean inSpeech;
        private int activeSegmentCount;
        private long utteranceStartSample;
        private long consumedUpToSample;

        private RecognitionCore(
                BatchStt batchStt,
                SttOptions options,
                CancellationToken parent,
                Duration preRoll,
                Duration maxUtterance,
                Runnable extraAbort,
                AtomicBoolean closed) {
            this(
                    batchStt,
                    options,
                    parent,
                    CancellationToken.source(),
                    preRoll,
                    maxUtterance,
                    extraAbort,
                    closed);
        }

        private RecognitionCore(
                BatchStt batchStt,
                SttOptions options,
                CancellationToken parent,
                CancellationToken.Source cancellation,
                Duration preRoll,
                Duration maxUtterance,
                Runnable extraAbort,
                AtomicBoolean closed) {
            this.batchStt = batchStt;
            this.options = options;
            this.cancellation = cancellation;
            this.extraAbort = extraAbort;
            this.closed = closed;
            this.preRollSamples = toSampleLimit(preRoll, "preRoll");
            this.maxUtteranceSamples = toSampleLimit(maxUtterance, "maxUtterance");
            int capacity = Math.max(this.maxUtteranceSamples, this.preRollSamples);
            this.ringBuffer = new PcmRingBuffer(CANONICAL_SAMPLE_RATE, capacity);
            this.view = new EventView();

            parent.throwIfCancelled();
            this.cancellationRegistration = cancellation.onCancel(this::abort);
            CancellationToken.Registration parentReg = null;
            try {
                parentReg = parent.onCancel(cancellation::cancel);
                cancellation.throwIfCancelled();
            } catch (RuntimeException | Error failure) {
                if (parentReg != null) {
                    parentReg.close();
                }
                this.cancellationRegistration.close();
                cancellation.cancel();
                pendingSegments.abort();
                output.abort();
                tasks.close();
                throw failure;
            }
            this.parentRegistration = parentReg;
        }

        private void startRecognize(Runnable loop) {
            this.transcribeTask = tasks.spawn("transcribe", token -> runGuarded(this::transcribeLoop));
            tasks.spawn("segment", token -> runGuarded(loop));
        }

        /**
         * Normalizes and appends incoming audio inside {@code audioLock} without performing any
         * blocking I/O. Retention skips trimming while speech is active or any frozen segment is
         * still queued/recognizing so slow batch ASR cannot evict a queued next utterance.
         */
        private AudioFrame appendFrame(AudioFrame frame) {
            audioLock.lock();
            try {
                cancellation.throwIfCancelled();
                AudioFrame normalized = normalizer.normalize(frame);
                timeline.syncEpoch(normalizer.epoch());
                if (normalized.samplesPerChannel() > 0) {
                    timeline.advance(normalized.samplesPerChannel());
                    ringBuffer.append(normalized);
                    if (!inSpeech && activeSegmentCount == 0) {
                        ringBuffer.retainTail(preRollSamples);
                    }
                }
                return normalized;
            } finally {
                audioLock.unlock();
            }
        }

        /**
         * Ordered VAD segmentation loop. Never blocks on batch ASR so subsequent speech boundaries
         * freeze immutable {@link AudioSegment}s immediately at their exact sample coordinates.
         */
        private void recognizeLoop(AsyncStream<VadEvent> vadEvents, Runnable beforeComplete) {
            while (true) {
                Optional<VadEvent> next = vadEvents.next();
                if (next.isEmpty()) {
                    beforeComplete.run();
                    flushActiveUtteranceAtEnd();
                    pendingSegments.complete();
                    TaskGroup.Task worker = transcribeTask;
                    if (worker != null) {
                        await(worker.completion(), cancellation);
                    }
                    output.complete();
                    finishNormally();
                    return;
                }
                VadEvent event = next.get();
                switch (event.type()) {
                    case START_OF_SPEECH -> handleSpeechStart(event);
                    case INFERENCE_DONE -> handleInferenceDone(event);
                    case END_OF_SPEECH -> handleSpeechEnd(event);
                }
            }
        }

        private void handleSpeechStart(VadEvent event) {
            boolean emitStart;
            audioLock.lock();
            try {
                if (inSpeech) {
                    emitStart = false;
                } else {
                    inSpeech = true;
                    emitStart = true;
                    long eventSample = resolveEventSample(event);
                    if (eventSample >= 0) {
                        long speechSamples = AudioTimeline.toSamples(
                                event.speechDuration(), CANONICAL_SAMPLE_RATE);
                        long speechOnset = Math.max(0L, eventSample - speechSamples);
                        long lookback = Math.max(0L, speechOnset - preRollSamples);
                        utteranceStartSample = Math.max(
                                consumedUpToSample,
                                Math.max(ringBuffer.oldestSampleIndex(), lookback));
                    } else {
                        utteranceStartSample = Math.max(
                                consumedUpToSample, ringBuffer.oldestSampleIndex());
                    }
                }
            } finally {
                audioLock.unlock();
            }
            if (emitStart) {
                pendingSegments.send(PendingSegment.start(), cancellation);
            }
        }

        private void handleInferenceDone(VadEvent event) {
            AudioSegment forcedSlice = null;
            audioLock.lock();
            try {
                if (!inSpeech && activeSegmentCount == 0 && !event.speaking()) {
                    ringBuffer.retainTail(preRollSamples);
                } else if (inSpeech) {
                    long currentSample = resolveEventSample(event);
                    long upper = currentSample >= 0
                            ? Math.min(currentSample, ringBuffer.nextSampleIndex())
                            : ringBuffer.nextSampleIndex();
                    if (upper - utteranceStartSample >= maxUtteranceSamples) {
                        long sliceEnd = utteranceStartSample + maxUtteranceSamples;
                        forcedSlice = ringBuffer.extractSegment(
                                utteranceStartSample, sliceEnd, timeline.epoch());
                        utteranceStartSample = sliceEnd;
                        consumedUpToSample = sliceEnd;
                        ringBuffer.discardBefore(sliceEnd);
                        if (!forcedSlice.isEmpty()) {
                            activeSegmentCount++;
                        }
                    }
                }
            } finally {
                audioLock.unlock();
            }
            if (forcedSlice != null && !forcedSlice.isEmpty()) {
                enqueueSegment(PendingSegment.forcedSlice(forcedSlice), true);
            }
        }

        private void handleSpeechEnd(VadEvent event) {
            AudioSegment segment;
            boolean nonEmpty;
            audioLock.lock();
            try {
                long resolved = resolveEventSample(event);
                long endSample = resolved >= 0
                        ? Math.min(resolved, ringBuffer.nextSampleIndex())
                        : ringBuffer.nextSampleIndex();
                endSample = Math.max(utteranceStartSample, endSample);
                segment = ringBuffer.extractSegment(
                        utteranceStartSample, endSample, timeline.epoch());
                inSpeech = false;
                consumedUpToSample = endSample;
                ringBuffer.discardBefore(consumedUpToSample);
                nonEmpty = !segment.isEmpty();
                if (nonEmpty) {
                    activeSegmentCount++;
                }
            } finally {
                audioLock.unlock();
            }
            enqueueSegment(PendingSegment.endSegment(segment), nonEmpty);
        }

        private void flushActiveUtteranceAtEnd() {
            if (cancellation.isCancelled() || closed.get()) {
                return;
            }
            AudioSegment tailSegment = null;
            boolean nonEmpty = false;
            audioLock.lock();
            try {
                if (inSpeech) {
                    long endSample = ringBuffer.nextSampleIndex();
                    tailSegment = ringBuffer.extractSegment(
                            utteranceStartSample, endSample, timeline.epoch());
                    inSpeech = false;
                    consumedUpToSample = endSample;
                    ringBuffer.discardBefore(consumedUpToSample);
                    nonEmpty = !tailSegment.isEmpty();
                    if (nonEmpty) {
                        activeSegmentCount++;
                    }
                }
            } finally {
                audioLock.unlock();
            }
            if (tailSegment != null) {
                enqueueSegment(PendingSegment.endSegment(tailSegment), nonEmpty);
            }
        }

        private void enqueueSegment(PendingSegment pending, boolean decrementedOnSendFailure) {
            try {
                pendingSegments.send(pending, cancellation);
            } catch (RuntimeException | Error sendFailure) {
                if (decrementedOnSendFailure) {
                    decrementActiveSegmentCount();
                }
                throw sendFailure;
            }
        }

        /** Dedicated sequential batch-ASR worker consuming frozen immutable segments off-lock. */
        private void transcribeLoop() {
            while (true) {
                Optional<PendingSegment> next = pendingSegments.next();
                if (next.isEmpty()) {
                    return;
                }
                PendingSegment item = next.get();
                switch (item.kind()) {
                    case START -> output.send(SpeechEvent.startOfSpeech(), cancellation);
                    case END_SEGMENT -> {
                        output.send(SpeechEvent.endOfSpeech(), cancellation);
                        if (!item.segment().isEmpty()) {
                            transcribeAndEmit(item.segment());
                        }
                    }
                    case FORCED_SLICE -> {
                        if (!item.segment().isEmpty()) {
                            transcribeAndEmit(item.segment());
                        }
                    }
                }
            }
        }

        private void transcribeAndEmit(AudioSegment segment) {
            try {
                SpeechData data = await(
                        batchStt.transcribe(segment.audio(), options, cancellation), cancellation);
                Objects.requireNonNull(data, "batchStt returned null SpeechData");
                if (!data.text().isBlank()) {
                    output.send(
                            new SpeechEvent(SpeechEvent.Type.FINAL_TRANSCRIPT, data), cancellation);
                }
            } finally {
                decrementActiveSegmentCount();
            }
        }

        private void decrementActiveSegmentCount() {
            audioLock.lock();
            try {
                if (activeSegmentCount > 0) {
                    activeSegmentCount--;
                }
            } finally {
                audioLock.unlock();
            }
        }

        /**
         * Maps a {@link VadEvent} to the canonical 16 kHz sample coordinate when present, or
         * returns {@code -1} for legacy VAD implementations without sample/timestamp tracking.
         */
        private long resolveEventSample(VadEvent event) {
            if (!event.timestamp().isZero()) {
                return AudioTimeline.toSamples(event.timestamp(), CANONICAL_SAMPLE_RATE);
            }
            if (event.sampleIndex() > 0) {
                return event.sampleIndex();
            }
            return -1L;
        }

        private void beginClose() {
            if (parentRegistration != null) {
                parentRegistration.close();
            }
            cancellation.cancel();
        }

        private void finishClose() {
            pendingSegments.abort();
            output.abort();
            tasks.close();
            if (!tasks.isOnTaskThread() && tasks.closeAndAwait(CLOSE_TIMEOUT)) {
                audioLock.lock();
                try {
                    ringBuffer.clear();
                } finally {
                    audioLock.unlock();
                }
            }
        }

        private void finishNormally() {
            if (parentRegistration != null) {
                parentRegistration.close();
            }
            cancellationRegistration.close();
        }

        private void fail(Throwable thrown) {
            Throwable cause = Exceptions.unwrap(thrown);
            if (failure.compareAndSet(null, cause)) {
                output.fail(cause);
                cancellation.cancel();
            }
        }

        private void runGuarded(Runnable action) {
            try {
                action.run();
            } catch (Throwable thrown) {
                if (!cancellation.isCancelled() && !closed.get()) {
                    fail(thrown);
                }
            }
        }

        private void abort() {
            extraAbort.run();
            pendingSegments.abort();
            tasks.close();
            if (failure.get() == null) {
                output.abort();
            }
        }

        /**
         * Waits without uninterruptible Future.join() semantics and cancels the provider future.
         * This lets an adapter worker exit even when a non-cooperative future never completes.
         */
        private <T> T await(
                CompletableFuture<T> future, CancellationToken cancellationToken) {
            Objects.requireNonNull(future, "future");
            CompletableFuture<T> result = new CompletableFuture<>();
            CancellationToken.Registration registration = cancellationToken.onCancel(() -> {
                result.completeExceptionally(new CancellationException("Stream cancelled"));
                future.cancel(false);
            });
            try {
                cancellationToken.throwIfCancelled();
                future.whenComplete((value, thrown) -> {
                    if (thrown == null) {
                        result.complete(value);
                    } else {
                        result.completeExceptionally(Exceptions.unwrap(thrown));
                    }
                });
                cancellationToken.throwIfCancelled();
                return result.join();
            } finally {
                registration.close();
            }
        }

        private static int toSampleLimit(Duration duration, String name) {
            Objects.requireNonNull(duration, name);
            long samples = AudioTimeline.toSamples(duration, CANONICAL_SAMPLE_RATE);
            if (samples <= 0 || samples > Integer.MAX_VALUE - 8) {
                throw new IllegalArgumentException(name + " out of range: " + duration);
            }
            return (int) samples;
        }

        private final class EventView implements AsyncStream<SpeechEvent> {
            @Override
            public Optional<SpeechEvent> next() {
                return output.next();
            }

            @Override
            public Optional<SpeechEvent> poll(Duration timeout) {
                return output.poll(timeout);
            }

            @Override
            public boolean isEnded() {
                return output.isEnded();
            }

            @Override
            public void close() {
                if (closed.compareAndSet(false, true)) {
                    beginClose();
                }
                extraAbort.run();
                finishClose();
            }
        }
    }
}
