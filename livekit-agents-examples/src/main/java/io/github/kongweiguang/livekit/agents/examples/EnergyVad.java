/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.examples;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Lightweight pure-Java RMS energy voice-activity detector for demos and tests.
 *
 * <p><strong>Demo/testing only:</strong> an energy threshold cannot distinguish speech from
 * background noise, music, keyboard clicks, or speaker echo. Production rooms with noise or
 * loudspeakers should use a noise-robust VAD plugin (or native APM echo cancellation) instead of
 * this class.
 *
 * <p>The detector is intentionally deterministic and dependency-free: frames are processed
 * synchronously on {@link VadStream#pushFrame(AudioFrame)}, so {@code START_OF_SPEECH},
 * {@code INFERENCE_DONE}, and {@code END_OF_SPEECH} are ordered with every accepted utterance
 * frame before the next frame arrives. That ordering makes {@code Stt.adaptWithVad(batchStt, vad)}
 * capture the complete utterance out of the box.
 */
public final class EnergyVad implements Vad {
    /** Normalized full-scale RMS threshold used by the default configuration. */
    public static final double DEFAULT_RMS_THRESHOLD = 0.02;

    /** Minimum consecutive loud audio before speech is reported. */
    public static final Duration DEFAULT_MIN_SPEECH_DURATION = Duration.ofMillis(200);

    /** Minimum consecutive quiet audio before speech end is reported. */
    public static final Duration DEFAULT_MIN_SILENCE_DURATION = Duration.ofMillis(500);

    /** Number of quiet frames retained to backdate the next speech start. */
    public static final int DEFAULT_PRE_ROLL_FRAMES = 5;

    private static final int EVENT_CAPACITY = 4096;

    private final double rmsThreshold;
    private final Duration minSpeechDuration;
    private final Duration minSilenceDuration;
    private final int preRollFrames;

    /** Creates a detector using demo-friendly default thresholds. */
    public EnergyVad() {
        this(
                DEFAULT_RMS_THRESHOLD,
                DEFAULT_MIN_SPEECH_DURATION,
                DEFAULT_MIN_SILENCE_DURATION,
                DEFAULT_PRE_ROLL_FRAMES);
    }

    /**
     * Creates a detector with explicit normalized RMS threshold and timing bounds.
     *
     * @param rmsThreshold normalized RMS threshold in {@code (0, 1]}, relative to full-scale PCM
     * @param minSpeechDuration continuous loud audio required before {@code START_OF_SPEECH}
     * @param minSilenceDuration continuous quiet audio required before {@code END_OF_SPEECH}
     * @param preRollFrames quiet frames immediately before speech used to backdate start time
     */
    public EnergyVad(
            double rmsThreshold,
            Duration minSpeechDuration,
            Duration minSilenceDuration,
            int preRollFrames) {
        if (!Double.isFinite(rmsThreshold) || rmsThreshold <= 0.0 || rmsThreshold > 1.0) {
            throw new IllegalArgumentException("rmsThreshold must be finite and in (0, 1]");
        }
        this.minSpeechDuration = requirePositive(minSpeechDuration, "minSpeechDuration");
        this.minSilenceDuration = requirePositive(minSilenceDuration, "minSilenceDuration");
        if (preRollFrames < 0) {
            throw new IllegalArgumentException("preRollFrames must not be negative");
        }
        this.rmsThreshold = rmsThreshold;
        this.preRollFrames = preRollFrames;
    }

    public static Builder builder() {
        return new Builder();
    }

    public double rmsThreshold() {
        return rmsThreshold;
    }

    public Duration minSpeechDuration() {
        return minSpeechDuration;
    }

    public Duration minSilenceDuration() {
        return minSilenceDuration;
    }

    public int preRollFrames() {
        return preRollFrames;
    }

    @Override
    public Capabilities capabilities() {
        return new Capabilities(true, true);
    }

    @Override
    public VadStream openStream(CancellationToken cancellationToken) {
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        cancellationToken.throwIfCancelled();
        return new EnergyVadStream(cancellationToken);
    }

    private static Duration requirePositive(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isZero() || value.isNegative()) {
            throw new IllegalArgumentException(name + " must be positive");
        }
        return value;
    }

    /** Mutable builder for an immutable energy VAD configuration. */
    public static final class Builder {
        private double rmsThreshold = DEFAULT_RMS_THRESHOLD;
        private Duration minSpeechDuration = DEFAULT_MIN_SPEECH_DURATION;
        private Duration minSilenceDuration = DEFAULT_MIN_SILENCE_DURATION;
        private int preRollFrames = DEFAULT_PRE_ROLL_FRAMES;

        private Builder() {
        }

        public Builder rmsThreshold(double rmsThreshold) {
            this.rmsThreshold = rmsThreshold;
            return this;
        }

        public Builder minSpeechDuration(Duration minSpeechDuration) {
            this.minSpeechDuration = Objects.requireNonNull(minSpeechDuration, "minSpeechDuration");
            return this;
        }

        public Builder minSilenceDuration(Duration minSilenceDuration) {
            this.minSilenceDuration = Objects.requireNonNull(
                    minSilenceDuration, "minSilenceDuration");
            return this;
        }

        public Builder preRollFrames(int preRollFrames) {
            this.preRollFrames = preRollFrames;
            return this;
        }

        public EnergyVad build() {
            return new EnergyVad(
                    rmsThreshold,
                    minSpeechDuration,
                    minSilenceDuration,
                    preRollFrames);
        }
    }

    private enum State {
        SILENCE,
        MAYBE_SPEECH,
        SPEECH,
        MAYBE_SILENCE
    }

    /**
     * One single-producer stream with bounded synchronous event delivery.
     *
     * <p>State mutations use a {@link ReentrantLock} and events are published after releasing the
     * state lock, so a slow consumer or cancellation can never stall state inspection and a
     * virtual-thread producer never pins a carrier on a monitor.
     */
    private final class EnergyVadStream implements VadStream {
        private final CancellationToken cancellationToken;
        private final ReentrantLock stateLock = new ReentrantLock();
        private final EventQueue events = new EventQueue(EVENT_CAPACITY);
        private final Deque<Duration> preRoll = new ArrayDeque<>();
        private volatile CancellationToken.Registration cancellationRegistration;
        private State state = State.SILENCE;
        private Duration elapsed = Duration.ZERO;
        private Duration speechDuration = Duration.ZERO;
        private Duration silenceDuration = Duration.ZERO;
        private Duration speechStartTimestamp = Duration.ZERO;
        private double lastSpeechProbability;
        private boolean inputEnded;
        private boolean closed;

        private EnergyVadStream(CancellationToken cancellationToken) {
            this.cancellationToken = cancellationToken;
            this.cancellationRegistration = cancellationToken.onCancel(this::close);
        }

        @Override
        public void pushFrame(AudioFrame frame) {
            Objects.requireNonNull(frame, "frame");
            cancellationToken.throwIfCancelled();
            List<VadEvent> produced;
            stateLock.lock();
            try {
                ensureActive();
                produced = processFrame(frame);
            } finally {
                stateLock.unlock();
            }
            publish(produced);
        }

        @Override
        public void flush() {
            cancellationToken.throwIfCancelled();
            List<VadEvent> produced;
            stateLock.lock();
            try {
                ensureActive();
                produced = finishPendingSpeech(elapsed, lastSpeechProbability);
            } finally {
                stateLock.unlock();
            }
            publish(produced);
        }

        @Override
        public void endInput() {
            cancellationToken.throwIfCancelled();
            List<VadEvent> produced;
            boolean alreadyEnded;
            stateLock.lock();
            try {
                if (closed) {
                    throw new IllegalStateException("EnergyVad stream is closed");
                }
                alreadyEnded = inputEnded;
                inputEnded = true;
                produced = alreadyEnded
                        ? List.of()
                        : finishPendingSpeech(elapsed, lastSpeechProbability);
            } finally {
                stateLock.unlock();
            }
            if (alreadyEnded) {
                return;
            }
            publish(produced);
            events.complete();
        }

        @Override
        public AsyncStream<VadEvent> events() {
            return events;
        }

        @Override
        public void close() {
            boolean first;
            stateLock.lock();
            try {
                first = !closed;
                closed = true;
            } finally {
                stateLock.unlock();
            }
            if (first) {
                CancellationToken.Registration registration = cancellationRegistration;
                if (registration != null) {
                    registration.close();
                }
                events.abort();
            }
        }

        private void ensureActive() {
            if (closed) {
                throw new IllegalStateException("EnergyVad stream is closed");
            }
            if (inputEnded) {
                throw new IllegalStateException("EnergyVad input has ended");
            }
        }

        private List<VadEvent> processFrame(AudioFrame frame) {
            Duration frameDuration = frame.duration();
            Duration frameStart = elapsed;
            elapsed = elapsed.plus(frameDuration);
            double rms = normalizedRms(frame);
            double probability = Math.min(1.0, rms / rmsThreshold);
            boolean loud = rms >= rmsThreshold;
            List<VadEvent> produced = new ArrayList<>(2);
            switch (state) {
                case SILENCE -> {
                    if (!loud) {
                        rememberQuietFrame(frameDuration);
                        break;
                    }
                    Duration preRollDuration = sumPreRoll();
                    Duration backdated = frameStart.minus(preRollDuration);
                    speechStartTimestamp = backdated.isNegative() ? Duration.ZERO : backdated;
                    preRoll.clear();
                    speechDuration = frameDuration;
                    silenceDuration = Duration.ZERO;
                    lastSpeechProbability = probability;
                    state = State.MAYBE_SPEECH;
                    if (speechDuration.compareTo(minSpeechDuration) >= 0) {
                        beginSpeech(produced, elapsed, probability);
                    }
                }
                case MAYBE_SPEECH -> {
                    if (!loud) {
                        state = State.SILENCE;
                        speechDuration = Duration.ZERO;
                        silenceDuration = Duration.ZERO;
                        speechStartTimestamp = Duration.ZERO;
                        rememberQuietFrame(frameDuration);
                        break;
                    }
                    speechDuration = speechDuration.plus(frameDuration);
                    lastSpeechProbability = probability;
                    if (speechDuration.compareTo(minSpeechDuration) >= 0) {
                        beginSpeech(produced, elapsed, probability);
                    }
                }
                case SPEECH -> {
                    if (loud) {
                        speechDuration = speechDuration.plus(frameDuration);
                        lastSpeechProbability = probability;
                        produced.add(new VadEvent(
                                VadEvent.Type.INFERENCE_DONE,
                                elapsed,
                                probability,
                                speechDuration));
                        break;
                    }
                    state = State.MAYBE_SILENCE;
                    silenceDuration = frameDuration;
                    speechDuration = speechDuration.plus(frameDuration);
                    rememberQuietFrame(frameDuration);
                    produced.add(new VadEvent(
                            VadEvent.Type.INFERENCE_DONE, elapsed, probability, speechDuration));
                    if (silenceDuration.compareTo(minSilenceDuration) >= 0) {
                        produced.add(endSpeech(elapsed, probability));
                    }
                }
                case MAYBE_SILENCE -> {
                    if (loud) {
                        state = State.SPEECH;
                        silenceDuration = Duration.ZERO;
                        speechDuration = speechDuration.plus(frameDuration);
                        lastSpeechProbability = probability;
                        produced.add(new VadEvent(
                                VadEvent.Type.INFERENCE_DONE,
                                elapsed,
                                probability,
                                speechDuration));
                        break;
                    }
                    silenceDuration = silenceDuration.plus(frameDuration);
                    speechDuration = speechDuration.plus(frameDuration);
                    rememberQuietFrame(frameDuration);
                    produced.add(new VadEvent(
                            VadEvent.Type.INFERENCE_DONE, elapsed, probability, speechDuration));
                    if (silenceDuration.compareTo(minSilenceDuration) >= 0) {
                        produced.add(endSpeech(elapsed, probability));
                    }
                }
                default -> throw new IllegalStateException("Unexpected VAD state: " + state);
            }
            return produced;
        }

        private void beginSpeech(
                List<VadEvent> produced, Duration timestamp, double probability) {
            state = State.SPEECH;
            silenceDuration = Duration.ZERO;
            lastSpeechProbability = probability;
            produced.add(new VadEvent(
                    VadEvent.Type.START_OF_SPEECH,
                    speechStartTimestamp,
                    probability,
                    speechDuration));
            produced.add(new VadEvent(
                    VadEvent.Type.INFERENCE_DONE,
                    timestamp,
                    probability,
                    speechDuration));
        }

        private List<VadEvent> finishPendingSpeech(Duration timestamp, double probability) {
            if (state != State.SPEECH && state != State.MAYBE_SILENCE) {
                state = State.SILENCE;
                speechDuration = Duration.ZERO;
                silenceDuration = Duration.ZERO;
                speechStartTimestamp = Duration.ZERO;
                return List.of();
            }
            List<VadEvent> produced = new ArrayList<>(1);
            produced.add(endSpeech(timestamp, probability));
            return produced;
        }

        private VadEvent endSpeech(Duration timestamp, double probability) {
            VadEvent event = new VadEvent(
                    VadEvent.Type.END_OF_SPEECH,
                    timestamp,
                    probability,
                    speechDuration);
            state = State.SILENCE;
            speechDuration = Duration.ZERO;
            silenceDuration = Duration.ZERO;
            speechStartTimestamp = Duration.ZERO;
            return event;
        }

        private void rememberQuietFrame(Duration frameDuration) {
            if (preRollFrames == 0) {
                return;
            }
            preRoll.addLast(frameDuration);
            while (preRoll.size() > preRollFrames) {
                preRoll.removeFirst();
            }
        }

        private Duration sumPreRoll() {
            Duration total = Duration.ZERO;
            for (Duration frameDuration : preRoll) {
                total = total.plus(frameDuration);
            }
            return total;
        }

        private void publish(List<VadEvent> produced) {
            for (VadEvent event : produced) {
                events.send(event);
            }
        }
    }

    private static double normalizedRms(AudioFrame frame) {
        short[] samples = frame.pcm16();
        if (samples.length == 0) {
            return 0.0;
        }
        double sumSquares = 0.0;
        for (short sample : samples) {
            double normalized = sample / 32768.0;
            sumSquares += normalized * normalized;
        }
        return Math.sqrt(sumSquares / samples.length);
    }

    /**
     * Bounded single-consumer event queue owned by one EnergyVad stream.
     *
     * <p>Uses a {@link ReentrantLock} condition so blocked producers and consumers wake on abort
     * without pinning virtual-thread carriers.
     */
    private static final class EventQueue implements AsyncStream<VadEvent> {
        private final int capacity;
        private final Deque<VadEvent> queue;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition notEmpty = lock.newCondition();
        private final Condition notFull = lock.newCondition();
        private boolean completed;
        private boolean aborted;

        private EventQueue(int capacity) {
            this.capacity = capacity;
            this.queue = new ArrayDeque<>(capacity);
        }

        private void send(VadEvent event) {
            lock.lock();
            try {
                while (queue.size() >= capacity && !aborted && !completed) {
                    try {
                        notFull.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new CancellationException("Interrupted while publishing VAD event");
                    }
                }
                if (aborted) {
                    throw new CancellationException("EnergyVad stream was closed");
                }
                if (completed) {
                    throw new IllegalStateException("EnergyVad events are complete");
                }
                queue.addLast(event);
                notEmpty.signal();
            } finally {
                lock.unlock();
            }
        }

        private void complete() {
            lock.lock();
            try {
                if (!aborted) {
                    completed = true;
                    notFull.signalAll();
                    notEmpty.signalAll();
                }
            } finally {
                lock.unlock();
            }
        }

        private void abort() {
            lock.lock();
            try {
                aborted = true;
                queue.clear();
                notFull.signalAll();
                notEmpty.signalAll();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public Optional<VadEvent> next() {
            lock.lock();
            try {
                while (queue.isEmpty() && !completed && !aborted) {
                    try {
                        notEmpty.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new CancellationException("Interrupted while waiting for VAD event");
                    }
                }
                return pollLocked();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public Optional<VadEvent> poll(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isNegative()) {
                throw new IllegalArgumentException("timeout must not be negative");
            }
            long remaining = timeout.toNanos();
            lock.lock();
            try {
                while (queue.isEmpty() && !completed && !aborted) {
                    if (remaining <= 0) {
                        return Optional.empty();
                    }
                    try {
                        remaining = notEmpty.awaitNanos(remaining);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new CancellationException("Interrupted while polling VAD event");
                    }
                }
                return pollLocked();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public boolean isEnded() {
            lock.lock();
            try {
                return (completed || aborted) && queue.isEmpty();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void close() {
            abort();
        }

        private Optional<VadEvent> pollLocked() {
            if (!queue.isEmpty()) {
                VadEvent event = queue.removeFirst();
                notFull.signal();
                return Optional.of(event);
            }
            if (aborted) {
                throw new CancellationException("EnergyVad stream was closed");
            }
            return Optional.empty();
        }
    }
}
