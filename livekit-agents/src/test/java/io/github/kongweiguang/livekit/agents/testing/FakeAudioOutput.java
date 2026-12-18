/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import io.github.kongweiguang.livekit.agents.testing.FakeAudioTypes.Capture;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioTypes.ClearBarrier;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioTypes.Generation;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioTypes.PlayoutWaiter;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Controllable audio output with playout latency and shielded in-flight capture simulation.
 *
 * <p>Legacy {@link #clearQueue()} retains the Phase 2 behavior. {@link #clearBufferAndWait()}
 * additionally gates replacement captures until old submissions settle and a secondary clear has
 * run, making it suitable for deterministic Phase 4B interruption tests.
 */
public final class FakeAudioOutput implements AudioOutput, FakeAudioBarrier.Host {
    private static final Duration BARRIER_TIMEOUT = Duration.ofMillis(250);

    private final FakeClock clock;
    private final int sampleRate;
    private final int numChannels;
    private final Duration playoutLatency;
    private final boolean autoPlayout;
    private final CancellationToken cancellationToken;
    private final CancellationToken.Registration registration;
    private final Object lock = new Object();
    private final List<AudioFrame> capturedFrames = new ArrayList<>();
    private final List<AudioFrame> playedFrames = new ArrayList<>();
    private final List<Capture> inFlight = new ArrayList<>();
    private final List<PlayoutWaiter> waiters = new ArrayList<>();
    private final List<ClearBarrier> barriers = new ArrayList<>();
    private final Set<Consumer<Duration>> playheadListeners = ConcurrentHashMap.newKeySet();
    private Generation current = new Generation();
    private int clearQueueCount;
    private int lateCompletionCount;
    private boolean closed;
    private boolean cancelled;

    public FakeAudioOutput(FakeClock clock, int sampleRate, int numChannels) {
        this(clock, sampleRate, numChannels, Duration.ZERO, true, CancellationToken.none());
    }

    public FakeAudioOutput(
            FakeClock clock, int sampleRate, int numChannels, Duration playoutLatency) {
        this(clock, sampleRate, numChannels, playoutLatency, true, CancellationToken.none());
    }

    public FakeAudioOutput(
            FakeClock clock,
            int sampleRate,
            int numChannels,
            Duration playoutLatency,
            boolean autoPlayout,
            CancellationToken cancellationToken) {
        this.clock = Objects.requireNonNull(clock, "clock");
        if (sampleRate <= 0 || numChannels <= 0) {
            throw new IllegalArgumentException("sampleRate and numChannels must be positive");
        }
        this.sampleRate = sampleRate;
        this.numChannels = numChannels;
        this.playoutLatency = Objects.requireNonNull(playoutLatency, "playoutLatency");
        if (playoutLatency.isNegative()) {
            throw new IllegalArgumentException("playoutLatency must not be negative");
        }
        this.autoPlayout = autoPlayout;
        this.cancellationToken = Objects.requireNonNull(cancellationToken, "cancellationToken");
        this.registration = cancellationToken.onCancel(this::cancel);
    }

    @Override
    public int sampleRate() {
        return sampleRate;
    }

    @Override
    public int numChannels() {
        return numChannels;
    }

    @Override
    public CompletableFuture<Void> captureFrame(AudioFrame frame) {
        validateGeometry(frame);
        cancellationToken.throwIfCancelled();
        synchronized (lock) {
            ensureOpenLocked();
            CompletableFuture<Void> gate = current.gate;
            if (gate != null && (!gate.isDone() || gate.isCompletedExceptionally())) {
                /* Do not even record a replacement frame until the old barrier has settled. */
                return gate.thenCompose(ignored -> captureFrame(frame));
            }
            Capture capture = new Capture(current, frame);
            current.captures.add(capture);
            inFlight.add(capture);
            capturedFrames.add(frame);
            if (autoPlayout) {
                capture.task = clock.schedule(
                        frame.duration().plus(playoutLatency),
                        () -> completeCapture(capture, null));
            }
            return capture.future;
        }
    }

    /** Retains the original immediate-clear fake behavior for Phase 2 compatibility tests. */
    @Override
    public CompletableFuture<Void> clearQueue() {
        cancellationToken.throwIfCancelled();
        synchronized (lock) {
            ensureOpenLocked();
            CompletableFuture<Void> gate = current.gate;
            if (gate != null && (!gate.isDone() || gate.isCompletedExceptionally())) {
                return gate.thenCompose(ignored -> clearQueue());
            }
            clearCurrentLocked();
            return CompletableFuture.completedFuture(null);
        }
    }

    /** Strong barrier alias for tests that use the native owner's clearBuffer terminology. */
    public CompletableFuture<PlaybackFinishedEvent> clearBuffer() {
        return clearBufferAndWait();
    }

    /**
     * Snapshots the old playhead, fences the old generation, and releases replacement captures
     * only after every old in-flight capture settles and the secondary clear has run.
     */
    @Override
    public CompletableFuture<PlaybackFinishedEvent> clearBufferAndWait() {
        cancellationToken.throwIfCancelled();
        ClearBarrier barrier;
        synchronized (lock) {
            ensureOpenLocked();
            CompletableFuture<Void> existingGate = current.gate;
            if (existingGate != null
                    && (!existingGate.isDone() || existingGate.isCompletedExceptionally())) {
                return existingGate.thenCompose(ignored -> clearBufferAndWait());
            }
            Generation old = current;
            barrier = new ClearBarrier(
                    old, old.playedSamples, old.playoutDuration, hasInFlightLocked(old));
            clearCurrentLocked();
            current.gate = barrier.gate;
            barriers.add(barrier);
            if (barrier.hadInFlight) {
                barrier.timeoutTask = clock.schedule(
                        BARRIER_TIMEOUT, () -> timeoutBarrier(barrier));
            }
        }
        settleBarrier(barrier);
        return barrier.future;
    }

    @Override
    public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
        cancellationToken.throwIfCancelled();
        synchronized (lock) {
            ensureOpenLocked();
            CompletableFuture<Void> gate = current.gate;
            if (gate != null && (!gate.isDone() || gate.isCompletedExceptionally())) {
                return gate.thenCompose(ignored -> waitForPlayout());
            }
            Generation owner = current;
            List<Capture> targets = owner.captures.stream()
                    .filter(capture -> !capture.done)
                    .toList();
            if (targets.isEmpty()) {
                return CompletableFuture.completedFuture(event(owner));
            }
            PlayoutWaiter waiter = new PlayoutWaiter(owner, targets);
            waiters.add(waiter);
            return waiter.future;
        }
    }

    @Override
    public boolean supportsPlayheadReporting() {
        return true;
    }

    @Override
    public Duration playedDuration() {
        synchronized (lock) {
            return current.playoutDuration;
        }
    }

    @Override
    public AutoCloseable onPlayhead(Consumer<Duration> listener) {
        Objects.requireNonNull(listener, "listener");
        playheadListeners.add(listener);
        listener.accept(playedDuration());
        return () -> playheadListeners.remove(listener);
    }

    @Override
    public void close() {
        terminate(false);
    }

    /** Completes the oldest unfinished capture, whether it belongs to an old or new generation. */
    public void completeNextCapture() {
        Capture capture = oldestCapture();
        completeCapture(capture, null);
    }

    public void failNextCapture(Throwable cause) {
        Objects.requireNonNull(cause, "cause");
        Capture capture = oldestCapture();
        completeCapture(capture, cause);
    }

    /** Settles a snapshot of all current in-flight captures, including pre-clear submissions. */
    public void completeAllInFlight() {
        List<Capture> captures;
        synchronized (lock) {
            ensureOpenLocked();
            captures = List.copyOf(inFlight);
        }
        captures.forEach(capture -> completeCapture(capture, null));
    }

    public int inFlightCount() {
        synchronized (lock) {
            return inFlight.size();
        }
    }

    public int clearQueueCount() {
        synchronized (lock) {
            return clearQueueCount;
        }
    }

    public int lateCompletionCount() {
        synchronized (lock) {
            return lateCompletionCount;
        }
    }

    public long currentPlayedSamples() {
        synchronized (lock) {
            return current.playedSamples;
        }
    }

    public List<AudioFrame> capturedFrames() {
        synchronized (lock) {
            return List.copyOf(capturedFrames);
        }
    }

    public List<AudioFrame> playedFrames() {
        synchronized (lock) {
            return List.copyOf(playedFrames);
        }
    }

    public boolean isCancelled() {
        synchronized (lock) {
            return cancelled || cancellationToken.isCancelled();
        }
    }

    public boolean isClosed() {
        synchronized (lock) {
            return closed;
        }
    }

    private Capture oldestCapture() {
        synchronized (lock) {
            ensureOpenLocked();
            if (inFlight.isEmpty()) {
                throw new NoSuchElementException("No in-flight capture");
            }
            return inFlight.getFirst();
        }
    }

    private void completeCapture(Capture capture, Throwable failure) {
        List<Runnable> completions = new ArrayList<>();
        List<Duration> playheadNotifications = new ArrayList<>();
        synchronized (lock) {
            if (capture.done) {
                return;
            }
            capture.done = true;
            capture.failure = failure;
            inFlight.remove(capture);
            if (failure == null) {
                if (capture.cleared) {
                    lateCompletionCount++;
                } else {
                    playedFrames.add(capture.frame);
                    capture.owner.playedSamples += capture.frame.samplesPerChannel();
                    capture.owner.playoutDuration = capture.owner.playoutDuration.plus(
                            capture.frame.duration());
                    playheadNotifications.add(capture.owner.playoutDuration);
                }
                completions.add(() -> capture.future.complete(null));
            } else {
                completions.add(() -> capture.future.completeExceptionally(failure));
            }
            collectReadyWaitersLocked(completions);
        }
        completions.forEach(Runnable::run);
        for (Duration position : playheadNotifications) {
            for (Consumer<Duration> listener : playheadListeners) {
                try {
                    listener.accept(position);
                } catch (Throwable ignored) {
                    // A test listener cannot corrupt the audio owner's completion path.
                }
            }
        }
        settleBarriers();
    }

    private void collectReadyWaitersLocked(List<Runnable> completions) {
        Iterator<PlayoutWaiter> iterator = waiters.iterator();
        while (iterator.hasNext()) {
            PlayoutWaiter waiter = iterator.next();
            if (waiter.targets.stream().anyMatch(capture -> !capture.done)) {
                continue;
            }
            iterator.remove();
            Throwable failure = waiter.targets.stream()
                    .map(capture -> capture.failure)
                    .filter(Objects::nonNull)
                    .findFirst()
                    .orElse(null);
            if (failure != null) {
                completions.add(() -> waiter.future.completeExceptionally(failure));
            } else {
                PlaybackFinishedEvent event = event(waiter.owner);
                completions.add(() -> waiter.future.complete(event));
            }
        }
    }

    private void settleBarriers() {
        List<ClearBarrier> snapshot;
        synchronized (lock) {
            snapshot = List.copyOf(barriers);
        }
        snapshot.forEach(this::settleBarrier);
    }

    /** Runs the secondary clear and releases the replacement gate exactly once. */
    private void settleBarrier(ClearBarrier barrier) {
        List<Runnable> completions;
        synchronized (lock) {
            completions = FakeAudioBarrier.settle(this, barrier);
        }
        completions.forEach(Runnable::run);
    }

    private void timeoutBarrier(ClearBarrier barrier) {
        List<Runnable> completions;
        synchronized (lock) {
            completions = FakeAudioBarrier.timeout(this, barrier);
        }
        completions.forEach(Runnable::run);
    }

    @Override
    public boolean hasInFlight(Generation generation) {
        return hasInFlightLocked(generation);
    }

    @Override
    public void secondaryClear() {
        clearQueueCount++;
    }

    @Override
    public void removeBarrier(ClearBarrier barrier) {
        barriers.remove(barrier);
    }

    private boolean hasInFlightLocked(Generation generation) {
        return inFlight.stream().anyMatch(capture -> capture.owner == generation && !capture.done);
    }

    private void clearCurrentLocked() {
        current.interrupted = true;
        for (Capture capture : current.captures) {
            if (!capture.done) {
                capture.cleared = true;
            }
        }
        current = new Generation();
        clearQueueCount++;
    }

    private void terminate(boolean cancelled) {
        CancellationException cause = new CancellationException("Audio output closed");
        List<Capture> captures;
        List<PlayoutWaiter> pendingWaiters;
        List<ClearBarrier> pendingBarriers;
        synchronized (lock) {
            if (closed || this.cancelled) {
                return;
            }
            if (cancelled) {
                this.cancelled = true;
            } else {
                closed = true;
            }
            captures = List.copyOf(inFlight);
            pendingWaiters = List.copyOf(waiters);
            pendingBarriers = List.copyOf(barriers);
            inFlight.clear();
            waiters.clear();
            barriers.clear();
            for (Capture capture : captures) {
                capture.done = true;
                capture.failure = cause;
                if (capture.task != null) {
                    capture.task.cancel();
                }
            }
            for (ClearBarrier barrier : pendingBarriers) {
                barrier.done = true;
                if (barrier.timeoutTask != null) {
                    barrier.timeoutTask.cancel();
                }
            }
        }
        if (!cancelled) {
            registration.close();
        }
        captures.forEach(capture -> capture.future.completeExceptionally(cause));
        pendingWaiters.forEach(waiter -> waiter.future.completeExceptionally(cause));
        pendingBarriers.forEach(barrier -> {
            barrier.future.completeExceptionally(cause);
            barrier.gate.completeExceptionally(cause);
        });
    }

    private void cancel() {
        terminate(true);
    }

    private void ensureOpenLocked() {
        if (closed || cancelled) {
            throw new IllegalStateException("Audio output is closed");
        }
    }

    private void validateGeometry(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (frame.sampleRate() != sampleRate || frame.numChannels() != numChannels) {
            throw new IllegalArgumentException("Audio frame geometry does not match this output");
        }
    }

    private static PlaybackFinishedEvent event(Generation generation) {
        return new PlaybackFinishedEvent(
                generation.playedSamples, generation.playoutDuration, generation.interrupted);
    }

}
