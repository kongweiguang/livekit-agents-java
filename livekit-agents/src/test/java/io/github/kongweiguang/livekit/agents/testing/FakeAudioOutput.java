/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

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
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;

/**
 * Controllable audio output with playout latency and shielded in-flight capture simulation.
 *
 * <p>{@link #clearQueue()} never cancels old capture futures. Old completions remain observable via
 * {@link #lateCompletionCount()} but cannot enter the played-frame history or a new generation's
 * playout cursor.
 */
public final class FakeAudioOutput implements AudioOutput {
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

    /**
     * Starts a new generation and marks old unfinished captures cleared, while leaving their
     * futures and scheduled callbacks alive to model native shielded submission.
     */
    @Override
    public CompletableFuture<Void> clearQueue() {
        cancellationToken.throwIfCancelled();
        synchronized (lock) {
            ensureOpenLocked();
            current.interrupted = true;
            for (Capture capture : current.captures) {
                if (!capture.done) {
                    capture.cleared = true;
                }
            }
            current = new Generation();
            clearQueueCount++;
            return CompletableFuture.completedFuture(null);
        }
    }

    @Override
    public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
        cancellationToken.throwIfCancelled();
        synchronized (lock) {
            ensureOpenLocked();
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
                }
                completions.add(() -> capture.future.complete(null));
            } else {
                completions.add(() -> capture.future.completeExceptionally(failure));
            }
            collectReadyWaitersLocked(completions);
        }
        completions.forEach(Runnable::run);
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

    private void terminate(boolean cancelled) {
        CancellationException cause = new CancellationException("Audio output closed");
        List<Capture> captures;
        List<PlayoutWaiter> pendingWaiters;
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
            inFlight.clear();
            waiters.clear();
            for (Capture capture : captures) {
                capture.done = true;
                capture.failure = cause;
                if (capture.task != null) {
                    capture.task.cancel();
                }
            }
        }
        if (!cancelled) {
            registration.close();
        }
        captures.forEach(capture -> capture.future.completeExceptionally(cause));
        pendingWaiters.forEach(waiter -> waiter.future.completeExceptionally(cause));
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

    private static final class Generation {
        private final List<Capture> captures = new ArrayList<>();
        private long playedSamples;
        private Duration playoutDuration = Duration.ZERO;
        private boolean interrupted;
    }

    private static final class Capture {
        private final Generation owner;
        private final AudioFrame frame;
        private final CompletableFuture<Void> future = new CompletableFuture<>();
        private volatile FakeClock.ScheduledTask task;
        private boolean cleared;
        private boolean done;
        private Throwable failure;

        private Capture(Generation owner, AudioFrame frame) {
            this.owner = owner;
            this.frame = frame;
        }
    }

    private static final class PlayoutWaiter {
        private final Generation owner;
        private final List<Capture> targets;
        private final CompletableFuture<PlaybackFinishedEvent> future = new CompletableFuture<>();

        private PlayoutWaiter(Generation owner, List<Capture> targets) {
            this.owner = owner;
            this.targets = List.copyOf(targets);
        }
    }
}
