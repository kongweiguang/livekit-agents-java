/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import java.time.Duration;
import java.util.Objects;

/**
 * Loop-confined owner of endpointing, late-final, and user-away timers.
 *
 * <p>Generation checks supplement cancellation because a timer callback may already be queued on
 * the session loop when cancellation wins. No callback runs on a timer thread and no test-specific
 * clock type crosses this production boundary.
 */
public final class EndpointingTracker implements AutoCloseable {
    private final SessionLoop loop;

    private TimerScheduler.Cancellable minDelayTask;
    private TimerScheduler.Cancellable sttFinalTask;
    private TimerScheduler.Cancellable maxDelayTask;
    private TimerScheduler.Cancellable awayTask;
    private TimerScheduler.Cancellable lateFinalTask;
    private long endpointGeneration;
    private long awayGeneration;
    private long lateFinalGeneration;
    private boolean closed;

    /** Creates a tracker whose mutable state is owned by the supplied loop. */
    public EndpointingTracker(SessionLoop loop) {
        this.loop = Objects.requireNonNull(loop, "loop");
    }

    /**
     * Starts one bounded endpointing window. The STT-final deadline is minDelay plus
     * sttFinalTimeout, and maxDelay remains an independent hard bound from end-of-speech. All
     * timers are installed up front so virtual-time advances never depend on loop scheduling lag.
     */
    public void startEndpointing(
            EndpointingOptions options,
            Runnable onMinDelay,
            Runnable onSttFinalTimeout,
            Runnable onMaxDelay) {
        ensureLoopAndOpen();
        Objects.requireNonNull(options, "options");
        startEndpointing(
                options.minDelay(),
                options.minDelay().plus(options.sttFinalTimeout()),
                options.maxDelay(),
                onMinDelay,
                onSttFinalTimeout,
                onMaxDelay);
    }

    /**
     * Starts a bounded window with caller-resolved remaining delays from end-of-speech.
     *
     * <p>EOU uses this to preserve a single end-of-speech timeline even when inference latency
     * delays the threshold decision; every delay is absolute from the call, never negative.
     */
    public void startEndpointing(
            Duration minDelay,
            Duration sttFinalDelay,
            Duration maxDelay,
            Runnable onMinDelay,
            Runnable onSttFinalTimeout,
            Runnable onMaxDelay) {
        ensureLoopAndOpen();
        Objects.requireNonNull(minDelay, "minDelay");
        Objects.requireNonNull(sttFinalDelay, "sttFinalDelay");
        Objects.requireNonNull(maxDelay, "maxDelay");
        Objects.requireNonNull(onMinDelay, "onMinDelay");
        Objects.requireNonNull(onSttFinalTimeout, "onSttFinalTimeout");
        Objects.requireNonNull(onMaxDelay, "onMaxDelay");
        if (minDelay.isNegative() || sttFinalDelay.isNegative() || maxDelay.isNegative()) {
            throw new IllegalArgumentException("endpointing delays must not be negative");
        }
        cancelEndpointing();
        long generation = endpointGeneration;
        minDelayTask = loop.schedule(minDelay, () -> {
            if (isEndpointCurrent(generation)) {
                onMinDelay.run();
            }
        });
        sttFinalTask = loop.schedule(sttFinalDelay, () -> {
            if (isEndpointCurrent(generation)) {
                onSttFinalTimeout.run();
            }
        });
        maxDelayTask = loop.schedule(maxDelay, () -> {
            if (isEndpointCurrent(generation)) {
                onMaxDelay.run();
            }
        });
    }

    /** Cancels every endpointing callback, including one already queued on the loop. */
    public void cancelEndpointing() {
        ensureLoopAndOpen();
        endpointGeneration++;
        minDelayTask = cancel(minDelayTask);
        sttFinalTask = cancel(sttFinalTask);
        maxDelayTask = cancel(maxDelayTask);
    }

    /** Restarts the away deadline after observed user activity. */
    public void restartAway(Duration delay, Runnable onAway) {
        ensureLoopAndOpen();
        Objects.requireNonNull(delay, "delay");
        Objects.requireNonNull(onAway, "onAway");
        cancelAway();
        long generation = awayGeneration;
        awayTask = loop.schedule(delay, () -> {
            if (awayGeneration == generation && !closed) {
                onAway.run();
            }
        });
    }

    /** Cancels the current away deadline. */
    public void cancelAway() {
        ensureLoopAndOpen();
        awayGeneration++;
        awayTask = cancel(awayTask);
    }

    /** Fences duplicate/late finals for one bounded attribution window. */
    public void scheduleLateFinal(Duration delay, Runnable onExpiry) {
        ensureLoopAndOpen();
        Objects.requireNonNull(delay, "delay");
        Objects.requireNonNull(onExpiry, "onExpiry");
        cancelLateFinal();
        long generation = lateFinalGeneration;
        lateFinalTask = loop.schedule(delay, () -> {
            if (lateFinalGeneration == generation && !closed) {
                onExpiry.run();
            }
        });
    }

    /** Releases the late-final fence early when a new speech boundary arrives. */
    public void cancelLateFinal() {
        ensureLoopAndOpen();
        lateFinalGeneration++;
        lateFinalTask = cancel(lateFinalTask);
    }

    /** Cancels all timer production without emitting a state transition. */
    @Override
    public void close() {
        ensureLoop();
        if (closed) {
            return;
        }
        closed = true;
        endpointGeneration++;
        awayGeneration++;
        lateFinalGeneration++;
        minDelayTask = cancel(minDelayTask);
        sttFinalTask = cancel(sttFinalTask);
        maxDelayTask = cancel(maxDelayTask);
        awayTask = cancel(awayTask);
        lateFinalTask = cancel(lateFinalTask);
    }

    private boolean isEndpointCurrent(long generation) {
        return !closed && endpointGeneration == generation;
    }

    private void ensureLoop() {
        if (!loop.isOnLoop()) {
            throw new IllegalStateException("EndpointingTracker must run on the session loop");
        }
    }

    private void ensureLoopAndOpen() {
        ensureLoop();
        if (closed) {
            throw new IllegalStateException("EndpointingTracker is closed");
        }
    }

    private static TimerScheduler.Cancellable cancel(TimerScheduler.Cancellable task) {
        if (task != null) {
            task.cancel();
        }
        return null;
    }
}
