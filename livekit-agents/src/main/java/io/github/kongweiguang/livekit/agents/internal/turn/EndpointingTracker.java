/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/**
 * Loop-confined owner of endpointing, EOT timeout, false-interruption, preemptive, late-final, and
 * user-away timers.
 *
 * <p>Generation checks supplement cancellation because a timer callback may already be queued on
 * the session loop when cancellation wins. No callback runs on a timer thread and all endpointing
 * deadlines share one monotonic speech-end anchor.
 */
public final class EndpointingTracker implements AutoCloseable {
    private final SessionLoop loop;

    private TimerScheduler.Cancellable minDelayTask;
    private TimerScheduler.Cancellable sttFinalTask;
    private TimerScheduler.Cancellable maxDelayTask;
    private TimerScheduler.Cancellable eotTimeoutTask;
    private TimerScheduler.Cancellable falseInterruptionTask;
    private TimerScheduler.Cancellable preemptiveTask;
    private TimerScheduler.Cancellable awayTask;
    private TimerScheduler.Cancellable lateFinalTask;
    private long endpointGeneration;
    private long eotTimeoutGeneration;
    private long falseInterruptionGeneration;
    private long preemptiveGeneration;
    private long awayGeneration;
    private long lateFinalGeneration;
    private boolean closed;

    /** Creates a tracker whose mutable state is owned by the supplied loop. */
    public EndpointingTracker(SessionLoop loop) {
        this.loop = Objects.requireNonNull(loop, "loop");
    }

    /** Computes shared monotonic deadlines anchored at {@code speechEndAnchor}. */
    public static Deadlines computeDeadlines(
            Instant speechEndAnchor,
            Duration minDelay,
            Duration sttFinalTimeout,
            Duration maxDelay) {
        Objects.requireNonNull(speechEndAnchor, "speechEndAnchor");
        Objects.requireNonNull(minDelay, "minDelay");
        Objects.requireNonNull(sttFinalTimeout, "sttFinalTimeout");
        Objects.requireNonNull(maxDelay, "maxDelay");
        Duration clampedMin = minDelay.compareTo(maxDelay) > 0 ? maxDelay : minDelay;
        Instant hardDeadline = speechEndAnchor.plus(maxDelay);
        Instant minDeadline = speechEndAnchor.plus(clampedMin);
        Instant rawSttFinal = minDeadline.plus(sttFinalTimeout);
        Instant sttFinalDeadline = rawSttFinal.isAfter(hardDeadline) ? hardDeadline : rawSttFinal;
        return new Deadlines(minDeadline, sttFinalDeadline, hardDeadline);
    }

    /** Returns non-negative remaining duration until {@code deadline} relative to {@code now}. */
    public static Duration remaining(Instant deadline, Instant now) {
        Objects.requireNonNull(deadline, "deadline");
        Objects.requireNonNull(now, "now");
        Duration diff = Duration.between(now, deadline);
        return diff.isNegative() ? Duration.ZERO : diff;
    }

    /** Starts an endpointing window using {@link TurnHandlingOptions} defaults for {@code mode}. */
    public Deadlines startEndpointing(
            TurnHandlingOptions handling,
            TurnMode effectiveMode,
            Instant speechEndAnchor,
            Instant now,
            Runnable onMinDelay,
            Runnable onSttFinalTimeout,
            Runnable onMaxDelay) {
        Objects.requireNonNull(handling, "handling");
        Objects.requireNonNull(effectiveMode, "effectiveMode");
        EndpointingOptions resolved = handling.resolveEndpointing(effectiveMode);
        return startEndpointing(
                speechEndAnchor,
                now,
                new EndpointingPolicy.ResolvedDelays(
                        resolved.minDelay(), resolved.maxDelay(), resolved.sttFinalTimeout()),
                onMinDelay,
                onSttFinalTimeout,
                onMaxDelay);
    }

    /** Starts an anchored endpointing window and returns the exact monotonic deadlines. */
    public Deadlines startEndpointing(
            Instant speechEndAnchor,
            Instant now,
            EndpointingPolicy.ResolvedDelays delays,
            Runnable onMinDelay,
            Runnable onSttFinalTimeout,
            Runnable onMaxDelay) {
        ensureLoopAndOpen();
        Objects.requireNonNull(delays, "delays");
        Deadlines deadlines = computeDeadlines(
                speechEndAnchor, delays.minDelay(), delays.sttFinalTimeout(), delays.maxDelay());
        startEndpointing(
                remaining(deadlines.minDeadline(), now),
                remaining(deadlines.sttFinalDeadline(), now),
                remaining(deadlines.hardDeadline(), now),
                onMinDelay,
                onSttFinalTimeout,
                onMaxDelay);
        return deadlines;
    }

    /**
     * Starts one bounded endpointing window. The STT-final deadline is minDelay plus
     * sttFinalTimeout clamped by maxDelay.
     */
    public void startEndpointing(
            EndpointingOptions options,
            Runnable onMinDelay,
            Runnable onSttFinalTimeout,
            Runnable onMaxDelay) {
        ensureLoopAndOpen();
        Objects.requireNonNull(options, "options");
        Duration rawSttFinal = options.minDelay().plus(options.sttFinalTimeout());
        Duration clampedSttFinal = rawSttFinal.compareTo(options.maxDelay()) > 0
                ? options.maxDelay()
                : rawSttFinal;
        startEndpointing(
                options.minDelay(),
                clampedSttFinal,
                options.maxDelay(),
                onMinDelay,
                onSttFinalTimeout,
                onMaxDelay);
    }

    /**
     * Starts a bounded window with caller-resolved remaining delays from end-of-speech.
     *
     * <p>Every delay is non-negative relative to the call instant so already-elapsed VAD silence
     * and inference latency are never double-counted.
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

    /** Schedules an EOT prediction timeout bounded by {@link TurnHandlingOptions#eotPredictionTimeout()}. */
    public void scheduleEotTimeout(Duration timeout, Runnable onTimeout) {
        ensureLoopAndOpen();
        Objects.requireNonNull(timeout, "timeout");
        Objects.requireNonNull(onTimeout, "onTimeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        cancelEotTimeout();
        long generation = eotTimeoutGeneration;
        eotTimeoutTask = loop.schedule(timeout, () -> {
            if (!closed && eotTimeoutGeneration == generation) {
                onTimeout.run();
            }
        });
    }

    /** Cancels any active EOT prediction timeout. */
    public void cancelEotTimeout() {
        ensureLoopAndOpen();
        eotTimeoutGeneration++;
        eotTimeoutTask = cancel(eotTimeoutTask);
    }

    /** Schedules the false-interruption recovery deadline. */
    public void scheduleFalseInterruption(Duration timeout, Runnable onTimeout) {
        ensureLoopAndOpen();
        Objects.requireNonNull(timeout, "timeout");
        Objects.requireNonNull(onTimeout, "onTimeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        cancelFalseInterruption();
        long generation = falseInterruptionGeneration;
        falseInterruptionTask = loop.schedule(timeout, () -> {
            if (!closed && falseInterruptionGeneration == generation) {
                onTimeout.run();
            }
        });
    }

    /** Cancels the pending false-interruption recovery deadline. */
    public void cancelFalseInterruption() {
        ensureLoopAndOpen();
        falseInterruptionGeneration++;
        falseInterruptionTask = cancel(falseInterruptionTask);
    }

    /** Schedules a generation-fenced preemptive-generation debounce or expiry callback. */
    public void schedulePreemptive(Duration delay, Runnable onFire) {
        ensureLoopAndOpen();
        Objects.requireNonNull(delay, "delay");
        Objects.requireNonNull(onFire, "onFire");
        if (delay.isNegative()) {
            throw new IllegalArgumentException("delay must not be negative");
        }
        cancelPreemptive();
        long generation = preemptiveGeneration;
        preemptiveTask = loop.schedule(delay, () -> {
            if (!closed && preemptiveGeneration == generation) {
                onFire.run();
            }
        });
    }

    /** Cancels any pending preemptive-generation timer. */
    public void cancelPreemptive() {
        ensureLoopAndOpen();
        preemptiveGeneration++;
        preemptiveTask = cancel(preemptiveTask);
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
        eotTimeoutGeneration++;
        falseInterruptionGeneration++;
        preemptiveGeneration++;
        awayGeneration++;
        lateFinalGeneration++;
        minDelayTask = cancel(minDelayTask);
        sttFinalTask = cancel(sttFinalTask);
        maxDelayTask = cancel(maxDelayTask);
        eotTimeoutTask = cancel(eotTimeoutTask);
        falseInterruptionTask = cancel(falseInterruptionTask);
        preemptiveTask = cancel(preemptiveTask);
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

    /** Monotonic endpointing deadlines derived from one speech-end anchor. */
    public record Deadlines(Instant minDeadline, Instant sttFinalDeadline, Instant hardDeadline) {
    }
}
