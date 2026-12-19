/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import java.time.Duration;
import java.util.Objects;

/**
 * Bounded exponential moving average (EMA) endpointing delay adapter.
 *
 * <p>Learns {@code minDelay} from intra-turn user hesitations and false-EOT immediate
 * interruptions while leaving {@code maxDelay} fixed as the hard upper bound. Any learned value
 * is strictly clamped within {@code [minDelayFloor, maxDelay]}.
 */
public final class DynamicEndpointing {
    static final Duration AGENT_SPEECH_LEADING_SILENCE_GRACE_PERIOD = Duration.ofMillis(250);
    private static final double NANOS_PER_SECOND = 1_000_000_000.0;

    private Duration minDelayFloor;
    private Duration maxDelay;
    private double alpha;
    private double filteredSeconds;

    private Duration utteranceStartedAt;
    private Duration utteranceEndedAt;
    private Duration agentSpeechStartedAt;
    private Duration agentSpeechEndedAt;
    private boolean agentSpeaking;
    private boolean speaking;
    private boolean overlapping;

    public DynamicEndpointing(EndpointingOptions options) {
        this(
                Objects.requireNonNull(options, "options").minDelay(),
                options.maxDelay(),
                options.alpha());
    }

    public DynamicEndpointing(Duration minDelayFloor, Duration maxDelay, double alpha) {
        this.minDelayFloor = requireNonNegative(minDelayFloor, "minDelayFloor");
        this.maxDelay = requireNonNegative(maxDelay, "maxDelay");
        if (maxDelay.compareTo(minDelayFloor) < 0) {
            throw new IllegalArgumentException(
                    "maxDelay must be greater than or equal to minDelayFloor");
        }
        this.alpha = requireValidAlpha(alpha);
        this.filteredSeconds = toSeconds(minDelayFloor);
    }

    /** Returns the current learned minimum endpointing delay clamped in {@code [floor, maxDelay]}. */
    public Duration minDelay() {
        double minSeconds = toSeconds(minDelayFloor);
        double maxSeconds = toSeconds(maxDelay);
        double clamped = clamp(filteredSeconds, minSeconds, maxSeconds);
        long nanos = Math.round(clamped * NANOS_PER_SECOND);
        Duration resolved = Duration.ofNanos(Math.max(0L, nanos));
        if (resolved.compareTo(minDelayFloor) < 0) {
            return minDelayFloor;
        }
        if (resolved.compareTo(maxDelay) > 0) {
            return maxDelay;
        }
        return resolved;
    }

    public Duration minDelayFloor() {
        return minDelayFloor;
    }

    public Duration maxDelay() {
        return maxDelay;
    }

    public double alpha() {
        return alpha;
    }

    public boolean overlapping() {
        return overlapping;
    }

    /** Gap between previous user speech end and current user speech start, or zero if unknown. */
    public Duration betweenUtteranceDelay() {
        if (utteranceEndedAt == null || utteranceStartedAt == null) {
            return Duration.ZERO;
        }
        Duration gap = utteranceStartedAt.minus(utteranceEndedAt);
        return gap.isNegative() ? Duration.ZERO : gap;
    }

    /** Gap between previous user speech end and agent speech start, or zero if unknown. */
    public Duration betweenTurnDelay() {
        if (agentSpeechStartedAt == null || utteranceEndedAt == null) {
            return Duration.ZERO;
        }
        Duration gap = agentSpeechStartedAt.minus(utteranceEndedAt);
        return gap.isNegative() ? Duration.ZERO : gap;
    }

    /** Returns {@code [turnDelay, interruptionDelay]} for immediate-interruption classification. */
    public Duration[] immediateInterruptionDelay() {
        if (utteranceStartedAt == null || agentSpeechStartedAt == null) {
            return new Duration[] {Duration.ZERO, Duration.ZERO};
        }
        Duration turnDelay = betweenTurnDelay();
        Duration utteranceGap = betweenUtteranceDelay();
        Duration interruptionDelay = utteranceGap.minus(turnDelay).abs();
        return new Duration[] {turnDelay, interruptionDelay};
    }

    /** Records agent speech onset and excludes pre-agent overlap from intra-turn pause learning. */
    public void onStartOfAgentSpeech(Duration startedAt) {
        Objects.requireNonNull(startedAt, "startedAt");
        if (!agentSpeaking
                && speaking
                && utteranceStartedAt != null
                && utteranceEndedAt != null
                && utteranceEndedAt.compareTo(utteranceStartedAt) < 0) {
            utteranceEndedAt = startedAt.minusMillis(1);
        }
        agentSpeechStartedAt = startedAt;
        agentSpeechEndedAt = null;
        agentSpeaking = true;
        overlapping = speaking;
    }

    /** Retains agent speech boundaries until the next user utterance closes so cross-turn pauses are skipped. */
    public void onEndOfAgentSpeech(Duration endedAt) {
        Objects.requireNonNull(endedAt, "endedAt");
        if (agentSpeaking) {
            agentSpeechEndedAt = endedAt;
        }
        agentSpeaking = false;
        overlapping = false;
    }

    /** Marks start of a user utterance; deduplicates repeated overlap notifications. */
    public void onStartOfSpeech(Duration startedAt, boolean overlapping) {
        Objects.requireNonNull(startedAt, "startedAt");
        if (this.overlapping) {
            return;
        }
        utteranceStartedAt = startedAt;
        this.overlapping = overlapping;
        speaking = true;
    }

    /**
     * Completes a user utterance and updates the bounded EMA when the preceding pause reflects
     * either an intra-turn hesitation or an immediate false-EOT interruption.
     *
     * @param endedAt monotonic timestamp when user speech ended
     * @param interruption {@code Boolean.FALSE} if confirmed non-interruption (e.g. backchannel),
     *     {@code Boolean.TRUE} if interruption, or {@code null} when not specified
     */
    public void onEndOfSpeech(Duration endedAt, Boolean interruption) {
        Objects.requireNonNull(endedAt, "endedAt");
        if (Boolean.FALSE.equals(interruption) && overlapping) {
            if (utteranceStartedAt != null
                    && agentSpeechStartedAt != null
                    && utteranceStartedAt
                            .minus(agentSpeechStartedAt)
                            .abs()
                            .compareTo(AGENT_SPEECH_LEADING_SILENCE_GRACE_PERIOD) < 0) {
                // Within agent leading-silence grace period: user started before hearing agent.
            } else {
                overlapping = false;
                speaking = false;
                utteranceStartedAt = null;
                utteranceEndedAt = null;
                return;
            }
        }

        boolean isInterruption =
                overlapping || (agentSpeechStartedAt != null && agentSpeechEndedAt == null);
        Duration currentMinDelay = minDelay();
        Duration pause = betweenUtteranceDelay();

        if (isInterruption) {
            Duration[] delays = immediateInterruptionDelay();
            Duration turnDelay = delays[0];
            Duration interruptionDelay = delays[1];
            if (!interruptionDelay.isZero()
                    && interruptionDelay.compareTo(currentMinDelay) <= 0
                    && !turnDelay.isZero()
                    && turnDelay.compareTo(maxDelay) <= 0
                    && !pause.isZero()
                    && pause.compareTo(maxDelay) <= 0) {
                applySample(pause);
            }
        } else if (!pause.isZero()
                && pause.compareTo(maxDelay) <= 0
                && agentSpeechEndedAt == null
                && agentSpeechStartedAt == null) {
            applySample(pause);
        }

        utteranceEndedAt = endedAt;
        if (!agentSpeaking) {
            agentSpeechStartedAt = null;
            agentSpeechEndedAt = null;
        }
        speaking = false;
        overlapping = false;
    }

    /** Updates floor, ceiling, and smoothing weight while preserving bounded invariant. */
    public void updateOptions(EndpointingOptions options) {
        Objects.requireNonNull(options, "options");
        this.minDelayFloor = options.minDelay();
        this.maxDelay = options.maxDelay();
        this.alpha = options.alpha();
        this.filteredSeconds = clamp(
                this.filteredSeconds, toSeconds(minDelayFloor), toSeconds(maxDelay));
    }

    /** Resets learned state back to {@link #minDelayFloor()}. */
    public void reset() {
        filteredSeconds = toSeconds(minDelayFloor);
        utteranceStartedAt = null;
        utteranceEndedAt = null;
        agentSpeechStartedAt = null;
        agentSpeechEndedAt = null;
        agentSpeaking = false;
        speaking = false;
        overlapping = false;
    }

    private void applySample(Duration sample) {
        double sampleSeconds = toSeconds(sample);
        double minSeconds = toSeconds(minDelayFloor);
        double maxSeconds = toSeconds(maxDelay);
        filteredSeconds = alpha * filteredSeconds + (1.0 - alpha) * sampleSeconds;
        filteredSeconds = clamp(filteredSeconds, minSeconds, maxSeconds);
    }

    private static double toSeconds(Duration duration) {
        return duration.getSeconds() + duration.getNano() / NANOS_PER_SECOND;
    }

    private static double clamp(double value, double min, double max) {
        if (value < min) {
            return min;
        }
        return Math.min(value, max);
    }

    private static Duration requireNonNegative(Duration value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isNegative()) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
        return value;
    }

    private static double requireValidAlpha(double alpha) {
        if (!Double.isFinite(alpha) || alpha < 0.0 || alpha > 1.0) {
            throw new IllegalArgumentException("alpha must be between 0.0 and 1.0");
        }
        return alpha;
    }
}
