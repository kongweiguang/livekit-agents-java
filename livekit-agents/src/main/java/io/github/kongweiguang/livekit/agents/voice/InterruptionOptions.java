/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

import java.time.Duration;
import java.util.Objects;

/**
 * Immutable barge-in, false-interruption recovery, and backchannel suppression policy.
 */
public record InterruptionOptions(
        boolean enabled,
        Duration minDuration,
        int minWords,
        boolean discardAudioIfUninterruptible,
        boolean resumeFalseInterruption,
        Duration falseInterruptionTimeout,
        Duration backchannelBoundaryStart,
        Duration backchannelBoundaryEnd) {

    public InterruptionOptions {
        Objects.requireNonNull(minDuration, "minDuration");
        Objects.requireNonNull(falseInterruptionTimeout, "falseInterruptionTimeout");
        Objects.requireNonNull(backchannelBoundaryStart, "backchannelBoundaryStart");
        Objects.requireNonNull(backchannelBoundaryEnd, "backchannelBoundaryEnd");
        if (minDuration.isNegative()) {
            throw new IllegalArgumentException("minDuration must not be negative");
        }
        if (minWords < 0) {
            throw new IllegalArgumentException("minWords must not be negative");
        }
        if (falseInterruptionTimeout.isNegative()) {
            throw new IllegalArgumentException("falseInterruptionTimeout must not be negative");
        }
        if (backchannelBoundaryStart.isNegative() || backchannelBoundaryEnd.isNegative()) {
            throw new IllegalArgumentException("backchannelBoundary durations must not be negative");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static InterruptionOptions defaults() {
        return builder().build();
    }

    public Builder toBuilder() {
        return new Builder()
                .enabled(enabled)
                .minDuration(minDuration)
                .minWords(minWords)
                .discardAudioIfUninterruptible(discardAudioIfUninterruptible)
                .resumeFalseInterruption(resumeFalseInterruption)
                .falseInterruptionTimeout(falseInterruptionTimeout)
                .backchannelBoundary(backchannelBoundaryStart, backchannelBoundaryEnd);
    }

    public static final class Builder {
        private boolean enabled = true;
        private Duration minDuration = Duration.ofMillis(500);
        private int minWords;
        private boolean discardAudioIfUninterruptible;
        private boolean resumeFalseInterruption;
        private Duration falseInterruptionTimeout = Duration.ofSeconds(2);
        private Duration backchannelBoundaryStart = Duration.ofSeconds(1);
        private Duration backchannelBoundaryEnd = Duration.ofSeconds(1);

        private Builder() {
        }

        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        public Builder minDuration(Duration minDuration) {
            this.minDuration = Objects.requireNonNull(minDuration, "minDuration");
            return this;
        }

        public Builder minWords(int minWords) {
            this.minWords = minWords;
            return this;
        }

        public Builder discardAudioIfUninterruptible(boolean discard) {
            this.discardAudioIfUninterruptible = discard;
            return this;
        }

        /** Enables pausing playout on ambiguous overlap and resuming if silence returns. */
        public Builder resumeFalseInterruption(boolean resumeFalseInterruption) {
            this.resumeFalseInterruption = resumeFalseInterruption;
            return this;
        }

        public Builder falseInterruptionTimeout(Duration falseInterruptionTimeout) {
            this.falseInterruptionTimeout = Objects.requireNonNull(
                    falseInterruptionTimeout, "falseInterruptionTimeout");
            return this;
        }

        public Builder backchannelBoundary(Duration start, Duration end) {
            this.backchannelBoundaryStart = Objects.requireNonNull(start, "start");
            this.backchannelBoundaryEnd = Objects.requireNonNull(end, "end");
            return this;
        }

        public InterruptionOptions build() {
            return new InterruptionOptions(
                    enabled,
                    minDuration,
                    minWords,
                    discardAudioIfUninterruptible,
                    resumeFalseInterruption,
                    falseInterruptionTimeout,
                    backchannelBoundaryStart,
                    backchannelBoundaryEnd);
        }
    }
}
