/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

import java.time.Duration;
import java.util.Objects;

/**
 * Immutable barge-in, false-interruption recovery, and backchannel suppression policy.
 *
 * <p><strong>Candidate timing &amp; explicit intent:</strong> When reliable VAD is present,
 * {@link #minDuration()} is evaluated strictly against VAD-reported speech duration (wall-clock
 * silence never inflates it). Short recognized acknowledgements (e.g. "嗯", "uh-huh") are
 * classified as backchannels and discarded even when below {@link #minDuration()} or
 * {@link #minWords()} once speech ends. Conversely, explicit interruption phrases (e.g. "stop",
 * "wait", "停", "等一下") bypass {@link #minWords()} suppression and confirm interruption
 * immediately once {@link #minDuration()} is satisfied.
 *
 * <p><strong>False-interruption recovery:</strong> When {@link #resumeFalseInterruption()} is
 * enabled, ambiguous overlap pauses playout instead of aborting the active speech generation and
 * starts a {@link #falseInterruptionTimeout()} deadline. If speech ends as silence or a
 * backchannel (or the turn is cleared/completes empty), playback resumes. If speech continues past
 * the sustained threshold or a substantive transcript arrives, the candidate upgrades to a
 * confirmed barge-in.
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

        /** Enables or disables automatic user barge-in. Programmatic interruption is unaffected. */
        public Builder enabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        /**
         * Sets the minimum continuous speech duration before barge-in or candidate pausing triggers.
         * Defaults to 500 ms; must not be negative.
         */
        public Builder minDuration(Duration minDuration) {
            this.minDuration = Objects.requireNonNull(minDuration, "minDuration");
            return this;
        }

        /**
         * Sets the minimum spoken word count (Latin words or CJK code points) required for ordinary
         * barge-in. Explicit interruption vocabulary bypasses this threshold so single-word
         * commands like "stop" or "停" still interrupt. Defaults to {@code 0}.
         */
        public Builder minWords(int minWords) {
            this.minWords = minWords;
            return this;
        }

        /** Drops buffered user audio captured while an uninterruptible assistant speech is playing. */
        public Builder discardAudioIfUninterruptible(boolean discard) {
            this.discardAudioIfUninterruptible = discard;
            return this;
        }

        /**
         * Enables pausing playout on ambiguous overlap and resuming if silence, a backchannel, or
         * an empty/cleared turn resolves the candidate before {@link #falseInterruptionTimeout()}.
         */
        public Builder resumeFalseInterruption(boolean resumeFalseInterruption) {
            this.resumeFalseInterruption = resumeFalseInterruption;
            return this;
        }

        /**
         * Sets how long a paused candidate waits for transcript/silence resolution before deciding
         * to resume (when silent/backchannel) or confirm (when still speaking or substantive).
         * Defaults to 2 s; must not be negative.
         */
        public Builder falseInterruptionTimeout(Duration falseInterruptionTimeout) {
            this.falseInterruptionTimeout = Objects.requireNonNull(
                    falseInterruptionTimeout, "falseInterruptionTimeout");
            return this;
        }

        /**
         * Configures leading ({@code start}) and trailing ({@code end}) boundary windows around
         * assistant playback during which short ambiguous overlaps are treated conservatively as
         * potential backchannels rather than confirmed interruptions. Defaults to 1 s each.
         */
        public Builder backchannelBoundary(Duration start, Duration end) {
            this.backchannelBoundaryStart = Objects.requireNonNull(start, "start");
            this.backchannelBoundaryEnd = Objects.requireNonNull(end, "end");
            return this;
        }

        /** Builds an immutable {@link InterruptionOptions} instance. */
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
