/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

import java.time.Duration;
import java.util.Objects;

/** Immutable barge-in policy; per-agent and per-speech settings can further restrict it. */
public record InterruptionOptions(
        boolean enabled,
        Duration minDuration,
        int minWords,
        boolean discardAudioIfUninterruptible) {

    public InterruptionOptions {
        Objects.requireNonNull(minDuration, "minDuration");
        if (minDuration.isNegative()) {
            throw new IllegalArgumentException("minDuration must not be negative");
        }
        if (minWords < 0) {
            throw new IllegalArgumentException("minWords must not be negative");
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
                .discardAudioIfUninterruptible(discardAudioIfUninterruptible);
    }

    public static final class Builder {
        private boolean enabled = true;
        private Duration minDuration = Duration.ofMillis(500);
        private int minWords;
        private boolean discardAudioIfUninterruptible;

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

        public InterruptionOptions build() {
            return new InterruptionOptions(
                    enabled, minDuration, minWords, discardAudioIfUninterruptible);
        }
    }
}
