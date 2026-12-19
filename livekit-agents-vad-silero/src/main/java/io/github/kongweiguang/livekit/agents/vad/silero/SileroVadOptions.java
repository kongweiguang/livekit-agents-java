/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.vad.silero;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;

/**
 * Immutable configuration for {@link SileroVad}.
 *
 * <p>Defaults align with streaming EOT inference: 16 kHz model inference, 50 ms minimum speech,
 * 250 ms minimum silence, 0.5 activation threshold, and a {@code max(activation - 0.15, 0.01)}
 * deactivation threshold. Audio buffering and pre-roll retention are owned by the shared core ring
 * buffer rather than Silero. Validation lives in the compact constructor so every construction path
 * shares the same invariants.
 */
public record SileroVadOptions(
        int sampleRate,
        Duration minSpeechDuration,
        Duration minSilenceDuration,
        float activationThreshold,
        float deactivationThreshold,
        boolean forceCpu,
        Path onnxFilePath) {

    public static final int SUPPORTED_SAMPLE_RATE_8K = 8000;
    public static final int SUPPORTED_SAMPLE_RATE_16K = 16000;
    public static final int DEFAULT_SAMPLE_RATE = SUPPORTED_SAMPLE_RATE_16K;
    public static final long DEFAULT_MIN_SPEECH_MILLIS = 50L;
    public static final long DEFAULT_MIN_SILENCE_MILLIS = 250L;
    public static final float DEFAULT_ACTIVATION_THRESHOLD = 0.5f;

    /** Validates every invariant that the stream state machine relies on. */
    public SileroVadOptions {
        if (sampleRate != SUPPORTED_SAMPLE_RATE_8K && sampleRate != SUPPORTED_SAMPLE_RATE_16K) {
            throw new IllegalArgumentException(
                    "Silero VAD only supports 8KHz and 16KHz sample rates: " + sampleRate);
        }
        requireNonNegative(minSpeechDuration, "minSpeechDuration");
        requireNonNegative(minSilenceDuration, "minSilenceDuration");
        if (!Float.isFinite(activationThreshold)
                || activationThreshold <= 0.0f
                || activationThreshold > 1.0f) {
            throw new IllegalArgumentException(
                    "activationThreshold must be greater than 0.0 and at most 1.0");
        }
        if (!Float.isFinite(deactivationThreshold)
                || deactivationThreshold <= 0.0f
                || deactivationThreshold > 1.0f) {
            throw new IllegalArgumentException(
                    "deactivationThreshold must be greater than 0.0 and at most 1.0");
        }
        if (deactivationThreshold > activationThreshold) {
            throw new IllegalArgumentException(
                    "deactivationThreshold must not exceed activationThreshold");
        }
        if (onnxFilePath != null) {
            if (!Files.exists(onnxFilePath)) {
                throw new IllegalArgumentException(
                        "Silero VAD model file not found: " + onnxFilePath);
            }
            if (!Files.isRegularFile(onnxFilePath)) {
                throw new IllegalArgumentException(
                        "Silero VAD model path is not a file: " + onnxFilePath);
            }
        }
    }

    /** Returns the Python-compatible default options. */
    public static SileroVadOptions defaults() {
        float activation = DEFAULT_ACTIVATION_THRESHOLD;
        float deactivation = defaultDeactivationThreshold(activation);
        return new SileroVadOptions(
                DEFAULT_SAMPLE_RATE,
                Duration.ofMillis(DEFAULT_MIN_SPEECH_MILLIS),
                Duration.ofMillis(DEFAULT_MIN_SILENCE_MILLIS),
                activation,
                deactivation,
                true,
                null);
    }

    /** Creates a builder pre-populated with the Python-compatible defaults. */
    public static Builder builder() {
        return new Builder();
    }

    /** Computes the hysteresis exit threshold used when the caller supplies no explicit value. */
    public static float defaultDeactivationThreshold(float activationThreshold) {
        return Math.max(activationThreshold - 0.15f, 0.01f);
    }

    private static void requireNonNegative(Duration duration, String name) {
        Objects.requireNonNull(duration, name);
        if (duration.isNegative()) {
            throw new IllegalArgumentException(name + " must not be negative");
        }
    }

    /** Ergonomic builder that defers exact validation to {@link SileroVadOptions}. */
    public static final class Builder {
        private int sampleRate = DEFAULT_SAMPLE_RATE;
        private Duration minSpeechDuration = Duration.ofMillis(DEFAULT_MIN_SPEECH_MILLIS);
        private Duration minSilenceDuration = Duration.ofMillis(DEFAULT_MIN_SILENCE_MILLIS);
        private float activationThreshold = DEFAULT_ACTIVATION_THRESHOLD;
        private Float deactivationThreshold;
        private boolean forceCpu = true;
        private Path onnxFilePath;

        /** Sets the model inference sample rate ({@code 8000} or {@code 16000} Hz). */
        public Builder sampleRate(int sampleRate) {
            this.sampleRate = sampleRate;
            return this;
        }

        /** Sets the minimum continuous speech duration before emitting {@code START_OF_SPEECH}. */
        public Builder minSpeechDuration(Duration minSpeechDuration) {
            this.minSpeechDuration = Objects.requireNonNull(minSpeechDuration, "minSpeechDuration");
            return this;
        }

        /** Sets the minimum continuous silence duration before emitting {@code END_OF_SPEECH}. */
        public Builder minSilenceDuration(Duration minSilenceDuration) {
            this.minSilenceDuration = Objects.requireNonNull(minSilenceDuration, "minSilenceDuration");
            return this;
        }

        /** Accepts a double for ergonomic literals while storing the model's float threshold. */
        public Builder activationThreshold(double activationThreshold) {
            if (!Double.isFinite(activationThreshold)) {
                throw new IllegalArgumentException("activationThreshold must be finite");
            }
            this.activationThreshold = (float) activationThreshold;
            return this;
        }

        /** Accepts an explicit deactivation threshold; otherwise it is derived from activation. */
        public Builder deactivationThreshold(double deactivationThreshold) {
            if (!Double.isFinite(deactivationThreshold)) {
                throw new IllegalArgumentException("deactivationThreshold must be finite");
            }
            this.deactivationThreshold = (float) deactivationThreshold;
            return this;
        }

        /** When {@code true}, forces ONNX Runtime execution on CPU. */
        public Builder forceCpu(boolean forceCpu) {
            this.forceCpu = forceCpu;
            return this;
        }

        /** Sets a custom ONNX model file path instead of the bundled Silero v5 resource. */
        public Builder onnxFilePath(Path onnxFilePath) {
            this.onnxFilePath = onnxFilePath;
            return this;
        }

        /** Validates and builds an immutable {@link SileroVadOptions} instance. */
        public SileroVadOptions build() {
            float deactivation = deactivationThreshold != null
                    ? deactivationThreshold
                    : defaultDeactivationThreshold(activationThreshold);
            return new SileroVadOptions(
                    sampleRate,
                    minSpeechDuration,
                    minSilenceDuration,
                    activationThreshold,
                    deactivation,
                    forceCpu,
                    onnxFilePath);
        }
    }
}
