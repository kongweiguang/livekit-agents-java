/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eot.smartturn;

import java.nio.file.Path;
import java.util.Locale;

/**
 * Immutable configuration for the Smart Turn v3 local audio end-of-turn detector.
 *
 * <p>Smart Turn v3 expects 16 kHz mono audio truncated or left-padded to an 8-second window
 * ({@value #DEFAULT_MAX_WINDOW_SECONDS} s = 128,000 samples) and produces a turn-completion
 * probability in {@code [0.0, 1.0]} compared against {@link #threshold()}.
 *
 * <p><strong>Allowable model geometry:</strong> {@link #maxWindowSeconds()} is bounded to
 * {@code [1, 30]} seconds to prevent accidental memory spikes or integer overflow during sample and
 * frame arithmetic. The standard {@value #DEFAULT_MODEL_FILENAME} artifact expects a fixed 8-second
 * window (800 Whisper Log-Mel frames). Custom ONNX artifacts must declare a float input named
 * {@code input_features} with rank-3 shape {@code [batch, 80, frames]} (where {@code batch} is
 * dynamic or {@code 1} and {@code frames} is dynamic or matches {@code maxWindowSeconds * 100})
 * and a float tensor at output index {@code 0}.
 */
public record SmartTurnOptions(
        double threshold,
        int maxWindowSeconds,
        int sampleRate,
        int intraOpThreads,
        int maxConcurrentInferences,
        String expectedSha256,
        Path modelDirectory,
        Path modelFile) {

    public static final double DEFAULT_THRESHOLD = 0.5;
    public static final int DEFAULT_MAX_WINDOW_SECONDS = 8;
    public static final int MIN_MAX_WINDOW_SECONDS = 1;
    public static final int MAX_MAX_WINDOW_SECONDS = 30;
    public static final int SUPPORTED_SAMPLE_RATE = 16_000;
    public static final String DEFAULT_MODEL_FILENAME = "smart-turn-v3.2-cpu.onnx";

    /** Validates configuration invariants across all construction paths. */
    public SmartTurnOptions {
        if (!Double.isFinite(threshold) || threshold < 0.0 || threshold > 1.0) {
            throw new IllegalArgumentException(
                    "threshold must be finite and within [0.0, 1.0]: " + threshold);
        }
        if (maxWindowSeconds < MIN_MAX_WINDOW_SECONDS || maxWindowSeconds > MAX_MAX_WINDOW_SECONDS) {
            throw new IllegalArgumentException(
                    "maxWindowSeconds must be within ["
                            + MIN_MAX_WINDOW_SECONDS
                            + ", "
                            + MAX_MAX_WINDOW_SECONDS
                            + "]: "
                            + maxWindowSeconds);
        }
        if (sampleRate != SUPPORTED_SAMPLE_RATE) {
            throw new IllegalArgumentException(
                    "Smart Turn v3 only supports 16000 Hz audio: " + sampleRate);
        }
        // Fail fast on overflow before downstream extractors or buffers multiply window geometry.
        Math.multiplyExact(maxWindowSeconds, sampleRate);
        if (intraOpThreads <= 0) {
            throw new IllegalArgumentException(
                    "intraOpThreads must be positive: " + intraOpThreads);
        }
        if (maxConcurrentInferences < 1) {
            throw new IllegalArgumentException(
                    "maxConcurrentInferences must be at least 1: " + maxConcurrentInferences);
        }
        expectedSha256 = normalizeSha256(expectedSha256);
    }

    /** Returns default options suitable for local CPU inference. */
    public static SmartTurnOptions defaults() {
        return builder().build();
    }

    /** Creates a builder initialized with Smart Turn v3 defaults. */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Computes the default ONNX Runtime intra-op thread count: {@code clamp(ceil(cpus / 2), 1, 4)}.
     */
    public static int defaultIntraOpThreads() {
        int cpus = Math.max(1, Runtime.getRuntime().availableProcessors());
        return Math.max(1, Math.min((int) Math.ceil(cpus / 2.0), 4));
    }

    /**
     * Computes the default detector-wide cap on concurrent inference executions:
     * {@code clamp(cpus / 2, 1, 4)}, limiting CPU saturation and per-inference scratch allocations.
     */
    public static int defaultMaxConcurrentInferences() {
        return Math.max(1, Math.min(4, Runtime.getRuntime().availableProcessors() / 2));
    }

    /**
     * Resolves the configured model file path if either {@link #modelFile()} or
     * {@link #modelDirectory()} was supplied; otherwise returns {@code null}.
     */
    public Path resolvedModelFile() {
        if (modelFile != null) {
            return modelFile;
        }
        if (modelDirectory != null) {
            return modelDirectory.resolve(DEFAULT_MODEL_FILENAME);
        }
        return null;
    }

    /** Returns a builder pre-populated with this instance's values. */
    public Builder toBuilder() {
        return new Builder()
                .threshold(threshold)
                .maxWindowSeconds(maxWindowSeconds)
                .sampleRate(sampleRate)
                .intraOpThreads(intraOpThreads)
                .maxConcurrentInferences(maxConcurrentInferences)
                .expectedSha256(expectedSha256)
                .modelDirectory(modelDirectory)
                .modelFile(modelFile);
    }

    static String normalizeSha256(String raw) {
        if (raw == null) {
            return null;
        }
        String trimmed = raw.trim().toLowerCase(Locale.ROOT);
        if (trimmed.isEmpty()) {
            return null;
        }
        if (trimmed.length() != 64) {
            throw new IllegalArgumentException(
                    "expectedSha256 must be a 64-character hex string");
        }
        for (int i = 0; i < trimmed.length(); i++) {
            char c = trimmed.charAt(i);
            boolean hex = (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f');
            if (!hex) {
                throw new IllegalArgumentException(
                        "expectedSha256 contains non-hex character at index " + i);
            }
        }
        return trimmed;
    }

    /** Fluent builder that delegates final invariant checks to {@link SmartTurnOptions}. */
    public static final class Builder {
        private double threshold = DEFAULT_THRESHOLD;
        private int maxWindowSeconds = DEFAULT_MAX_WINDOW_SECONDS;
        private int sampleRate = SUPPORTED_SAMPLE_RATE;
        private int intraOpThreads = defaultIntraOpThreads();
        private int maxConcurrentInferences = defaultMaxConcurrentInferences();
        private String expectedSha256;
        private Path modelDirectory;
        private Path modelFile;

        private Builder() {
        }

        /** Sets the turn-completion probability threshold in {@code [0.0, 1.0]}. */
        public Builder threshold(double threshold) {
            this.threshold = threshold;
            return this;
        }

        /**
         * Sets the feature-extraction window length in seconds ({@code 1..30}).
         *
         * <p>The official {@value #DEFAULT_MODEL_FILENAME} model requires {@code 8} seconds; other
         * values are only valid for custom ONNX artifacts accepting matching or dynamic frame axes.
         */
        public Builder maxWindowSeconds(int maxWindowSeconds) {
            this.maxWindowSeconds = maxWindowSeconds;
            return this;
        }

        /** Sets the model sample rate; Smart Turn v3 supports {@value #SUPPORTED_SAMPLE_RATE} Hz only. */
        public Builder sampleRate(int sampleRate) {
            this.sampleRate = sampleRate;
            return this;
        }

        /** Sets the ONNX Runtime intra-op thread count per inference call. */
        public Builder intraOpThreads(int intraOpThreads) {
            this.intraOpThreads = intraOpThreads;
            return this;
        }

        /**
         * Sets the detector-wide maximum number of concurrent inferences (including PCM snapshot
         * and Whisper Log-Mel extraction). Must be at least {@code 1}.
         */
        public Builder maxConcurrentInferences(int maxConcurrentInferences) {
            this.maxConcurrentInferences = maxConcurrentInferences;
            return this;
        }

        /**
         * Sets an optional lowercase/uppercase 64-hex SHA-256 checksum verified before loading.
         * Passing {@code null} or blank disables the explicit load-time checksum override.
         */
        public Builder expectedSha256(String expectedSha256) {
            this.expectedSha256 = expectedSha256;
            return this;
        }

        /** Sets the directory containing {@value #DEFAULT_MODEL_FILENAME}. */
        public Builder modelDirectory(Path modelDirectory) {
            this.modelDirectory = modelDirectory;
            return this;
        }

        /** Sets an explicit ONNX model file path, overriding {@link #modelDirectory(Path)}. */
        public Builder modelFile(Path modelFile) {
            this.modelFile = modelFile;
            return this;
        }

        /** Validates and constructs an immutable {@link SmartTurnOptions} instance. */
        public SmartTurnOptions build() {
            return new SmartTurnOptions(
                    threshold,
                    maxWindowSeconds,
                    sampleRate,
                    intraOpThreads,
                    maxConcurrentInferences,
                    expectedSha256,
                    modelDirectory,
                    modelFile);
        }
    }
}
