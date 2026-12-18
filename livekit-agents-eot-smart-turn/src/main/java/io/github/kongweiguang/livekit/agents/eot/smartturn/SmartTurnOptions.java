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
 */
public record SmartTurnOptions(
        double threshold,
        int maxWindowSeconds,
        int sampleRate,
        int intraOpThreads,
        String expectedSha256,
        Path modelDirectory,
        Path modelFile) {

    public static final double DEFAULT_THRESHOLD = 0.5;
    public static final int DEFAULT_MAX_WINDOW_SECONDS = 8;
    public static final int SUPPORTED_SAMPLE_RATE = 16_000;
    public static final String DEFAULT_MODEL_FILENAME = "smart-turn-v3.2-cpu.onnx";

    /** Validates configuration invariants across all construction paths. */
    public SmartTurnOptions {
        if (!Double.isFinite(threshold) || threshold < 0.0 || threshold > 1.0) {
            throw new IllegalArgumentException(
                    "threshold must be finite and within [0.0, 1.0]: " + threshold);
        }
        if (maxWindowSeconds <= 0) {
            throw new IllegalArgumentException(
                    "maxWindowSeconds must be positive: " + maxWindowSeconds);
        }
        if (sampleRate != SUPPORTED_SAMPLE_RATE) {
            throw new IllegalArgumentException(
                    "Smart Turn v3 only supports 16000 Hz audio: " + sampleRate);
        }
        if (intraOpThreads <= 0) {
            throw new IllegalArgumentException(
                    "intraOpThreads must be positive: " + intraOpThreads);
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
        private String expectedSha256;
        private Path modelDirectory;
        private Path modelFile;

        private Builder() {
        }

        public Builder threshold(double threshold) {
            this.threshold = threshold;
            return this;
        }

        public Builder maxWindowSeconds(int maxWindowSeconds) {
            this.maxWindowSeconds = maxWindowSeconds;
            return this;
        }

        public Builder sampleRate(int sampleRate) {
            this.sampleRate = sampleRate;
            return this;
        }

        public Builder intraOpThreads(int intraOpThreads) {
            this.intraOpThreads = intraOpThreads;
            return this;
        }

        public Builder expectedSha256(String expectedSha256) {
            this.expectedSha256 = expectedSha256;
            return this;
        }

        public Builder modelDirectory(Path modelDirectory) {
            this.modelDirectory = modelDirectory;
            return this;
        }

        public Builder modelFile(Path modelFile) {
            this.modelFile = modelFile;
            return this;
        }

        public SmartTurnOptions build() {
            return new SmartTurnOptions(
                    threshold,
                    maxWindowSeconds,
                    sampleRate,
                    intraOpThreads,
                    expectedSha256,
                    modelDirectory,
                    modelFile);
        }
    }
}
