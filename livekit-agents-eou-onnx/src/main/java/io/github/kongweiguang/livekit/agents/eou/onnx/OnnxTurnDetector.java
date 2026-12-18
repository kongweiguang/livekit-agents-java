/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eou.onnx;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.eou.onnx.internal.InferenceBackend;
import io.github.kongweiguang.livekit.agents.eou.onnx.internal.LanguageThresholds;
import io.github.kongweiguang.livekit.agents.eou.onnx.internal.OrtInferenceBackend;
import io.github.kongweiguang.livekit.agents.eou.onnx.internal.Qwen2BpeTokenizer;
import io.github.kongweiguang.livekit.agents.eou.onnx.internal.TurnDetectorPrompt;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * On-device LiveKit Turn Detector backed by the Qwen2 ONNX model.
 *
 * <p>Loads {@code onnx/model_q8.onnx} (or flattened {@code model_q8.onnx}), {@code tokenizer.json},
 * and {@code languages.json} from a local directory with zero network access. Construction is
 * explicit; callers opt into {@link TurnDetectorModelDownloader} or
 * {@link #downloadAndLoad(ModelType, Path)} when files must be fetched first.
 *
 * <p>The predictor reproduces the Python plugin's last-six-turn normalization, ChatML formatting,
 * 128-token left-truncated ByteLevel BPE encoding, and per-language unlikely thresholds. Inference
 * runs against the shared thread-safe ONNX session while closing all native handles per call.
 */
public final class OnnxTurnDetector implements TurnDetector, AutoCloseable {
    public static final int MAX_HISTORY_TOKENS = Qwen2BpeTokenizer.MAX_HISTORY_TOKENS;
    public static final int MAX_HISTORY_TURNS = TurnDetectorPrompt.MAX_HISTORY_TURNS;
    private static final double DEFAULT_UNLIKELY_THRESHOLD = 0.5;
    private static final double NEUTRAL_PROBABILITY = 0.5;

    private final Qwen2BpeTokenizer tokenizer;
    private final InferenceBackend backend;
    private final LanguageThresholds thresholds;
    private final Double customUnlikelyThreshold;
    private final ReentrantReadWriteLock inferenceLock = new ReentrantReadWriteLock();
    private final AtomicBoolean closed = new AtomicBoolean();

    private OnnxTurnDetector(
            Qwen2BpeTokenizer tokenizer,
            InferenceBackend backend,
            LanguageThresholds thresholds,
            Double customUnlikelyThreshold) {
        this.tokenizer = Objects.requireNonNull(tokenizer, "tokenizer");
        this.backend = Objects.requireNonNull(backend, "backend");
        this.thresholds = Objects.requireNonNull(thresholds, "thresholds");
        validateCustomThreshold(customUnlikelyThreshold);
        this.customUnlikelyThreshold = customUnlikelyThreshold;
    }

    /** Loads a model directory containing the ONNX file, tokenizer.json, and languages.json. */
    public static OnnxTurnDetector fromDirectory(Path modelDirectory) throws IOException {
        return builder().modelDirectory(modelDirectory).build();
    }

    /** Returns a builder for explicit directory loading and option overrides. */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Downloads the requested model revision into {@code cacheRoot/<revision>} (reusing
     * {@code cacheRoot} directly when it already ends with that revision) and loads it.
     */
    public static OnnxTurnDetector downloadAndLoad(ModelType modelType, Path cacheRoot)
            throws IOException {
        return downloadAndLoad(
                modelType,
                cacheRoot,
                TurnDetectorModelDownloader.defaults(),
                CancellationToken.none());
    }

    /** Overload accepting a preconfigured downloader (for example a mirror base URL). */
    public static OnnxTurnDetector downloadAndLoad(
            ModelType modelType, Path cacheRoot, TurnDetectorModelDownloader downloader)
            throws IOException {
        return downloadAndLoad(modelType, cacheRoot, downloader, CancellationToken.none());
    }

    /** Full download-and-load factory honoring a caller cancellation token. */
    public static OnnxTurnDetector downloadAndLoad(
            ModelType modelType,
            Path cacheRoot,
            TurnDetectorModelDownloader downloader,
            CancellationToken cancellationToken)
            throws IOException {
        Objects.requireNonNull(modelType, "modelType");
        Objects.requireNonNull(cacheRoot, "cacheRoot");
        Objects.requireNonNull(downloader, "downloader");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        Path target = resolveDownloadTarget(cacheRoot, modelType);
        downloader.download(modelType, target, cancellationToken);
        return fromDirectory(target);
    }

    /**
     * Package-private seam used by tests to drive prompt/tokenization/lifecycle with a stub
     * backend while keeping the public API free of internal ONNX implementation types.
     */
    static OnnxTurnDetector forTesting(
            Qwen2BpeTokenizer tokenizer,
            InferenceBackend backend,
            LanguageThresholds thresholds,
            Double customUnlikelyThreshold) {
        return new OnnxTurnDetector(tokenizer, backend, thresholds, customUnlikelyThreshold);
    }

    @Override
    public double predictEndOfTurn(
            ChatContext chatContext, String language, CancellationToken cancellationToken) {
        Objects.requireNonNull(chatContext, "chatContext");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        cancellationToken.throwIfCancelled();
        ensureOpen();

        String prompt = TurnDetectorPrompt.formatChatContext(chatContext);
        if (prompt.isEmpty()) {
            cancellationToken.throwIfCancelled();
            return NEUTRAL_PROBABILITY;
        }
        long[] inputIds = tokenizer.encodeForModel(prompt);
        if (inputIds.length == 0) {
            cancellationToken.throwIfCancelled();
            return NEUTRAL_PROBABILITY;
        }

        double raw;
        inferenceLock.readLock().lock();
        try {
            ensureOpen();
            cancellationToken.throwIfCancelled();
            try {
                raw = backend.predict(inputIds);
            } catch (RuntimeException | Error failure) {
                throw failure;
            } catch (Exception failure) {
                throw new IllegalStateException("Turn detector inference failed", failure);
            }
        } finally {
            inferenceLock.readLock().unlock();
        }
        cancellationToken.throwIfCancelled();
        if (!Double.isFinite(raw)) {
            throw new IllegalStateException(
                    "Turn detector returned a non-finite probability: " + raw);
        }
        if (raw < 0.0) {
            return 0.0;
        }
        if (raw > 1.0) {
            return 1.0;
        }
        return raw;
    }

    /** Returns the custom override if configured, otherwise the language's JSON threshold. */
    @Override
    public double unlikelyThreshold(String language) {
        if (customUnlikelyThreshold != null) {
            return customUnlikelyThreshold;
        }
        Double threshold = thresholds.find(language);
        return threshold != null ? threshold : DEFAULT_UNLIKELY_THRESHOLD;
    }

    /**
     * Reports whether the language is listed in {@code languages.json}; a configured custom
     * threshold makes any non-blank language supported because it no longer needs the table.
     */
    @Override
    public boolean supportsLanguage(String language) {
        if (language == null || language.isBlank()) {
            return false;
        }
        if (customUnlikelyThreshold != null) {
            return true;
        }
        return thresholds.find(language) != null;
    }

    /** Releases the ONNX session after waiting for in-flight predictions; idempotent. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        inferenceLock.writeLock().lock();
        try {
            backend.close();
        } finally {
            inferenceLock.writeLock().unlock();
        }
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException("OnnxTurnDetector is closed");
        }
    }

    private static Path resolveDownloadTarget(Path cacheRoot, ModelType modelType) {
        Path fileName = cacheRoot.getFileName();
        if (fileName != null && fileName.toString().equals(modelType.revision())) {
            return cacheRoot;
        }
        return cacheRoot.resolve(modelType.revision());
    }

    private static void validateCustomThreshold(Double threshold) {
        if (threshold != null
                && (!Double.isFinite(threshold) || threshold < 0.0 || threshold > 1.0)) {
            throw new IllegalArgumentException(
                    "unlikelyThreshold must be between 0.0 and 1.0");
        }
    }

    /** Resolves the canonical nested ONNX path first, then the flattened convenience layout. */
    private static Path resolveModelPath(Path modelDirectory) throws IOException {
        Path nested = modelDirectory.resolve("onnx").resolve(ModelType.ONNX_FILENAME);
        if (Files.isRegularFile(nested)) {
            return nested;
        }
        Path flat = modelDirectory.resolve(ModelType.ONNX_FILENAME);
        if (Files.isRegularFile(flat)) {
            return flat;
        }
        throw new FileNotFoundException(
                "Turn detector ONNX model not found: expected " + nested + " or " + flat);
    }

    /** Fluent builder that validates options eagerly and loads files on {@link #build()}. */
    public static final class Builder {
        private Path modelDirectory;
        private Double unlikelyThreshold;
        private Integer intraOpThreads;

        public Builder modelDirectory(Path modelDirectory) {
            this.modelDirectory = modelDirectory;
            return this;
        }

        public Builder unlikelyThreshold(double unlikelyThreshold) {
            validateCustomThreshold(unlikelyThreshold);
            this.unlikelyThreshold = unlikelyThreshold;
            return this;
        }

        public Builder intraOpThreads(int intraOpThreads) {
            if (intraOpThreads <= 0) {
                throw new IllegalArgumentException("intraOpThreads must be positive");
            }
            this.intraOpThreads = intraOpThreads;
            return this;
        }

        public OnnxTurnDetector build() throws IOException {
            if (modelDirectory == null) {
                throw new IllegalStateException("modelDirectory must be set");
            }
            if (!Files.isDirectory(modelDirectory)) {
                throw new IOException(
                        "Model directory does not exist or is not a directory: "
                                + modelDirectory);
            }
            Path onnxPath = resolveModelPath(modelDirectory);
            Path tokenizerPath = modelDirectory.resolve(ModelType.TOKENIZER_FILENAME);
            if (!Files.isRegularFile(tokenizerPath)) {
                throw new FileNotFoundException(
                        "Turn detector tokenizer file not found: " + tokenizerPath);
            }
            Path languagesPath = modelDirectory.resolve(ModelType.LANGUAGES_FILENAME);
            if (!Files.isRegularFile(languagesPath)) {
                throw new FileNotFoundException(
                        "Turn detector languages file not found: " + languagesPath);
            }
            Qwen2BpeTokenizer tokenizer = Qwen2BpeTokenizer.fromTokenizerJson(tokenizerPath);
            LanguageThresholds thresholds = LanguageThresholds.fromPath(languagesPath);
            int threads = intraOpThreads != null
                    ? intraOpThreads
                    : OrtInferenceBackend.defaultIntraOpThreads();
            InferenceBackend backend = new OrtInferenceBackend(onnxPath, threads);
            return new OnnxTurnDetector(tokenizer, backend, thresholds, unlikelyThreshold);
        }
    }
}
