/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eot.smartturn;

import ai.onnxruntime.OrtException;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.eot.smartturn.internal.OrtSmartTurnModel;
import io.github.kongweiguang.livekit.agents.eot.smartturn.internal.WhisperFeatureExtractor;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Local streaming audio end-of-turn detector backed by {@code pipecat-ai/smart-turn-v3} ONNX.
 *
 * <p>One {@code SmartTurnDetector} owns a single thread-safe {@link OrtSmartTurnModel} session and
 * immutable {@link WhisperFeatureExtractor}, sharing them across all concurrent {@link
 * SmartTurnStream} instances with zero duplicate model memory. Inference admission is bounded
 * detector-wide by a fair {@link Semaphore} sized to {@link
 * SmartTurnOptions#maxConcurrentInferences()} so queued or cancelled requests do not allocate FFT
 * scratch buffers or saturate native CPU threads (each request snapshots only its bounded PCM
 * interval at call time so wait delays never shift the requested audio). Each stream maintains its
 * own 16 kHz mono normalizer, bounded ring buffer, and generation-tagged cancellation state.
 */
public final class SmartTurnDetector implements TurnDetector {
    private static final Logger LOGGER = LoggerFactory.getLogger(SmartTurnDetector.class);
    private static final long PERMIT_POLL_MILLIS = 10L;

    public static final String MODEL_NAME = "smart-turn-v3.2-cpu";

    private final SmartTurnOptions options;
    private final OrtSmartTurnModel model;
    private final WhisperFeatureExtractor featureExtractor;
    private final InferenceBackend inferenceBackend;
    private final Semaphore inferencePermits;
    private final ReentrantLock lifecycleLock = new ReentrantLock();
    private final Set<SmartTurnStream> activeStreams = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean closed = new AtomicBoolean();

    @FunctionalInterface
    interface InferenceBackend {
        double predict(float[] features) throws OrtException;
    }

    private SmartTurnDetector(
            SmartTurnOptions options,
            OrtSmartTurnModel model,
            WhisperFeatureExtractor featureExtractor,
            InferenceBackend inferenceBackend) {
        this.options = Objects.requireNonNull(options, "options");
        this.model = model;
        this.featureExtractor = Objects.requireNonNull(featureExtractor, "featureExtractor");
        this.inferenceBackend = Objects.requireNonNull(inferenceBackend, "inferenceBackend");
        this.inferencePermits = new Semaphore(options.maxConcurrentInferences(), true);
    }

    /**
     * Loads {@value SmartTurnOptions#DEFAULT_MODEL_FILENAME} from {@code modelDirectory} with
     * default Smart Turn v3 options.
     */
    public static SmartTurnDetector fromDirectory(Path modelDirectory) throws IOException {
        Objects.requireNonNull(modelDirectory, "modelDirectory");
        if (Files.exists(modelDirectory) && !Files.isDirectory(modelDirectory)) {
            throw new IOException("Smart Turn model directory is not a directory: " + modelDirectory);
        }
        return builder().modelDirectory(modelDirectory).build();
    }

    /** Loads a Smart Turn v3 ONNX model directly from {@code modelFile} with default options. */
    public static SmartTurnDetector fromModelFile(Path modelFile) throws IOException {
        Objects.requireNonNull(modelFile, "modelFile");
        return builder().modelFile(modelFile).build();
    }

    /**
     * Downloads the official {@code smart-turn-v3.2-cpu.onnx} artifact into {@code cacheRoot} if
     * absent or invalid, then loads it with default options.
     */
    public static SmartTurnDetector downloadAndLoad(Path cacheRoot) throws IOException {
        return downloadAndLoad(cacheRoot, SmartTurnModelDownloader.defaults());
    }

    /**
     * Downloads the model into {@code cacheRoot} using {@code downloader} if needed, then loads it
     * with default options.
     */
    public static SmartTurnDetector downloadAndLoad(
            Path cacheRoot, SmartTurnModelDownloader downloader) throws IOException {
        return downloadAndLoad(cacheRoot, downloader, CancellationToken.none());
    }

    /**
     * Downloads the model into {@code cacheRoot} using {@code downloader} with cooperative
     * cancellation, then loads it with default options sharing the downloader's expected SHA-256.
     */
    public static SmartTurnDetector downloadAndLoad(
            Path cacheRoot,
            SmartTurnModelDownloader downloader,
            CancellationToken cancellationToken)
            throws IOException {
        Objects.requireNonNull(cacheRoot, "cacheRoot");
        Objects.requireNonNull(downloader, "downloader");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        Path modelFile = downloader.download(cacheRoot, cancellationToken);
        return builder()
                .modelFile(modelFile)
                .expectedSha256(downloader.expectedSha256())
                .build();
    }

    /** Loads a {@code SmartTurnDetector} from validated {@link SmartTurnOptions}. */
    public static SmartTurnDetector load(SmartTurnOptions options) throws IOException {
        Objects.requireNonNull(options, "options");
        Path modelPath = options.resolvedModelFile();
        if (modelPath == null) {
            throw new IllegalStateException(
                    "SmartTurnOptions must specify either modelFile or modelDirectory");
        }
        verifyOptionalChecksum(modelPath, options.expectedSha256());
        OrtSmartTurnModel loadedModel = OrtSmartTurnModel.load(modelPath, options);
        WhisperFeatureExtractor extractor = new WhisperFeatureExtractor(options.maxWindowSeconds());
        return new SmartTurnDetector(options, loadedModel, extractor, loadedModel::predict);
    }

    /** Creates a fluent builder initialized with Smart Turn v3 defaults. */
    public static Builder builder() {
        return new Builder();
    }

    /** Package-private test seam for deterministic cancellation and concurrency verification. */
    static SmartTurnDetector forTesting(
            SmartTurnOptions options, OrtSmartTurnModel model, InferenceBackend backend) {
        Objects.requireNonNull(options, "options");
        Objects.requireNonNull(backend, "backend");
        WhisperFeatureExtractor extractor = new WhisperFeatureExtractor(options.maxWindowSeconds());
        return new SmartTurnDetector(options, model, extractor, backend);
    }

    /** Returns the immutable configuration bound to this detector instance. */
    public SmartTurnOptions options() {
        return options;
    }

    /** Declares streaming 16 kHz audio capability without chat-context or backchannel heads. */
    @Override
    public Capabilities capabilities() {
        return new Capabilities(true, false, false, SmartTurnOptions.SUPPORTED_SAMPLE_RATE);
    }

    /**
     * Opens an isolated per-session stream sharing this detector's underlying ONNX model.
     *
     * <p>The stream is registered in {@code activeStreams} before attaching its cancellation hook
     * so concurrent cancellation during open always unregisters the stream cleanly.
     */
    @Override
    public SmartTurnStream openStream(
            StreamOptions streamOptions, CancellationToken cancellationToken) {
        Objects.requireNonNull(streamOptions, "options");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        cancellationToken.throwIfCancelled();

        lifecycleLock.lock();
        try {
            if (closed.get()) {
                throw new IllegalStateException("SmartTurnDetector is closed");
            }
            SmartTurnStream stream =
                    new SmartTurnStream(this, options, streamOptions, cancellationToken);
            activeStreams.add(stream);
            try {
                stream.attachCancellation();
                if (cancellationToken.isCancelled() || stream.isClosed()) {
                    stream.close();
                    activeStreams.remove(stream);
                    throw new CancellationException("Operation cancelled");
                }
                return stream;
            } catch (Throwable failure) {
                activeStreams.remove(stream);
                stream.close();
                throw failure;
            }
        } finally {
            lifecycleLock.unlock();
        }
    }

    /** Returns {@code true} after {@link #close()} has been invoked. */
    public boolean isClosed() {
        return closed.get();
    }

    /** Package-private test seam asserting closed or cancelled streams never leak in registry. */
    int activeStreamCount() {
        return activeStreams.size();
    }

    /**
     * Idempotently closes all active streams and releases the shared ONNX session after in-flight
     * inferences drain.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        List<SmartTurnStream> streams;
        lifecycleLock.lock();
        try {
            streams = List.copyOf(activeStreams);
            activeStreams.clear();
        } finally {
            lifecycleLock.unlock();
        }
        for (SmartTurnStream stream : streams) {
            try {
                stream.close();
            } catch (RuntimeException failure) {
                LOGGER.warn("Failed to close SmartTurnStream during detector shutdown", failure);
            }
        }
        if (model != null) {
            model.close();
        }
    }

    /**
     * Cooperatively acquires one detector-wide inference permit before expensive Whisper feature
     * allocations, aborting promptly when the request, stream, or detector closes.
     */
    boolean acquireInferencePermit(
            CancellationToken.Source requestSource, AtomicBoolean streamClosed) {
        while (true) {
            if (requestSource.isCancelled() || streamClosed.get() || closed.get()) {
                return false;
            }
            try {
                if (inferencePermits.tryAcquire(PERMIT_POLL_MILLIS, TimeUnit.MILLISECONDS)) {
                    if (requestSource.isCancelled() || streamClosed.get() || closed.get()) {
                        inferencePermits.release();
                        return false;
                    }
                    return true;
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
    }

    void releaseInferencePermit() {
        inferencePermits.release();
    }

    float[] extractFeatures(short[] pcm16) {
        return featureExtractor.extract(pcm16);
    }

    double inferProbability(float[] features) throws OrtException {
        if (closed.get()) {
            throw new IllegalStateException("SmartTurnDetector is closed");
        }
        return inferenceBackend.predict(features);
    }

    void unregister(SmartTurnStream stream) {
        activeStreams.remove(stream);
    }

    private static void verifyOptionalChecksum(Path modelPath, String expectedSha256)
            throws IOException {
        if (expectedSha256 == null || !Files.isRegularFile(modelPath)) {
            return;
        }
        String actual = SmartTurnModelDownloader.computeSha256(modelPath);
        if (!expectedSha256.equals(actual)) {
            throw new IOException(
                    "SHA-256 mismatch for Smart Turn model at "
                            + modelPath
                            + ": expected="
                            + expectedSha256
                            + ", actual="
                            + actual);
        }
    }

    /** Fluent builder for constructing a {@link SmartTurnDetector}. */
    public static final class Builder {
        private final SmartTurnOptions.Builder options = SmartTurnOptions.builder();
        private SmartTurnModelDownloader downloader;
        private CancellationToken cancellationToken = CancellationToken.none();

        private Builder() {
        }

        public Builder threshold(double threshold) {
            options.threshold(threshold);
            return this;
        }

        public Builder maxWindowSeconds(int maxWindowSeconds) {
            options.maxWindowSeconds(maxWindowSeconds);
            return this;
        }

        public Builder sampleRate(int sampleRate) {
            options.sampleRate(sampleRate);
            return this;
        }

        /** Sets the ONNX Runtime intra-op thread count per inference call. */
        public Builder intraOpThreads(int intraOpThreads) {
            options.intraOpThreads(intraOpThreads);
            return this;
        }

        /**
         * Sets the detector-wide maximum number of concurrent inferences permitted before callers
         * wait cooperatively (and before FFT feature buffers are allocated).
         */
        public Builder maxConcurrentInferences(int maxConcurrentInferences) {
            options.maxConcurrentInferences(maxConcurrentInferences);
            return this;
        }

        /** Sets the expected SHA-256 hex digest, propagated into any configured downloader. */
        public Builder expectedSha256(String expectedSha256) {
            options.expectedSha256(expectedSha256);
            return this;
        }

        /** Sets the directory containing {@value SmartTurnOptions#DEFAULT_MODEL_FILENAME}. */
        public Builder modelDirectory(Path modelDirectory) {
            options.modelDirectory(modelDirectory);
            return this;
        }

        /** Sets an explicit ONNX model file path, overriding {@link #modelDirectory(Path)}. */
        public Builder modelFile(Path modelFile) {
            options.modelFile(modelFile);
            return this;
        }

        /** Sets the downloader used by {@link #build()} to fetch or validate the model artifact. */
        public Builder downloader(SmartTurnModelDownloader downloader) {
            this.downloader = downloader;
            return this;
        }

        /** Sets the cooperative cancellation token used during model download in {@link #build()}. */
        public Builder cancellationToken(CancellationToken cancellationToken) {
            this.cancellationToken =
                    Objects.requireNonNull(cancellationToken, "cancellationToken");
            return this;
        }

        /**
         * Builds options, propagates {@link #expectedSha256(String)} between builder and
         * downloader so both enforce the exact same integrity expectation, downloads if needed,
         * and loads ONNX.
         */
        public SmartTurnDetector build() throws IOException {
            SmartTurnOptions builtOptions = options.build();
            if (downloader == null) {
                return load(builtOptions);
            }
            SmartTurnModelDownloader effectiveDownloader = downloader;
            SmartTurnOptions effectiveOptions = builtOptions;
            if (builtOptions.expectedSha256() != null) {
                if (!builtOptions.expectedSha256().equals(downloader.expectedSha256())) {
                    effectiveDownloader = downloader.toBuilder()
                            .expectedSha256(builtOptions.expectedSha256())
                            .build();
                }
            } else if (downloader.expectedSha256() != null) {
                effectiveOptions = builtOptions.toBuilder()
                        .expectedSha256(downloader.expectedSha256())
                        .build();
            }
            Path modelPath = effectiveOptions.resolvedModelFile();
            if (modelPath != null) {
                modelPath = effectiveDownloader.downloadToFile(modelPath, cancellationToken);
            } else {
                modelPath = effectiveDownloader.downloadToDefaultCache(cancellationToken);
            }
            SmartTurnOptions resolved = effectiveOptions.toBuilder().modelFile(modelPath).build();
            return load(resolved);
        }
    }
}
