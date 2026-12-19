/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eot.smartturn.internal;

import ai.onnxruntime.NodeInfo;
import ai.onnxruntime.OnnxJavaType;
import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OnnxValue;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtException;
import ai.onnxruntime.OrtSession;
import ai.onnxruntime.TensorInfo;
import io.github.kongweiguang.livekit.agents.eot.smartturn.SmartTurnOptions;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.FloatBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Thread-safe ONNX Runtime inference wrapper for Smart Turn v3 ({@code smart-turn-v3.2-cpu.onnx}).
 *
 * <p>Owns a single CPU {@link OrtSession} configured with {@code ORT_SEQUENTIAL},
 * {@code interOpNumThreads = 1}, {@code OptLevel.ALL_OPT}, and the configured
 * {@code intraOpNumThreads}. Concurrent {@link #predict(float[])} calls acquire a shared read lock,
 * while {@link #close()} acquires the exclusive write lock so in-flight inferences complete cleanly
 * before native resources are destroyed.
 */
public final class OrtSmartTurnModel implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(OrtSmartTurnModel.class);

    public static final String INPUT_NAME = "input_features";

    private final OrtEnvironment environment;
    private final OrtSession session;
    private final int outputFrames;
    private final int expectedFeatureLength;
    private final ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock();
    private volatile boolean closed;

    /** Loads a local Smart Turn ONNX model using {@link SmartTurnOptions} and validates geometry. */
    public static OrtSmartTurnModel load(Path modelPath, SmartTurnOptions options)
            throws IOException {
        Objects.requireNonNull(modelPath, "modelPath");
        Objects.requireNonNull(options, "options");
        if (!Files.exists(modelPath)) {
            throw new FileNotFoundException("Smart Turn ONNX model not found: " + modelPath);
        }
        if (!Files.isRegularFile(modelPath)) {
            throw new IOException("Smart Turn ONNX model path is not a regular file: " + modelPath);
        }

        int totalSamples = Math.multiplyExact(options.maxWindowSeconds(), options.sampleRate());
        int frames = totalSamples / WhisperFeatureExtractor.HOP_LENGTH;
        OrtEnvironment env = OrtEnvironment.getEnvironment();
        OrtSession openedSession = openSession(env, modelPath, options.intraOpThreads());
        try {
            validateModelGeometry(openedSession, modelPath, frames);
        } catch (IOException | RuntimeException failure) {
            try {
                openedSession.close();
            } catch (OrtException closeFailure) {
                failure.addSuppressed(closeFailure);
            }
            throw failure;
        }
        return new OrtSmartTurnModel(env, openedSession, frames);
    }

    /**
     * Wraps an existing {@link OrtEnvironment} and {@link OrtSession}; exposed package-privately
     * for unit tests exercising lifecycle and tensor validation.
     */
    OrtSmartTurnModel(OrtEnvironment environment, OrtSession session, int outputFrames) {
        this.environment = Objects.requireNonNull(environment, "environment");
        this.session = Objects.requireNonNull(session, "session");
        if (outputFrames <= 0) {
            throw new IllegalArgumentException("outputFrames must be positive: " + outputFrames);
        }
        this.outputFrames = outputFrames;
        this.expectedFeatureLength = Math.multiplyExact(WhisperFeatureExtractor.N_MELS, outputFrames);
    }

    /**
     * Rejects incompatible ONNX artifacts at load time so shape or type mismatches fail fast
     * instead of surfacing mid-conversation during prediction.
     */
    static void validateModelGeometry(OrtSession session, Path modelPath, int expectedFrames)
            throws IOException {
        try {
            Map<String, NodeInfo> inputs = session.getInputInfo();
            NodeInfo inputNode = inputs.get(INPUT_NAME);
            if (inputNode == null) {
                throw new IOException(
                        "Smart Turn ONNX model at "
                                + modelPath
                                + " is missing required input '"
                                + INPUT_NAME
                                + "'; found "
                                + inputs.keySet());
            }
            if (!(inputNode.getInfo() instanceof TensorInfo inputTensor)
                    || inputTensor.type != OnnxJavaType.FLOAT) {
                throw new IOException(
                        "Smart Turn ONNX model input '"
                                + INPUT_NAME
                                + "' at "
                                + modelPath
                                + " must be a FLOAT tensor, got "
                                + inputNode.getInfo());
            }
            long[] shape = inputTensor.getShape();
            boolean validRank = shape.length == 3;
            boolean validBatch = validRank && (shape[0] == -1L || shape[0] == 1L);
            boolean validMels = validRank && shape[1] == WhisperFeatureExtractor.N_MELS;
            boolean validFrames = validRank && (shape[2] == -1L || shape[2] == expectedFrames);
            if (!validBatch || !validMels || !validFrames) {
                throw new IOException(
                        "Smart Turn ONNX model input '"
                                + INPUT_NAME
                                + "' at "
                                + modelPath
                                + " has incompatible shape "
                                + Arrays.toString(shape)
                                + "; expected [dynamic|1, "
                                + WhisperFeatureExtractor.N_MELS
                                + ", dynamic|"
                                + expectedFrames
                                + "]");
            }

            Set<String> outputNames = session.getOutputNames();
            Map<String, NodeInfo> outputs = session.getOutputInfo();
            if (outputNames.isEmpty() || outputs.isEmpty()) {
                throw new IOException(
                        "Smart Turn ONNX model at " + modelPath + " declares no outputs");
            }
            String firstOutputName = outputNames.iterator().next();
            NodeInfo outputNode = outputs.get(firstOutputName);
            if (outputNode == null
                    || !(outputNode.getInfo() instanceof TensorInfo outputTensor)
                    || outputTensor.type != OnnxJavaType.FLOAT) {
                throw new IOException(
                        "Smart Turn ONNX model output '"
                                + firstOutputName
                                + "' at "
                                + modelPath
                                + " must be a FLOAT tensor, got "
                                + (outputNode == null ? "null" : outputNode.getInfo()));
            }
        } catch (OrtException failure) {
            throw new IOException(
                    "Failed to inspect Smart Turn ONNX model metadata: " + modelPath, failure);
        }
    }

    private static OrtSession openSession(
            OrtEnvironment environment, Path modelPath, int intraOpThreads) throws IOException {
        try (OrtSession.SessionOptions sessionOptions = new OrtSession.SessionOptions()) {
            sessionOptions.setExecutionMode(OrtSession.SessionOptions.ExecutionMode.SEQUENTIAL);
            sessionOptions.setInterOpNumThreads(1);
            sessionOptions.setIntraOpNumThreads(intraOpThreads);
            sessionOptions.setOptimizationLevel(
                    OrtSession.SessionOptions.OptLevel.ALL_OPT);
            sessionOptions.addCPU(true);
            return environment.createSession(modelPath.toString(), sessionOptions);
        } catch (OrtException failure) {
            throw new IOException(
                    "Failed to load Smart Turn ONNX model: " + modelPath, failure);
        }
    }

    public int outputFrames() {
        return outputFrames;
    }

    public int expectedFeatureLength() {
        return expectedFeatureLength;
    }

    public boolean isClosed() {
        return closed;
    }

    /**
     * Runs {@code input_features} tensor inference with shape {@code [1, 80, outputFrames]} and
     * returns the turn-completion probability clamped to {@code [0.0, 1.0]}.
     */
    public double predict(float[] inputFeatures) throws OrtException {
        Objects.requireNonNull(inputFeatures, "inputFeatures");
        if (inputFeatures.length != expectedFeatureLength) {
            throw new IllegalArgumentException(
                    "Expected " + expectedFeatureLength + " input features ([1, "
                            + WhisperFeatureExtractor.N_MELS + ", " + outputFrames
                            + "]), got " + inputFeatures.length);
        }

        rwLock.readLock().lock();
        try {
            if (closed) {
                throw new IllegalStateException("Smart Turn ONNX model is closed");
            }
            long[] shape = {1L, WhisperFeatureExtractor.N_MELS, outputFrames};
            try (OnnxTensor inputTensor = OnnxTensor.createTensor(
                            environment, FloatBuffer.wrap(inputFeatures), shape);
                    OrtSession.Result result = session.run(Map.of(INPUT_NAME, inputTensor))) {
                return readClampedProbability(result);
            }
        } finally {
            rwLock.readLock().unlock();
        }
    }

    static double readClampedProbability(OrtSession.Result result) {
        if (result == null || result.size() == 0) {
            throw new IllegalStateException("Smart Turn model returned no outputs");
        }
        OnnxValue first = result.get(0);
        if (!(first instanceof OnnxTensor tensor)) {
            throw new IllegalStateException(
                    "Smart Turn model output is not a tensor: " + first);
        }
        FloatBuffer buffer = tensor.getFloatBuffer();
        if (buffer == null || buffer.limit() <= 0) {
            throw new IllegalStateException("Smart Turn model output tensor is empty");
        }
        float raw = buffer.get(0);
        if (!Float.isFinite(raw)) {
            throw new IllegalStateException(
                    "Smart Turn model returned non-finite probability: " + raw);
        }
        return clampProbability(raw);
    }

    static double clampProbability(double value) {
        if (!Double.isFinite(value)) {
            throw new IllegalStateException(
                    "Smart Turn model returned non-finite probability: " + value);
        }
        return Math.max(0.0, Math.min(1.0, value));
    }

    /** Idempotently closes the underlying ONNX session after waiting for active inferences. */
    @Override
    public void close() {
        rwLock.writeLock().lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            try {
                session.close();
            } catch (OrtException failure) {
                LOGGER.warn("Failed to close Smart Turn ONNX session", failure);
            }
        } finally {
            rwLock.writeLock().unlock();
        }
    }
}
