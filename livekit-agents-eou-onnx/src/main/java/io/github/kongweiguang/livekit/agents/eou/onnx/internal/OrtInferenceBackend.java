/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eou.onnx.internal;

import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OnnxValue;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtException;
import ai.onnxruntime.OrtSession;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.FloatBuffer;
import java.nio.LongBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * ONNX Runtime backend for the LiveKit Turn Detector Qwen2 model.
 *
 * <p>Loads the model once from a local path and executes {@code input_ids -> probability} with
 * CPU-only ORT settings matching the Python plugin. Each call closes its input tensor and result
 * handle immediately; concurrent calls rely on {@code OrtSession.run} thread safety.
 */
public final class OrtInferenceBackend implements InferenceBackend {
    private static final Logger LOGGER = LoggerFactory.getLogger(OrtInferenceBackend.class);

    private final OrtEnvironment environment;
    private final OrtSession session;
    private final AtomicBoolean closed = new AtomicBoolean();

    /** Loads the model eagerly; invalid files surface as an {@link IOException}. */
    public OrtInferenceBackend(Path modelPath, int intraOpThreads) throws IOException {
        Objects.requireNonNull(modelPath, "modelPath");
        if (intraOpThreads <= 0) {
            throw new IllegalArgumentException("intraOpThreads must be positive");
        }
        if (!Files.isRegularFile(modelPath)) {
            throw new FileNotFoundException("Turn detector ONNX model not found: " + modelPath);
        }
        this.environment = OrtEnvironment.getEnvironment();
        try (OrtSession.SessionOptions options = new OrtSession.SessionOptions()) {
            options.setIntraOpNumThreads(intraOpThreads);
            options.setInterOpNumThreads(1);
            options.setExecutionMode(OrtSession.SessionOptions.ExecutionMode.SEQUENTIAL);
            options.addConfigEntry("session.dynamic_block_base", "4");
            options.addCPU(true);
            this.session = environment.createSession(modelPath.toString(), options);
        } catch (OrtException failure) {
            throw new IOException("Failed to load turn detector ONNX model: " + modelPath, failure);
        }
    }

    /** Mirrors the Python plugin's CPU-scaled default: half the cores, clamped to [1, 4]. */
    public static int defaultIntraOpThreads() {
        int cpus = Math.max(1, Runtime.getRuntime().availableProcessors());
        return Math.max(1, Math.min((int) Math.ceil(cpus / 2.0), 4));
    }

    @Override
    public double predict(long[] inputIds) throws Exception {
        Objects.requireNonNull(inputIds, "inputIds");
        if (inputIds.length == 0) {
            throw new IllegalArgumentException("inputIds must not be empty");
        }
        if (closed.get()) {
            throw new IllegalStateException("Turn detector ONNX backend is closed");
        }
        long[] shape = {1, inputIds.length};
        try (OnnxTensor inputTensor = OnnxTensor.createTensor(
                        environment, LongBuffer.wrap(inputIds), shape);
                OrtSession.Result result = session.run(Map.of("input_ids", inputTensor))) {
            if (result.size() == 0) {
                throw new IllegalStateException("Turn detector model returned no outputs");
            }
            OnnxValue value = result.get(0);
            if (!(value instanceof OnnxTensor output)) {
                throw new IllegalStateException(
                        "Turn detector model output is not a tensor: " + value);
            }
            FloatBuffer buffer = output.getFloatBuffer();
            if (buffer.limit() <= 0) {
                throw new IllegalStateException("Turn detector model output tensor is empty");
            }
            return buffer.get(buffer.limit() - 1);
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            session.close();
        } catch (OrtException failure) {
            LOGGER.warn("Failed to close turn detector ONNX session", failure);
        }
    }
}
