/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.vad.silero.internal;

import ai.onnxruntime.OnnxTensor;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtException;
import ai.onnxruntime.OrtSession;
import java.nio.FloatBuffer;
import java.nio.LongBuffer;
import java.util.Map;

/**
 * ONNX Runtime implementation of the Silero VAD v5 model step.
 *
 * <p>An {@code OrtSession} is thread-safe for concurrent {@code run} calls, so one model wrapper
 * is shared across streams while each caller supplies its own {@link SileroModelState}. Every
 * native tensor and result is closed in try-with-resources on every inference to prevent native
 * memory leaks.
 */
public final class OrtSileroModel implements SileroProbabilityModel {
    private static final long[] INPUT_SHAPE_16K = {1, 64 + 512};
    private static final long[] INPUT_SHAPE_8K = {1, 32 + 256};
    private static final long[] STATE_SHAPE = {2, 1, 128};
    private static final long[] SCALAR_SHAPE = {};

    private final OrtEnvironment environment;
    private final OrtSession session;

    /** Wraps an existing shared session; the caller retains session ownership. */
    public OrtSileroModel(OrtEnvironment environment, OrtSession session) {
        this.environment = environment;
        this.session = session;
    }

    @Override
    public float infer(SileroModelState state) throws OrtException {
        float[] input = state.inputBuffer();
        float[] rnnState = state.rnnState();
        long[] inputShape = state.sampleRate() == 16000 ? INPUT_SHAPE_16K : INPUT_SHAPE_8K;
        if (inputShape[1] != input.length) {
            throw new IllegalStateException(
                    "Silero input buffer length " + input.length + " does not match model shape");
        }

        try (OnnxTensor inputTensor = OnnxTensor.createTensor(
                        environment, FloatBuffer.wrap(input), inputShape);
                OnnxTensor stateTensor = OnnxTensor.createTensor(
                        environment, FloatBuffer.wrap(rnnState), STATE_SHAPE);
                OnnxTensor sampleRateTensor = OnnxTensor.createTensor(
                        environment,
                        LongBuffer.wrap(new long[] {state.sampleRate()}),
                        SCALAR_SHAPE);
                OrtSession.Result result = session.run(Map.of(
                        "input", inputTensor,
                        "state", stateTensor,
                        "sr", sampleRateTensor))) {
            float probability = readProbability(result);
            copyNextState(result, rnnState);
            return probability;
        }
    }

    /** Reads the single probability scalar from the {@code [1,1]} output tensor. */
    private static float readProbability(OrtSession.Result result) {
        if (result.size() < 2) {
            throw new IllegalStateException(
                    "Silero VAD model returned " + result.size() + " outputs; expected 2");
        }
        OnnxTensor output = requireTensor(result.get(0), "output probability");
        FloatBuffer buffer = output.getFloatBuffer();
        if (buffer.limit() <= 0) {
            throw new IllegalStateException("Silero VAD probability tensor is empty");
        }
        return buffer.get(buffer.limit() - 1);
    }

    /** Copies the recurrent state output back into the stream-local state array. */
    private static void copyNextState(OrtSession.Result result, float[] rnnState) {
        OnnxTensor output = requireTensor(result.get(1), "next state");
        FloatBuffer buffer = output.getFloatBuffer();
        if (buffer.limit() < rnnState.length) {
            throw new IllegalStateException(
                    "Silero VAD state tensor has " + buffer.limit()
                            + " elements; expected " + rnnState.length);
        }
        for (int i = 0; i < rnnState.length; i++) {
            rnnState[i] = buffer.get(i);
        }
    }

    private static OnnxTensor requireTensor(Object value, String label) {
        if (!(value instanceof OnnxTensor tensor)) {
            throw new IllegalStateException(
                    "Silero VAD " + label + " output is not a tensor: " + value);
        }
        return tensor;
    }
}
