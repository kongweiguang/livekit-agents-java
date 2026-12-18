/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eou.onnx.internal;

/**
 * Internal single-request scoring seam between {@code OnnxTurnDetector} and ONNX Runtime.
 *
 * <p>Keeping this interface tiny lets unit tests exercise prompt formatting, truncation,
 * cancellation, clamping, and lifecycle deterministically without downloading a large model,
 * while the real backend lives in the same module and is tested for native error handling.
 */
public interface InferenceBackend extends AutoCloseable {
    /** Returns the raw model score for one {@code input_ids} batch. */
    double predict(long[] inputIds) throws Exception;

    /** Releases backend resources; callers invoke this at most once. */
    @Override
    void close();
}
