/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.vad.silero.internal;

/**
 * Pure scoring seam for one Silero window.
 *
 * <p>The stream prepares {@link SileroModelState} (context + window in the input buffer) and
 * commits the next context after the call. The real implementation runs ONNX Runtime and updates
 * {@link SileroModelState#rnnState()}; tests can inject a deterministic scorer without loading
 * native inference.
 */
@FunctionalInterface
public interface SileroProbabilityModel {
    float infer(SileroModelState state) throws Exception;
}
