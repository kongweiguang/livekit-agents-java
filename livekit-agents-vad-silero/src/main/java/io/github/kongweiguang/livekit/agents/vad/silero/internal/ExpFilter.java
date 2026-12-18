/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.vad.silero.internal;

/**
 * Exponential smoothing filter matching {@code livekit.agents.utils.ExpFilter(alpha=0.35)}.
 *
 * <p>The first sample initializes the filter directly; later samples blend with weight
 * {@code alpha} on history and {@code 1 - alpha} on the new sample. Using double precision keeps
 * probability smoothing consistent with Python's float arithmetic.
 */
public final class ExpFilter {
    private final double alpha;
    private double filtered;
    private boolean initialized;

    public ExpFilter(double alpha) {
        if (!(alpha > 0.0 && alpha <= 1.0)) {
            throw new IllegalArgumentException("alpha must be in (0, 1]");
        }
        this.alpha = alpha;
    }

    /** Applies one sample and returns the new smoothed value. */
    public double apply(double sample) {
        if (!initialized) {
            filtered = sample;
            initialized = true;
        } else {
            filtered = alpha * filtered + (1.0 - alpha) * sample;
        }
        return filtered;
    }

    public void reset() {
        filtered = 0.0;
        initialized = false;
    }
}
