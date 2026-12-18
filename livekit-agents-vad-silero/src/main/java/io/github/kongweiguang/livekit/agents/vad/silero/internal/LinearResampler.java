/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.vad.silero.internal;

/**
 * Streaming linear-interpolation resampler in pure Java.
 *
 * <p>The resolver keeps a fractional source position across pushes so arbitrary input rates such
 * as 48 kHz LiveKit audio can feed the 8/16 kHz model without requiring native FFI resampling. It
 * deliberately sacrifices audio fidelity for the small, deterministic cost appropriate to VAD.
 */
public final class LinearResampler {
    private static final double EPSILON = 1e-12;

    private final int inputRate;
    private final int outputRate;
    private final double step;
    private final FloatQueue pending = new FloatQueue();
    private double position;

    public LinearResampler(int inputRate, int outputRate) {
        if (inputRate <= 0 || outputRate <= 0) {
            throw new IllegalArgumentException("sample rates must be positive");
        }
        this.inputRate = inputRate;
        this.outputRate = outputRate;
        this.step = inputRate / (double) outputRate;
    }

    public int inputRate() {
        return inputRate;
    }

    public int outputRate() {
        return outputRate;
    }

    /** Clears buffered samples and phase so a subsequent burst starts at sample zero. */
    public void reset() {
        pending.clear();
        position = 0.0;
    }

    /**
     * Appends input samples and emits every interpolated output sample now available.
     *
     * <p>The last sample is retained until the following sample arrives so interpolation remains
     * continuous across frame boundaries; tail loss is at most one output sample per stream.
     */
    public void process(float[] input, int length, FloatQueue output) {
        if (length == 0) {
            return;
        }
        if (inputRate == outputRate) {
            output.add(input, 0, length);
            return;
        }
        pending.add(input, 0, length);
        int available = pending.size();
        while (true) {
            int index = (int) Math.floor(position);
            if (index >= available) {
                break;
            }
            double fraction = position - index;
            float sample;
            if (fraction <= EPSILON) {
                sample = pending.get(index);
            } else {
                if (index + 1 >= available) {
                    break;
                }
                float current = pending.get(index);
                float next = pending.get(index + 1);
                sample = (float) (current + (next - current) * fraction);
            }
            output.add(sample);
            position += step;
        }
        int consumed = (int) Math.floor(position);
        int dropped = Math.min(consumed, pending.size());
        if (dropped > 0) {
            pending.drop(dropped);
            position -= dropped;
        }
    }
}
