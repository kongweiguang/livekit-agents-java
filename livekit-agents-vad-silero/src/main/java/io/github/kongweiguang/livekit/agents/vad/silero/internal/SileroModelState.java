/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.vad.silero.internal;

import java.util.Arrays;

/**
 * Per-stream recurrent state and context buffers for the Silero VAD v5 ONNX model.
 *
 * <p>Keeping all mutable inference buffers stream-local lets one shared {@code OrtSession} serve
 * many concurrent streams without cross-talk. The model produces probability {@code [1,1]} and a
 * next RNN state {@code [2,1,128]}; the context is always the trailing {@code contextSize} samples
 * of the prepared window.
 */
public final class SileroModelState {
    public static final int RNN_STATE_ELEMENTS = 2 * 128;

    private final int sampleRate;
    private final int windowSize;
    private final int contextSize;
    private final float[] context;
    private final float[] rnnState;
    private final float[] inputBuffer;

    /** Allocates zeroed state matching the sample-rate window geometry from the Python plugin. */
    public SileroModelState(int sampleRate) {
        if (sampleRate == 8000) {
            this.windowSize = 256;
            this.contextSize = 32;
        } else if (sampleRate == 16000) {
            this.windowSize = 512;
            this.contextSize = 64;
        } else {
            throw new IllegalArgumentException(
                    "Silero VAD only supports 8KHz and 16KHz sample rates: " + sampleRate);
        }
        this.sampleRate = sampleRate;
        this.context = new float[contextSize];
        this.rnnState = new float[RNN_STATE_ELEMENTS];
        this.inputBuffer = new float[contextSize + windowSize];
    }

    /** Clears RNN state, context, and scratch input to emulate a brand-new stream. */
    public void reset() {
        Arrays.fill(context, 0.0f);
        Arrays.fill(rnnState, 0.0f);
        Arrays.fill(inputBuffer, 0.0f);
    }

    /** Prepends the previous context to a complete window before running inference. */
    public void prepareInput(float[] window) {
        if (window.length != windowSize) {
            throw new IllegalArgumentException(
                    "window length " + window.length + " does not match " + windowSize);
        }
        System.arraycopy(context, 0, inputBuffer, 0, contextSize);
        System.arraycopy(window, 0, inputBuffer, contextSize, windowSize);
    }

    /** Advances the context to the trailing samples of the window just evaluated. */
    public void commitContext() {
        System.arraycopy(inputBuffer, inputBuffer.length - contextSize, context, 0, contextSize);
    }

    public int sampleRate() {
        return sampleRate;
    }

    public int windowSize() {
        return windowSize;
    }

    public int contextSize() {
        return contextSize;
    }

    public float[] context() {
        return context;
    }

    public float[] rnnState() {
        return rnnState;
    }

    public float[] inputBuffer() {
        return inputBuffer;
    }
}
