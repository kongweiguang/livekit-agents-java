/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.vad.silero.internal;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.util.Objects;

/** Converts interleaved PCM16 frames with arbitrary channels to normalized mono floats. */
public final class AudioDownmixer {
    private static final float PCM16_MAX = 32767.0f;

    private AudioDownmixer() {
    }

    /**
     * Averages all channels per sample frame and scales by the int16 maximum, matching the Python
     * plugin's {@code int16 / 32767} normalization while remaining independent of native FFI.
     */
    public static float[] toMonoNormalized(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        int channels = frame.numChannels();
        int samplesPerChannel = frame.samplesPerChannel();
        float[] mono = new float[samplesPerChannel];
        if (samplesPerChannel == 0) {
            return mono;
        }
        short[] pcm = frame.pcm16();
        if (channels == 1) {
            for (int i = 0; i < samplesPerChannel; i++) {
                mono[i] = pcm[i] / PCM16_MAX;
            }
            return mono;
        }
        for (int i = 0; i < samplesPerChannel; i++) {
            int sum = 0;
            int base = i * channels;
            for (int channel = 0; channel < channels; channel++) {
                sum += pcm[base + channel];
            }
            mono[i] = (sum / (float) channels) / PCM16_MAX;
        }
        return mono;
    }
}
