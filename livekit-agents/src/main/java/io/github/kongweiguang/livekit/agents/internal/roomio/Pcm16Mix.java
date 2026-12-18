/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;

/** Shared PCM16 channel-layout conversion used by both RoomIO input and output. */
final class Pcm16Mix {
    private Pcm16Mix() {
    }

    /**
     * Returns a mono frame by averaging interleaved channels with truncation toward zero, matching
     * the LiveKit Python downmix. Mono frames are returned unchanged.
     */
    static AudioFrame downmixToMono(AudioFrame frame) {
        if (frame.numChannels() == 1) {
            return frame;
        }
        short[] interleaved = frame.pcm16();
        int channels = frame.numChannels();
        short[] mono = new short[frame.samplesPerChannel()];
        for (int sample = 0; sample < mono.length; sample++) {
            int sum = 0;
            int offset = sample * channels;
            for (int channel = 0; channel < channels; channel++) {
                sum += interleaved[offset + channel];
            }
            mono[sample] = (short) (sum / channels);
        }
        return AudioFrame.fromPcm16(mono, frame.sampleRate(), 1)
                .withUserData(frame.userData());
    }

    /**
     * Converts PCM16 channel geometry to the native output layout. Only mono/downmix and mono to
     * multichannel upmix are supported because arbitrary remixes have no canonical mapping.
     */
    static AudioFrame convertChannels(AudioFrame frame, int targetChannels) {
        if (frame.numChannels() == targetChannels) {
            return frame;
        }
        if (targetChannels == 1) {
            return downmixToMono(frame);
        }
        if (frame.numChannels() == 1) {
            short[] input = frame.pcm16();
            short[] expanded = new short[frame.samplesPerChannel() * targetChannels];
            for (int sample = 0; sample < frame.samplesPerChannel(); sample++) {
                for (int channel = 0; channel < targetChannels; channel++) {
                    expanded[sample * targetChannels + channel] = input[sample];
                }
            }
            return AudioFrame.fromPcm16(expanded, frame.sampleRate(), targetChannels)
                    .withUserData(frame.userData());
        }
        throw new IllegalArgumentException("Unsupported channel conversion from "
                + frame.numChannels() + " to " + targetChannels);
    }
}
