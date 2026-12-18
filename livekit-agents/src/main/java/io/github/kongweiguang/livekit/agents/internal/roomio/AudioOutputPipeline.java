/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.ResamplerPort;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.util.ArrayList;
import java.util.List;

/**
 * Owner-confined PCM16 conversion stage: channel layout, resampling, and 20 ms frame slicing.
 * Kept separate from the concurrency protocol so the owner state machine stays easy to audit.
 */
final class AudioOutputPipeline {
    private static final int FRAME_SIZE_MS = 20;

    private final RoomTransport transport;
    private final int sampleRate;
    private final int numChannels;
    private final AudioByteStream byteStream;
    private ResamplerPort resampler;
    private int resamplerInputRate = -1;

    AudioOutputPipeline(RoomTransport transport, int sampleRate, int numChannels) {
        this.transport = transport;
        this.sampleRate = sampleRate;
        this.numChannels = numChannels;
        this.byteStream = new AudioByteStream(
                sampleRate, numChannels, Math.max(1, sampleRate * FRAME_SIZE_MS / 1000));
    }

    /** Converts channel geometry and resamples before pushing output-rate bytes into the slicer. */
    List<AudioFrame> push(AudioFrame input) {
        AudioFrame frame = Pcm16Mix.convertChannels(input, numChannels);
        List<AudioFrame> output = new ArrayList<>();
        if (frame.sampleRate() == sampleRate) {
            if (resampler != null) {
                pushSlicer(resampler.flush(), output);
                closeResampler();
            }
            pushSlicer(List.of(frame), output);
            return output;
        }
        if (resampler == null || resamplerInputRate != frame.sampleRate()) {
            if (resampler != null) {
                pushSlicer(resampler.flush(), output);
                closeResampler();
            }
            resampler = transport.createResampler(frame.sampleRate(), sampleRate, numChannels);
            resamplerInputRate = frame.sampleRate();
        }
        pushSlicer(resampler.push(frame), output);
        return output;
    }

    /** Flushes delayed resampler samples before the byte slicer's incomplete final frame. */
    List<AudioFrame> flush() {
        List<AudioFrame> output = new ArrayList<>();
        if (resampler != null) {
            pushSlicer(resampler.flush(), output);
            closeResampler();
        }
        output.addAll(byteStream.flush());
        byteStream.resetProgressive();
        return output;
    }

    /** Drops buffered bytes and conversion state at a clear boundary. */
    void clear() {
        byteStream.clear();
        closeResampler();
    }

    /** Releases native resampler state during final teardown. */
    void close() {
        closeResampler();
    }

    private void pushSlicer(List<AudioFrame> input, List<AudioFrame> output) {
        for (AudioFrame frame : input) {
            output.addAll(byteStream.push(frame));
        }
    }

    private void closeResampler() {
        if (resampler != null) {
            try {
                resampler.close();
            } catch (Throwable failure) {
                // Teardown is best-effort; the resampler handle is discarded either way.
            }
            resampler = null;
            resamplerInputRate = -1;
        }
    }
}
