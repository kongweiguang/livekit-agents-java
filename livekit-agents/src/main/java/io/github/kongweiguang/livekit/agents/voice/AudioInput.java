/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;

/** Single-consumer PCM input owned by one session or one replaceable audio track. */
public interface AudioInput extends AutoCloseable {
    int sampleRate();

    int numChannels();

    AsyncStream<AudioFrame> frames();

    /** Stops production, wakes consumers, and releases track resources; safe to call repeatedly. */
    @Override
    void close();
}
