/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.github.kongweiguang.livekit.agents.internal.roomio.AudioByteStream;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class AudioByteStreamTest {

    @Test
    void fixedModeSlicesArbitraryChunksAndFlushesTail() {
        AudioByteStream stream = new AudioByteStream(1000, 1, 40);

        assertThat(stream.push(pcm(25))).isEmpty();
        List<AudioFrame> frames = stream.push(pcm(75));

        assertThat(frames).extracting(AudioFrame::samplesPerChannel).containsExactly(40, 40);
        assertThat(stream.bufferedBytes()).isEqualTo(40);
        assertThat(stream.flush()).extracting(AudioFrame::samplesPerChannel).containsExactly(20);
        assertThat(stream.flush()).isEmpty();
    }

    @Test
    void progressiveModeDoublesTwentyToFortyToEightyThenStaysAtTarget() {
        AudioByteStream stream = new AudioByteStream(1000, 1, 80, true);

        List<AudioFrame> frames = stream.push(pcm(220));

        assertThat(frames).extracting(AudioFrame::samplesPerChannel)
                .containsExactly(20, 40, 80, 80);
        assertThat(stream.bufferedBytes()).isZero();
    }

    @Test
    void progressiveFlushDoesNotResetSizingUnlessRequested() {
        AudioByteStream stream = new AudioByteStream(1000, 1, 80, true);
        assertThat(stream.push(pcm(20))).extracting(AudioFrame::samplesPerChannel)
                .containsExactly(20);
        assertThat(stream.push(pcm(10))).isEmpty();

        assertThat(stream.flush()).extracting(AudioFrame::samplesPerChannel).containsExactly(10);
        assertThat(stream.push(pcm(40))).extracting(AudioFrame::samplesPerChannel)
                .containsExactly(40);

        stream.resetProgressive();
        assertThat(stream.push(pcm(20))).extracting(AudioFrame::samplesPerChannel)
                .containsExactly(20);
    }

    @Test
    void flushRetainsPartialSampleFrameAndClearDropsIt() {
        AudioByteStream stream = new AudioByteStream(1000, 2, 20);
        byte[] odd = pcm(9);
        stream.push(new byte[] {1});

        assertThat(stream.flush()).isEmpty();
        assertThat(stream.bufferedBytes()).isEqualTo(1);
        assertThat(stream.push(new byte[] {2, 3, 4})).isEmpty();
        assertThat(stream.flush()).extracting(AudioFrame::samplesPerChannel).containsExactly(1);

        stream.push(odd);
        stream.clear();
        assertThat(stream.bufferedBytes()).isZero();
        assertThat(stream.flush()).isEmpty();
    }

    @Test
    void emptyInputAndEmptyFlushAreNoOps() {
        AudioByteStream stream = new AudioByteStream(48_000, 1, 960, true);

        assertThat(stream.push(new byte[0])).isEmpty();
        assertThat(stream.flush()).isEmpty();
        assertThat(stream.bufferedDurationSeconds()).isZero();
    }

    @Test
    void largeBufferSlicingIsLinearAndPreservesEverySample() {
        int samplesPerChannel = 240_000;
        int channels = 2;
        short[] input = new short[samplesPerChannel * channels];
        for (int sample = 0; sample < samplesPerChannel; sample++) {
            input[sample * channels] = (short) sample;
            input[sample * channels + 1] = (short) (sample + 7);
        }
        byte[] bytes = AudioFrame.fromPcm16(input, 48_000, channels).pcmBytes();
        AudioByteStream stream = new AudioByteStream(48_000, channels, 960);

        List<AudioFrame> frames = assertTimeoutPreemptively(
                Duration.ofSeconds(2), () -> stream.push(bytes));

        assertThat(frames).hasSize(samplesPerChannel / 960);
        assertThat(frames).allMatch(frame -> frame.samplesPerChannel() == 960);
        assertThat(frames.get(0).pcm16()[0]).isZero();
        assertThat(frames.get(0).pcm16()[1]).isEqualTo((short) 7);
        short[] last = frames.get(frames.size() - 1).pcm16();
        assertThat(last[last.length - 2]).isEqualTo((short) (samplesPerChannel - 1));
        assertThat(last[last.length - 1]).isEqualTo((short) (samplesPerChannel + 6));
        assertThat(stream.bufferedBytes()).isZero();
    }

    @Test
    void singleFramePassthroughPreservesUserData() {
        AudioByteStream stream = new AudioByteStream(48_000, 1, 960);
        AudioFrame frame = AudioFrame.fromPcm16(new short[960], 48_000, 1)
                .withUserData(Map.of("utterance", "u1"));

        List<AudioFrame> frames = stream.push(frame);

        assertThat(frames).hasSize(1);
        assertThat(frames.get(0).userData()).containsEntry("utterance", "u1");
    }

    private static byte[] pcm(int samples) {
        byte[] bytes = new byte[samples * 2];
        for (int i = 0; i < samples; i++) {
            bytes[i * 2] = (byte) i;
            bytes[i * 2 + 1] = (byte) (i >> 8);
        }
        return bytes;
    }
}
