/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.internal.roomio.AudioByteStream;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.util.List;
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

    private static byte[] pcm(int samples) {
        byte[] bytes = new byte[samples * 2];
        for (int i = 0; i < samples; i++) {
            bytes[i * 2] = (byte) i;
            bytes[i * 2 + 1] = (byte) (i >> 8);
        }
        return bytes;
    }
}
