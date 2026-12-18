/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.audio;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import org.junit.jupiter.api.Test;

class PcmRingBufferAndNormalizerTest {

    @Test
    void audioTimelineTracksMonotonicSamplesConversionsAndEpochs() {
        AudioTimeline timeline = new AudioTimeline(48_000);
        assertThat(timeline.epoch()).isZero();
        assertThat(timeline.advance(48_000)).isEqualTo(48_000L);
        assertThat(timeline.elapsed()).isEqualTo(Duration.ofSeconds(1));

        long epoch1 = timeline.onFormatChanged(16_000);
        assertThat(epoch1).isEqualTo(1L);
        assertThat(timeline.sampleIndex()).isEqualTo(48_000L);
        timeline.advance(8_000);
        assertThat(timeline.elapsed()).isEqualTo(Duration.ofMillis(1500));

        assertThat(AudioTimeline.toSamples(Duration.ofMillis(32), 16_000)).isEqualTo(512L);
        assertThat(AudioTimeline.toDuration(512L, 16_000)).isEqualTo(Duration.ofMillis(32));
        Duration oneAt44100 = AudioTimeline.toDuration(1L, 44_100);
        assertThat(AudioTimeline.toSamples(oneAt44100, 44_100)).isEqualTo(1L);
    }

    @Test
    void ringBufferSupportsWraparoundPreRollTrimAndExactSegmentExtraction() {
        PcmRingBuffer ring = new PcmRingBuffer(16_000, 10);
        ring.append(new short[] {1, 2, 3, 4, 5, 6});
        assertThat(ring.size()).isEqualTo(6);
        assertThat(ring.oldestSampleIndex()).isZero();
        assertThat(ring.nextSampleIndex()).isEqualTo(6);

        // Overwrite oldest 2 samples across wraparound
        ring.append(new short[] {7, 8, 9, 10, 11, 12});
        assertThat(ring.size()).isEqualTo(10);
        assertThat(ring.oldestSampleIndex()).isEqualTo(2);
        assertThat(ring.nextSampleIndex()).isEqualTo(12);
        assertThat(ring.isRangeAvailable(2, 12)).isTrue();
        assertThat(ring.isRangeAvailable(1, 12)).isFalse();

        // Exact slice across ring boundary
        AudioSegment slice = ring.extractSegment(4, 11, 3L);
        assertThat(slice.startSample()).isEqualTo(4L);
        assertThat(slice.endSample()).isEqualTo(11L);
        assertThat(slice.epoch()).isEqualTo(3L);
        assertThat(slice.audio().pcm16()).containsExactly(
                (short) 5, (short) 6, (short) 7, (short) 8, (short) 9, (short) 10, (short) 11);

        // Idle pre-roll trim keeps monotonic indices intact
        ring.retainTail(4);
        assertThat(ring.size()).isEqualTo(4);
        assertThat(ring.oldestSampleIndex()).isEqualTo(8);
        assertThat(ring.nextSampleIndex()).isEqualTo(12);
        assertThat(ring.extractFrame(0, 12).pcm16())
                .containsExactly((short) 9, (short) 10, (short) 11, (short) 12);

        ring.discardBefore(10);
        assertThat(ring.size()).isEqualTo(2);
        assertThat(ring.extractFrame(10, 12).pcm16()).containsExactly((short) 11, (short) 12);
    }

    @Test
    void normalizerDownmixesResamplesAndIncrementsEpochOnRateSwitch() {
        AudioFormatNormalizer normalizer = new AudioFormatNormalizer();
        assertThat(normalizer.targetSampleRate()).isEqualTo(16_000);

        // 48kHz stereo 20ms frame -> 960 stereo frames -> 320 16kHz mono samples
        short[] stereo48k = new short[960 * 2];
        for (int i = 0; i < 960; i++) {
            stereo48k[i * 2] = 1000;
            stereo48k[i * 2 + 1] = 2000;
        }
        AudioFrame normalized1 = normalizer.normalize(AudioFrame.fromPcm16(stereo48k, 48_000, 2));
        assertThat(normalizer.epoch()).isZero();
        assertThat(normalized1.sampleRate()).isEqualTo(16_000);
        assertThat(normalized1.numChannels()).isEqualTo(1);
        assertThat(normalized1.samplesPerChannel()).isEqualTo(320);
        assertThat(normalized1.pcm16()[0]).isEqualTo((short) 1500);

        // Switch to 16kHz mono -> epoch increments to 1, fast-path exact passthrough
        short[] mono16k = new short[] {11, 22, 33};
        AudioFrame passthrough = AudioFrame.fromPcm16(mono16k, 16_000, 1);
        AudioFrame normalized2 = normalizer.normalize(passthrough);
        assertThat(normalizer.epoch()).isEqualTo(1L);
        assertThat(normalized2).isSameAs(passthrough);

        // Switch back to 48kHz mono -> epoch increments to 2
        short[] mono48k = new short[960];
        for (int i = 0; i < mono48k.length; i++) {
            mono48k[i] = 500;
        }
        AudioFrame normalized3 = normalizer.normalize(AudioFrame.fromPcm16(mono48k, 48_000, 1));
        assertThat(normalizer.epoch()).isEqualTo(2L);
        assertThat(normalized3.sampleRate()).isEqualTo(16_000);
        assertThat(normalized3.samplesPerChannel()).isEqualTo(320);
        assertThat(normalized3.pcm16()[0]).isEqualTo((short) 500);
    }

    @Test
    void audioSegmentValidatesInvariants() {
        AudioFrame frame16k = AudioFrame.create(16_000, 1, 160);
        assertThatThrownBy(() -> new AudioSegment(-1, 10, 16_000, 0, frame16k))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AudioSegment(10, 5, 16_000, 0, frame16k))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AudioSegment(0, 160, 8_000, 0, frame16k))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
