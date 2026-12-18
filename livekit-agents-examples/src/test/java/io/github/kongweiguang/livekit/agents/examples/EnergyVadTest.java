/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.examples;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechData;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadStream;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class EnergyVadTest {
    private static final int SAMPLE_RATE = 16_000;
    private static final int FRAME_SAMPLES = 320; // 20 ms
    private static final short LOUD = 8_000;
    private static final short SILENT = 0;

    @Test
    void emitsOrderedStartInferenceAndEndAcrossSpeechThenSilence() {
        EnergyVad vad = EnergyVad.builder()
                .rmsThreshold(0.05)
                .minSpeechDuration(Duration.ofMillis(60))
                .minSilenceDuration(Duration.ofMillis(40))
                .preRollFrames(2)
                .build();

        try (VadStream stream = vad.openStream(CancellationToken.none())) {
            stream.pushFrame(frame(SILENT));
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(SILENT));
            stream.pushFrame(frame(SILENT));

            List<VadEvent> events = drainAvailable(stream);
            assertThat(events).extracting(VadEvent::type).containsExactly(
                    VadEvent.Type.START_OF_SPEECH,
                    VadEvent.Type.INFERENCE_DONE,
                    VadEvent.Type.INFERENCE_DONE,
                    VadEvent.Type.INFERENCE_DONE,
                    VadEvent.Type.INFERENCE_DONE,
                    VadEvent.Type.END_OF_SPEECH);
            assertThat(events)
                    .allSatisfy(event -> {
                        assertThat(event.probability()).isBetween(0.0, 1.0);
                        assertThat(event.timestamp().isNegative()).isFalse();
                        assertThat(event.speechDuration().isNegative()).isFalse();
                    });
            assertThat(events.getFirst().timestamp()).isEqualTo(Duration.ZERO);
            assertThat(events.getFirst().speechDuration()).isEqualTo(Duration.ofMillis(60));
            assertThat(events.getLast().speechDuration()).isEqualTo(Duration.ofMillis(80));
            assertThat(stream.events().isEnded()).isFalse();
        }
    }

    @Test
    void trailingQuietFramesDoNotInflateSpeechDurationOrTriggerFalseBargeIn() {
        EnergyVad vad = EnergyVad.builder()
                .rmsThreshold(0.05)
                .minSpeechDuration(Duration.ofMillis(60))
                .minSilenceDuration(Duration.ofMillis(200))
                .preRollFrames(2)
                .build();
        try (VadStream stream = vad.openStream(CancellationToken.none())) {
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            for (int index = 0; index < 5; index++) {
                stream.pushFrame(frame(SILENT));
            }

            List<VadEvent> beforeEnd = drainAvailable(stream);
            assertThat(beforeEnd).noneMatch(event ->
                    event.type() == VadEvent.Type.END_OF_SPEECH);
            assertThat(beforeEnd)
                    .filteredOn(event -> event.type() == VadEvent.Type.INFERENCE_DONE)
                    .allSatisfy(event -> assertThat(event.speechDuration())
                            .as("trailing quiet frames must not extend speechDuration")
                            .isEqualTo(Duration.ofMillis(60)));

            for (int index = 0; index < 5; index++) {
                stream.pushFrame(frame(SILENT));
            }
            List<VadEvent> afterEnd = drainAvailable(stream);
            assertThat(afterEnd)
                    .filteredOn(event -> event.type() == VadEvent.Type.END_OF_SPEECH)
                    .singleElement()
                    .satisfies(event -> assertThat(event.speechDuration())
                            .isEqualTo(Duration.ofMillis(60)));
            assertThat(afterEnd)
                    .filteredOn(event -> event.type() == VadEvent.Type.INFERENCE_DONE)
                    .allSatisfy(event -> assertThat(event.speechDuration())
                            .isEqualTo(Duration.ofMillis(60)));
        }
    }

    @Test
    void endInputAndCloseReleaseCancellationRegistration() {
        AtomicBoolean registrationClosed = new AtomicBoolean();
        CancellationToken token = new CancellationToken() {
            @Override
            public boolean isCancelled() {
                return false;
            }

            @Override
            public Registration onCancel(Runnable listener) {
                return () -> registrationClosed.set(true);
            }
        };
        VadStream stream = new EnergyVad().openStream(token);
        try {
            stream.endInput();
            assertThat(registrationClosed).isTrue();
        } finally {
            stream.close();
        }
        assertThat(registrationClosed).isTrue();
    }

    @Test
    void preRollBackdatesSpeechStartTimestampByConfiguredFrameCount() {
        for (int preRollFrames : new int[] {3, 0}) {
            EnergyVad vad = EnergyVad.builder()
                    .rmsThreshold(0.05)
                    .minSpeechDuration(Duration.ofMillis(60))
                    .minSilenceDuration(Duration.ofMillis(40))
                    .preRollFrames(preRollFrames)
                    .build();
            try (VadStream stream = vad.openStream(CancellationToken.none())) {
                for (int index = 0; index < 5; index++) {
                    stream.pushFrame(frame(SILENT));
                }
                stream.pushFrame(frame(LOUD));
                stream.pushFrame(frame(LOUD));
                stream.pushFrame(frame(LOUD));

                List<VadEvent> events = drainAvailable(stream);
                assertThat(events.getFirst().type()).isEqualTo(VadEvent.Type.START_OF_SPEECH);
                Duration expected = preRollFrames == 3
                        ? Duration.ofMillis(40)
                        : Duration.ofMillis(100);
                assertThat(events.getFirst().timestamp()).isEqualTo(expected);
                assertThat(events.getFirst().speechDuration()).isEqualTo(Duration.ofMillis(60));
            }
        }
    }

    @Test
    void falseStartsBelowMinSpeechEmitNothingAndRecover() {
        EnergyVad vad = EnergyVad.builder()
                .rmsThreshold(0.05)
                .minSpeechDuration(Duration.ofMillis(60))
                .minSilenceDuration(Duration.ofMillis(40))
                .preRollFrames(2)
                .build();
        try (VadStream stream = vad.openStream(CancellationToken.none())) {
            for (int index = 0; index < 4; index++) {
                stream.pushFrame(frame(SILENT));
            }
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(SILENT));
            stream.pushFrame(frame(SILENT));
            assertThat(drainAvailable(stream)).isEmpty();

            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            assertThat(drainAvailable(stream)).extracting(VadEvent::type).containsExactly(
                    VadEvent.Type.START_OF_SPEECH,
                    VadEvent.Type.INFERENCE_DONE);
        }
    }

    @Test
    void flushFinalizesActiveSpeechEndInputCompletesAndRejectsFurtherFrames() {
        EnergyVad vad = EnergyVad.builder()
                .rmsThreshold(0.05)
                .minSpeechDuration(Duration.ofMillis(80))
                .minSilenceDuration(Duration.ofMillis(60))
                .preRollFrames(1)
                .build();
        try (VadStream stream = vad.openStream(CancellationToken.none())) {
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            stream.flush();
            stream.flush();
            assertThat(drainAvailable(stream)).extracting(VadEvent::type).containsExactly(
                    VadEvent.Type.START_OF_SPEECH,
                    VadEvent.Type.INFERENCE_DONE,
                    VadEvent.Type.END_OF_SPEECH);

            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            stream.endInput();
            stream.endInput();
            List<VadEvent> tail = drainUntilEnded(stream);
            assertThat(tail).extracting(VadEvent::type).containsExactly(
                    VadEvent.Type.START_OF_SPEECH,
                    VadEvent.Type.INFERENCE_DONE,
                    VadEvent.Type.END_OF_SPEECH);
            assertThat(stream.events().isEnded()).isTrue();
            assertThatThrownBy(() -> stream.pushFrame(frame(LOUD)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("ended");
            assertThatThrownBy(stream::flush)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("ended");
        }
    }

    @Test
    void cancellationRejectsFramesAndIdempotentCloseWakesStream() {
        EnergyVad vad = new EnergyVad();
        CancellationToken.Source source = CancellationToken.source();
        VadStream stream = vad.openStream(source.token());
        source.cancel();
        assertThatThrownBy(() -> stream.pushFrame(frame(LOUD)))
                .isInstanceOf(CancellationException.class);
        stream.close();
        stream.close();
    }

    @Test
    void adapterWithEnergyVadCapturesUtteranceFramesAndEmitsTranscript() {
        EnergyVad vad = EnergyVad.builder()
                .rmsThreshold(0.05)
                .minSpeechDuration(Duration.ofMillis(40))
                .minSilenceDuration(Duration.ofMillis(40))
                .preRollFrames(1)
                .build();
        AtomicInteger calls = new AtomicInteger();
        AtomicReference<AudioFrame> captured = new AtomicReference<>();
        Stt.BatchStt batchStt = (audio, options, token) -> {
            calls.incrementAndGet();
            captured.set(audio);
            return CompletableFuture.completedFuture(new SpeechData("hello energy", 0.9));
        };
        Stt stt = Stt.adaptWithVad(batchStt, vad);
        try (Stt.SttStream stream = stt.openStream(
                Stt.SttOptions.defaults(), CancellationToken.none())) {
            stream.pushFrame(frame(SILENT));
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(LOUD));
            stream.pushFrame(frame(SILENT));
            stream.pushFrame(frame(SILENT));
            stream.endInput();

            List<SpeechEvent> events = drainSttUntilEnded(stream);
            assertThat(events).extracting(SpeechEvent::type).containsExactly(
                    SpeechEvent.Type.START_OF_SPEECH,
                    SpeechEvent.Type.END_OF_SPEECH,
                    SpeechEvent.Type.FINAL_TRANSCRIPT);
            assertThat(events.getLast().data().text()).isEqualTo("hello energy");
            assertThat(calls).hasValue(1);
            AudioFrame utterance = captured.get();
            assertThat(utterance).isNotNull();
            assertThat(utterance.samplesPerChannel()).isEqualTo(FRAME_SAMPLES * 5);
            int peak = 0;
            for (short sample : utterance.pcm16()) {
                peak = Math.max(peak, Math.abs(sample));
            }
            assertThat(peak).isPositive();
        }
    }

    @Test
    void validatesConfigurationBounds() {
        assertThatThrownBy(() -> EnergyVad.builder().rmsThreshold(0.0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> EnergyVad.builder().rmsThreshold(Double.NaN).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> EnergyVad.builder()
                        .minSpeechDuration(Duration.ZERO).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> EnergyVad.builder()
                        .minSilenceDuration(Duration.ofMillis(-1)).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> EnergyVad.builder().preRollFrames(-1).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    private static AudioFrame frame(short value) {
        short[] pcm = new short[FRAME_SAMPLES];
        Arrays.fill(pcm, value);
        return AudioFrame.fromPcm16(pcm, SAMPLE_RATE, 1);
    }

    private static List<VadEvent> drainAvailable(VadStream stream) {
        List<VadEvent> events = new ArrayList<>();
        while (true) {
            Optional<VadEvent> next = stream.events().poll(Duration.ZERO);
            if (next.isEmpty()) {
                return events;
            }
            events.add(next.get());
        }
    }

    private static List<VadEvent> drainUntilEnded(VadStream stream) {
        List<VadEvent> events = new ArrayList<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (true) {
            Optional<VadEvent> next = stream.events().poll(Duration.ofMillis(20));
            if (next.isPresent()) {
                events.add(next.get());
                continue;
            }
            if (stream.events().isEnded()) {
                return events;
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out draining VAD events");
            }
        }
    }

    private static List<SpeechEvent> drainSttUntilEnded(Stt.SttStream stream) {
        List<SpeechEvent> events = new ArrayList<>();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (true) {
            Optional<SpeechEvent> next = stream.events().poll(Duration.ofMillis(20));
            if (next.isPresent()) {
                events.add(next.get());
                continue;
            }
            if (stream.events().isEnded()) {
                return events;
            }
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out draining STT events");
            }
        }
    }
}
