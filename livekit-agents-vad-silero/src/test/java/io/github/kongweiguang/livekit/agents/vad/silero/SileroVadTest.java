/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.vad.silero;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import ai.onnxruntime.NodeInfo;
import ai.onnxruntime.OnnxJavaType;
import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtSession;
import ai.onnxruntime.TensorInfo;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent.Type;
import io.github.kongweiguang.livekit.agents.model.Vad.VadStream;
import io.github.kongweiguang.livekit.agents.vad.silero.internal.SileroModelState;
import io.github.kongweiguang.livekit.agents.vad.silero.internal.SileroProbabilityModel;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/**
 * Verifies the Silero plugin against the bundled ONNX model as well as deterministic seam tests
 * for timing rules that are hard to trigger with generated audio.
 */
@Timeout(90)
class SileroVadTest {

    @TempDir
    Path tempDir;

    @Test
    void bundledModelMatchesSileroV5TensorContract() throws Exception {
        byte[] modelBytes;
        try (InputStream input = SileroVad.class.getClassLoader().getResourceAsStream(
                "io/github/kongweiguang/livekit/agents/vad/silero/silero_vad.onnx")) {
            assertThat(input).isNotNull();
            modelBytes = input.readAllBytes();
        }
        assertThat(modelBytes).hasSize(2_327_524);
        try (OrtSession session = OrtEnvironment.getEnvironment().createSession(modelBytes)) {
            Map<String, NodeInfo> inputs = session.getInputInfo();
            assertThat(inputs.keySet()).containsExactlyInAnyOrder("input", "state", "sr");
            TensorInfo inputInfo = (TensorInfo) inputs.get("input").getInfo();
            assertThat(inputInfo.type).isEqualTo(OnnxJavaType.FLOAT);
            assertThat(inputInfo.getShape()).containsExactly(-1L, -1L);
            TensorInfo stateInfo = (TensorInfo) inputs.get("state").getInfo();
            assertThat(stateInfo.type).isEqualTo(OnnxJavaType.FLOAT);
            assertThat(stateInfo.getShape()).containsExactly(2L, -1L, 128L);
            TensorInfo sampleRateInfo = (TensorInfo) inputs.get("sr").getInfo();
            assertThat(sampleRateInfo.type).isEqualTo(OnnxJavaType.INT64);
            assertThat(sampleRateInfo.getShape()).isEmpty();

            Map<String, NodeInfo> outputs = session.getOutputInfo();
            assertThat(outputs.keySet()).containsExactlyInAnyOrder("output", "stateN");
            TensorInfo outputInfo = (TensorInfo) outputs.get("output").getInfo();
            assertThat(outputInfo.type).isEqualTo(OnnxJavaType.FLOAT);
            assertThat(outputInfo.getShape()).containsExactly(-1L, 1L);
            TensorInfo nextStateInfo = (TensorInfo) outputs.get("stateN").getInfo();
            assertThat(nextStateInfo.type).isEqualTo(OnnxJavaType.FLOAT);
            assertThat(nextStateInfo.getShape()).containsExactly(-1L, -1L, -1L);
        }
    }

    @Test
    void loadsBundledModelWithPythonDefaultsAnd16kSilenceStaysQuiet() {
        try (SileroVad vad = SileroVad.load()) {
            assertThat(vad.capabilities().streaming()).isTrue();
            assertThat(vad.capabilities().inferenceDoneEvents()).isTrue();
            assertThat(vad.capabilities().rawSilenceTracking()).isTrue();
            SileroVadOptions options = vad.options();
            assertThat(options.sampleRate()).isEqualTo(16000);
            assertThat(options.minSpeechDuration()).isEqualTo(Duration.ofMillis(50));
            assertThat(options.minSilenceDuration()).isEqualTo(Duration.ofMillis(250));
            assertThat(options.activationThreshold()).isEqualTo(0.5f);
            assertThat((double) options.deactivationThreshold())
                    .isCloseTo(0.35, within(1e-6));
            assertThat(options.forceCpu()).isTrue();
            assertThat(options.onnxFilePath()).isNull();

            VadStream stream = vad.openStream(CancellationToken.none());
            pushSilence(stream, 16000, 1, 1000);
            stream.endInput();
            List<VadEvent> events = drain(stream);

            assertThat(events).isNotEmpty();
            assertThat(events).noneMatch(event ->
                    event.type() == Type.START_OF_SPEECH || event.type() == Type.END_OF_SPEECH);
            List<VadEvent> inferenceEvents = eventsOfType(events, Type.INFERENCE_DONE);
            assertThat(inferenceEvents).hasSizeBetween(29, 32);
            assertThat(inferenceEvents).allSatisfy(event ->
                    assertThat(event.probability()).isLessThan(0.1));
            assertThat(inferenceEvents.getLast().speechDuration()).isEqualTo(Duration.ZERO);
            assertThat(inferenceEvents.getLast().timestamp())
                    .isGreaterThan(Duration.ZERO);
            assertThat(stream.events().isEnded()).isTrue();
            stream.close();
            stream.close();
        }
    }

    @Test
    void realOnnxSilenceAt48kStereoAnd8kMonoStayQuiet() {
        try (SileroVad vad = SileroVad.load()) {
            VadStream at48k = vad.openStream(CancellationToken.none());
            pushSilence(at48k, 48000, 2, 1000);
            at48k.endInput();
            List<VadEvent> events48 = drain(at48k);
            assertThat(eventsOfType(events48, Type.INFERENCE_DONE)).hasSizeBetween(29, 32);
            assertThat(events48).allSatisfy(event ->
                    assertThat(event.probability()).isLessThan(0.1));
            assertThat(events48).noneMatch(event -> event.type() == Type.START_OF_SPEECH);

            try (SileroVad vad8k = SileroVad.builder().sampleRate(8000).build()) {
                VadStream at8k = vad8k.openStream(CancellationToken.none());
                pushSilence(at8k, 8000, 1, 1000);
                at8k.endInput();
                List<VadEvent> events8 = drain(at8k);
                assertThat(eventsOfType(events8, Type.INFERENCE_DONE))
                        .hasSizeBetween(29, 32);
                assertThat(events8).allSatisfy(event ->
                        assertThat(event.probability()).isLessThan(0.1));
                assertThat(events8).noneMatch(event ->
                        event.type() == Type.START_OF_SPEECH);
            }
        }
    }

    @Test
    void trailingSilenceDoesNotInflatePublicSpeechDuration() {
        SileroVadOptions options = SileroVadOptions.builder()
                .minSpeechDuration(Duration.ofMillis(32))
                .minSilenceDuration(Duration.ofMillis(160))
                .build();
        SileroProbabilityModel amplitudeModel = state -> {
            float[] input = state.inputBuffer();
            int offset = state.contextSize();
            for (int i = offset; i < input.length; i++) {
                if (Math.abs(input[i]) > 0.01f) {
                    return 0.9f;
                }
            }
            return 0.0f;
        };
        try (SileroVad vad = SileroVad.withProbabilityModel(options, amplitudeModel)) {
            VadStream stream = vad.openStream(CancellationToken.none());
            stream.pushFrame(signalFrame(16000, 1, 1024, (short) 1000));
            stream.pushFrame(AudioFrame.create(16000, 1, 512 * 5));
            stream.endInput();
            List<VadEvent> events = drain(stream);

            assertThat(events).filteredOn(event ->
                    event.type() == Type.START_OF_SPEECH).hasSize(1);
            assertThat(events).filteredOn(event ->
                    event.type() == Type.END_OF_SPEECH).hasSize(1);
            List<VadEvent> inferenceEvents = eventsOfType(events, Type.INFERENCE_DONE);
            assertThat(inferenceEvents).hasSize(7);
            assertThat(inferenceEvents.get(0).speechDuration()).isEqualTo(Duration.ZERO);
            assertThat(inferenceEvents.get(1).speechDuration())
                    .isEqualTo(Duration.ofMillis(64));
            for (int index = 2; index < inferenceEvents.size(); index++) {
                assertThat(inferenceEvents.get(index).speechDuration())
                        .as("trailing silence window %d must not inflate speechDuration", index)
                        .isEqualTo(Duration.ofMillis(64));
            }
            VadEvent end = eventsOfType(events, Type.END_OF_SPEECH).getFirst();
            assertThat(end.speechDuration()).isEqualTo(Duration.ofMillis(64));
            VadEvent start = eventsOfType(events, Type.START_OF_SPEECH).getFirst();
            assertThat(start.speechDuration()).isEqualTo(Duration.ofMillis(32));
            assertThat(start.timestamp()).isEqualTo(Duration.ofMillis(32));
        }
    }

    @Test
    void flushPreservesStateWhileResetClearsModelStateContextFilterAndCounters() {
        SileroVadOptions options = SileroVadOptions.builder()
                .minSpeechDuration(Duration.ofMillis(64))
                .minSilenceDuration(Duration.ofSeconds(1))
                .build();
        SileroProbabilityModel statefulModel = state -> {
            boolean clean = state.context()[0] == 0.0f && state.rnnState()[0] == 0.0f;
            state.rnnState()[0] = 1.0f;
            return clean ? 0.9f : 0.1f;
        };
        try (SileroVad vad = SileroVad.withProbabilityModel(options, statefulModel)) {
            VadStream stream = vad.openStream(CancellationToken.none());
            stream.pushFrame(signalFrame(16000, 1, 512, (short) 1000));
            VadEvent first = stream.events().poll(Duration.ofSeconds(1)).orElseThrow();
            assertThat(first.probability()).isCloseTo(0.9, within(1e-6));
            assertThat(first.timestamp()).isEqualTo(Duration.ofMillis(32));
            assertThat(first.sampleIndex()).isEqualTo(512L);

            // flush() must keep stream active and preserve RNN state/counters
            stream.flush();
            stream.pushFrame(signalFrame(16000, 1, 512, (short) 1000));
            VadEvent second = stream.events().poll(Duration.ofSeconds(1)).orElseThrow();
            assertThat(second.probability()).isCloseTo(0.38, within(1e-6));
            assertThat(second.timestamp()).isEqualTo(Duration.ofMillis(64));
            assertThat(second.sampleIndex()).isEqualTo(1024L);

            // reset() must clear RNN state, exp filter, and sample counters
            stream.reset();
            stream.pushFrame(signalFrame(16000, 1, 512, (short) 1000));
            VadEvent afterReset = stream.events().poll(Duration.ofSeconds(1)).orElseThrow();
            assertThat(afterReset.probability())
                    .as("exp filter and RNN state must be cleared by reset")
                    .isCloseTo(0.9, within(1e-6));
            assertThat(afterReset.timestamp()).isEqualTo(Duration.ofMillis(32));
            assertThat(afterReset.sampleIndex()).isEqualTo(512L);
            assertThat(afterReset.speechDuration()).isEqualTo(Duration.ZERO);
            assertThat(afterReset.type()).isEqualTo(Type.INFERENCE_DONE);
            stream.endInput();
            stream.close();
        }
    }

    @Test
    void rawSilenceAndSpeechCountersAndSampleIndexAreExposedForSpeculativeEot() {
        SileroVadOptions options = SileroVadOptions.builder()
                .minSpeechDuration(Duration.ofMillis(32))
                .minSilenceDuration(Duration.ofMillis(250))
                .build();
        SileroProbabilityModel amplitudeModel = state -> {
            float[] input = state.inputBuffer();
            for (int i = state.contextSize(); i < input.length; i++) {
                if (Math.abs(input[i]) > 0.01f) {
                    return 0.95f;
                }
            }
            return 0.0f;
        };
        try (SileroVad vad = SileroVad.withProbabilityModel(options, amplitudeModel)) {
            VadStream stream = vad.openStream(CancellationToken.none());
            // 2 speech windows (64ms) + 8 silence windows (256ms >= 250ms)
            stream.pushFrame(signalFrame(16000, 1, 1024, (short) 1000));
            stream.pushFrame(AudioFrame.create(16000, 1, 512 * 8));
            stream.endInput();

            List<VadEvent> events = drain(stream);
            List<VadEvent> inferences = eventsOfType(events, Type.INFERENCE_DONE);
            assertThat(inferences).hasSize(10);
            // Window 7 silence (index 8 overall) = 224ms >= 200ms preemptive EOT trigger before EOS
            VadEvent seventhSilence = inferences.get(8);
            assertThat(seventhSilence.speaking()).isTrue();
            assertThat(seventhSilence.rawAccumulatedSilence()).isEqualTo(Duration.ofMillis(224));
            assertThat(seventhSilence.rawAccumulatedSpeech()).isEqualTo(Duration.ZERO);
            assertThat(seventhSilence.sampleIndex()).isEqualTo(9 * 512L);
            assertThat(seventhSilence.inferenceDuration()).isGreaterThanOrEqualTo(Duration.ZERO);

            VadEvent end = eventsOfType(events, Type.END_OF_SPEECH).getFirst();
            assertThat(end.speaking()).isFalse();
            assertThat(end.sampleIndex()).isEqualTo(10 * 512L);
            assertThat(end.silenceDuration()).isEqualTo(Duration.ofMillis(256));
            assertThat(end.rawAccumulatedSilence()).isEqualTo(Duration.ofMillis(256));
            assertThat(end.speechDuration()).isEqualTo(Duration.ofMillis(64));
        }
    }

    @Test
    void sampleRateSwitching48kTo16kTo48kRecoversWithoutDroppingFrames() {
        try (SileroVad vad = SileroVad.withProbabilityModel(
                SileroVadOptions.defaults(), state -> 0.0f)) {
            VadStream stream = vad.openStream(CancellationToken.none());
            // 10 x 20ms at 48kHz = 200ms, 10 x 20ms at 16kHz = 200ms, 10 x 20ms at 48kHz = 200ms -> 600ms total (~18 windows)
            for (int i = 0; i < 10; i++) {
                stream.pushFrame(AudioFrame.create(48_000, 2, 960));
            }
            for (int i = 0; i < 10; i++) {
                stream.pushFrame(AudioFrame.create(16_000, 1, 320));
            }
            for (int i = 0; i < 10; i++) {
                stream.pushFrame(AudioFrame.create(48_000, 1, 960));
            }
            stream.endInput();

            List<VadEvent> inferences = eventsOfType(drain(stream), Type.INFERENCE_DONE);
            assertThat(inferences).hasSize(19);
            assertThat(inferences.getLast().sampleIndex()).isEqualTo(9_600L);
            assertThat(inferences.getLast().timestamp()).isEqualTo(Duration.ofMillis(600));
        }
    }

    @Test
    void endInputEmitsClosingEndOfSpeechWhenSpeakingAtEof() {
        SileroVadOptions options = SileroVadOptions.builder()
                .minSpeechDuration(Duration.ofMillis(32))
                .minSilenceDuration(Duration.ofMillis(250))
                .build();
        try (SileroVad vad = SileroVad.withProbabilityModel(options, state -> 0.95f)) {
            VadStream stream = vad.openStream(CancellationToken.none());
            stream.pushFrame(signalFrame(16_000, 1, 1024, (short) 1000));
            stream.endInput();

            List<VadEvent> events = drain(stream);
            assertThat(events).extracting(VadEvent::type)
                    .containsExactly(
                            Type.INFERENCE_DONE,
                            Type.START_OF_SPEECH,
                            Type.INFERENCE_DONE,
                            Type.END_OF_SPEECH);
            VadEvent end = events.getLast();
            assertThat(end.speaking()).isFalse();
            assertThat(end.sampleIndex()).isEqualTo(1024L);
            assertThat(end.speechDuration()).isEqualTo(Duration.ofMillis(64));
        }
    }

    @Test
    void validationRejectsBadSampleRatesThresholdsAndMissingModelFiles() throws Exception {
        assertThatThrownBy(() -> SileroVad.builder().sampleRate(22050).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("8KHz and 16KHz");
        assertThatThrownBy(() -> SileroVadOptions.builder().activationThreshold(1.5).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SileroVadOptions.builder().activationThreshold(0.0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SileroVadOptions.builder().activationThreshold(Double.NaN).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SileroVadOptions.builder()
                .activationThreshold(0.5)
                .deactivationThreshold(0.0)
                .build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SileroVadOptions.builder()
                .activationThreshold(0.5)
                .deactivationThreshold(0.8)
                .build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SileroVadOptions.builder()
                .minSpeechDuration(Duration.ofMillis(-1))
                .build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SileroVadOptions.builder()
                .minSilenceDuration(Duration.ofMillis(-1))
                .build())
                .isInstanceOf(IllegalArgumentException.class);

        Path missing = tempDir.resolve("missing.onnx");
        assertThatThrownBy(() -> SileroVad.builder().onnxFilePath(missing).build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not found");
        Path directory = Files.createDirectory(tempDir.resolve("model-dir"));
        assertThatThrownBy(() -> SileroVad.load(directory))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("not a file");
    }

    @Test
    void multipleConcurrentStreamsShareOneOnnxSessionWithoutStateBleed() throws Exception {
        try (SileroVad vad = SileroVad.load();
                ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Supplier<StreamResult>> tasks = List.of(
                    () -> runSilenceStream(vad, 16000, 1, 500),
                    () -> runSilenceStream(vad, 48000, 2, 500),
                    () -> runSilenceStream(vad, 16000, 1, 640),
                    () -> runSilenceStream(vad, 8000, 1, 500));
            List<Future<StreamResult>> futures = new ArrayList<>();
            for (Supplier<StreamResult> task : tasks) {
                futures.add(executor.submit(task::get));
            }
            int[] expectedWindows = {16, 16, 20, 16};
            // 8 kHz -> 16 kHz linear upsampling holds back one fractional tail sample (7999/16000 s).
            Duration[] expectedTimestamps = {
                Duration.ofMillis(500),
                Duration.ofMillis(500),
                Duration.ofMillis(640),
                Duration.ofNanos(499_937_500L)
            };
            for (int index = 0; index < futures.size(); index++) {
                StreamResult result = futures.get(index).get(20, TimeUnit.SECONDS);
                assertThat(result.events())
                        .as("stream %d", index)
                        .noneMatch(event ->
                                event.type() == Type.START_OF_SPEECH
                                        || event.type() == Type.END_OF_SPEECH);
                List<VadEvent> inference = eventsOfType(
                        result.events(), Type.INFERENCE_DONE);
                assertThat(inference).hasSize(expectedWindows[index]);
                assertThat(inference.getLast().timestamp())
                        .isEqualTo(expectedTimestamps[index]);
                assertThat(inference).allSatisfy(event ->
                        assertThat(event.probability()).isLessThan(0.1));
            }
        }
    }

    @Test
    void endInputDrainsAcceptedEventsAndCloseIsIdempotent() {
        SileroVadOptions options = SileroVadOptions.builder()
                .minSpeechDuration(Duration.ofMillis(32))
                .minSilenceDuration(Duration.ofMinutes(1))
                .build();
        try (SileroVad vad = SileroVad.withProbabilityModel(options, state -> 0.0f)) {
            VadStream stream = vad.openStream(CancellationToken.none());
            stream.pushFrame(AudioFrame.create(16000, 1, 512));
            stream.endInput();
            assertThat(stream.events().next()).isPresent();
            assertThat(stream.events().next()).isEmpty();
            assertThat(stream.events().isEnded()).isTrue();
            stream.endInput();
            stream.close();
            stream.close();
            assertThatThrownBy(() -> stream.pushFrame(AudioFrame.create(16000, 1, 512)))
                    .isInstanceOf(IllegalStateException.class);

            VadStream tailOnly = vad.openStream(CancellationToken.none());
            tailOnly.pushFrame(AudioFrame.create(16000, 1, 100));
            tailOnly.endInput();
            VadEvent tailEvent = tailOnly.events().next().orElseThrow();
            assertThat(tailEvent.type()).isEqualTo(Type.INFERENCE_DONE);
            assertThat(tailEvent.sampleIndex()).isEqualTo(100L);
            assertThat(tailEvent.speaking()).isFalse();
            assertThat(tailOnly.events().next()).isEmpty();
            assertThat(tailOnly.events().isEnded()).isTrue();
            tailOnly.close();
        }
    }

    @Test
    void closeAndCancellationWakeBlockedConsumersAndProducers() throws Exception {
        SileroVadOptions options = SileroVadOptions.builder()
                .minSpeechDuration(Duration.ofMillis(32))
                .minSilenceDuration(Duration.ofMinutes(1))
                .build();
        try (SileroVad vad = SileroVad.withProbabilityModel(options, state -> 0.0f)) {
            VadStream closedStream = vad.openStream(CancellationToken.none());
            AtomicReference<Throwable> closeFailure = new AtomicReference<>();
            CountDownLatch closeStarted = new CountDownLatch(1);
            Thread closeConsumer = Thread.ofVirtual().name("silero-close-consumer").start(() -> {
                closeStarted.countDown();
                try {
                    closedStream.events().next();
                } catch (Throwable failure) {
                    closeFailure.set(failure);
                }
            });
            assertThat(closeStarted.await(2, TimeUnit.SECONDS)).isTrue();
            awaitWaiting(closeConsumer, Duration.ofSeconds(2));
            closedStream.close();
            closeConsumer.join(2000);
            assertThat(closeConsumer.isAlive()).isFalse();
            assertThat(closeFailure.get()).isInstanceOf(CancellationException.class);
            assertThat(closedStream.events().isEnded()).isTrue();

            CancellationToken.Source source = CancellationToken.source();
            VadStream cancelledStream = vad.openStream(source);
            AtomicReference<Throwable> cancelFailure = new AtomicReference<>();
            CountDownLatch cancelStarted = new CountDownLatch(1);
            Thread cancelConsumer = Thread.ofVirtual().name("silero-cancel-consumer").start(() -> {
                cancelStarted.countDown();
                try {
                    cancelledStream.events().next();
                } catch (Throwable failure) {
                    cancelFailure.set(failure);
                }
            });
            assertThat(cancelStarted.await(2, TimeUnit.SECONDS)).isTrue();
            awaitWaiting(cancelConsumer, Duration.ofSeconds(2));
            source.cancel();
            cancelConsumer.join(2000);
            assertThat(cancelConsumer.isAlive()).isFalse();
            assertThat(cancelFailure.get()).isInstanceOf(CancellationException.class);
            assertThat(cancelledStream.events().isEnded()).isTrue();
            assertThatThrownBy(() -> cancelledStream.pushFrame(
                    AudioFrame.create(16000, 1, 512)))
                    .isInstanceOf(CancellationException.class);

            CancellationToken.Source producerSource = CancellationToken.source();
            VadStream fullStream = vad.openStream(producerSource);
            AudioFrame frame = AudioFrame.create(16000, 1, 512);
            for (int index = 0; index < 512; index++) {
                fullStream.pushFrame(frame);
            }
            AtomicReference<Throwable> producerFailure = new AtomicReference<>();
            CountDownLatch producerStarted = new CountDownLatch(1);
            Thread blockedProducer = Thread.ofVirtual().name("silero-blocked-producer").start(() -> {
                producerStarted.countDown();
                try {
                    fullStream.pushFrame(frame);
                } catch (Throwable failure) {
                    producerFailure.set(failure);
                }
            });
            assertThat(producerStarted.await(2, TimeUnit.SECONDS)).isTrue();
            awaitWaiting(blockedProducer, Duration.ofSeconds(2));
            producerSource.cancel();
            blockedProducer.join(2000);
            assertThat(blockedProducer.isAlive()).isFalse();
            assertThat(producerFailure.get()).isInstanceOf(CancellationException.class);
            fullStream.close();
        }
    }

    @Test
    void endInputRunsZeroPaddedFinalInferenceForPartialWindowWhileSpeaking() {
        SileroVadOptions options = SileroVadOptions.builder()
                .minSpeechDuration(Duration.ofMillis(32))
                .minSilenceDuration(Duration.ofMillis(250))
                .build();
        List<float[]> seenTail = new ArrayList<>();
        try (SileroVad vad = SileroVad.withProbabilityModel(options, state -> {
            float[] input = state.inputBuffer();
            seenTail.add(Arrays.copyOfRange(input, state.contextSize(), input.length));
            return 0.95f;
        })) {
            VadStream stream = vad.openStream(CancellationToken.none());
            // 1 full window (512 samples) + 200 trailing samples while speaking
            stream.pushFrame(signalFrame(16_000, 1, 512, (short) 2000));
            stream.pushFrame(signalFrame(16_000, 1, 200, (short) 4000));
            stream.endInput();

            List<VadEvent> events = drain(stream);
            assertThat(events).extracting(VadEvent::type)
                    .containsExactly(
                            Type.INFERENCE_DONE,
                            Type.START_OF_SPEECH,
                            Type.INFERENCE_DONE,
                            Type.END_OF_SPEECH);
            assertThat(seenTail).hasSize(2);
            float[] paddedWindow = seenTail.get(1);
            assertThat(paddedWindow).hasSize(512);
            assertThat(paddedWindow[0]).isGreaterThan(0.05f);
            assertThat(paddedWindow[199]).isGreaterThan(0.05f);
            for (int i = 200; i < paddedWindow.length; i++) {
                assertThat(paddedWindow[i]).isZero();
            }
            VadEvent tailInference = events.get(2);
            assertThat(tailInference.sampleIndex()).isEqualTo(712L);
            VadEvent end = events.get(3);
            assertThat(end.sampleIndex()).isEqualTo(712L);
            assertThat(end.speaking()).isFalse();
            assertThat(end.speechDuration()).isEqualTo(Duration.ofNanos(Math.round(712.0 / 16_000.0 * 1_000_000_000.0)));
        }
    }

    @Test
    void endInputEvaluatesPartialTailForTentativeSpeechCrossingOnsetThreshold() {
        List<float[]> seenTail = new ArrayList<>();
        try (SileroVad vad = SileroVad.withProbabilityModel(SileroVadOptions.defaults(), state -> {
            float[] input = state.inputBuffer();
            seenTail.add(Arrays.copyOfRange(input, state.contextSize(), input.length));
            return 0.95f;
        })) {
            VadStream stream = vad.openStream(CancellationToken.none());
            // 32 ms (512 samples) + 24 ms partial tail (384 samples) = 56 ms >= 50 ms onset
            stream.pushFrame(signalFrame(16_000, 1, 512, (short) 2000));
            stream.pushFrame(signalFrame(16_000, 1, 384, (short) 4000));
            stream.endInput();

            List<VadEvent> events = drain(stream);
            assertThat(events).extracting(VadEvent::type)
                    .containsExactly(
                            Type.INFERENCE_DONE,
                            Type.INFERENCE_DONE,
                            Type.START_OF_SPEECH,
                            Type.END_OF_SPEECH);
            assertThat(seenTail).hasSize(2);
            float[] paddedTail = seenTail.get(1);
            assertThat(paddedTail).hasSize(512);
            assertThat(paddedTail[0]).isGreaterThan(0.05f);
            assertThat(paddedTail[383]).isGreaterThan(0.05f);
            for (int i = 384; i < paddedTail.length; i++) {
                assertThat(paddedTail[i]).isZero();
            }
            VadEvent start = events.get(2);
            assertThat(start.sampleIndex()).isEqualTo(896L);
            assertThat(start.speaking()).isTrue();
            assertThat(start.speechDuration()).isEqualTo(Duration.ofMillis(56));
            VadEvent end = events.get(3);
            assertThat(end.sampleIndex()).isEqualTo(896L);
            assertThat(end.speaking()).isFalse();
            assertThat(end.speechDuration()).isEqualTo(Duration.ofMillis(56));
        }
    }

    @Test
    void openStreamCancellationRaceLeavesZeroActiveStreams() throws Exception {
        try (SileroVad vad = SileroVad.withProbabilityModel(
                SileroVadOptions.defaults(), state -> 0.0f);
                ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 100; i++) {
                CancellationToken.Source source = CancellationToken.source();
                CountDownLatch ready = new CountDownLatch(2);
                CountDownLatch start = new CountDownLatch(1);
                Future<VadStream> openFuture = pool.submit(() -> {
                    ready.countDown();
                    start.await(2, TimeUnit.SECONDS);
                    try {
                        return vad.openStream(source.token());
                    } catch (CancellationException expected) {
                        return null;
                    }
                });
                Future<?> cancelFuture = pool.submit(() -> {
                    ready.countDown();
                    start.await(2, TimeUnit.SECONDS);
                    source.cancel();
                    return null;
                });
                assertThat(ready.await(2, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                VadStream opened = openFuture.get(5, TimeUnit.SECONDS);
                cancelFuture.get(5, TimeUnit.SECONDS);
                if (opened != null) {
                    opened.close();
                }
                assertThat(vad.activeStreamCount()).isZero();
            }
        }
    }

    private static StreamResult runSilenceStream(
            SileroVad vad, int sampleRate, int channels, int millis) {
        VadStream stream = vad.openStream(CancellationToken.none());
        try {
            pushSilence(stream, sampleRate, channels, millis);
            stream.endInput();
            return new StreamResult(drain(stream));
        } finally {
            stream.close();
        }
    }

    private static void pushSilence(
            VadStream stream, int sampleRate, int channels, int millis) {
        int remainingSamples = sampleRate * millis / 1000;
        int chunkSamples = Math.max(1, sampleRate * 20 / 1000);
        while (remainingSamples > 0) {
            int samples = Math.min(chunkSamples, remainingSamples);
            stream.pushFrame(AudioFrame.create(sampleRate, channels, samples));
            remainingSamples -= samples;
        }
    }

    private static AudioFrame signalFrame(
            int sampleRate, int channels, int samplesPerChannel, short amplitude) {
        short[] samples = new short[samplesPerChannel * channels];
        Arrays.fill(samples, amplitude);
        return AudioFrame.fromPcm16(samples, sampleRate, channels);
    }

    private static List<VadEvent> drain(VadStream stream) {
        List<VadEvent> events = new ArrayList<>();
        while (true) {
            Optional<VadEvent> next = stream.events().poll(Duration.ofSeconds(2));
            if (next.isEmpty()) {
                break;
            }
            events.add(next.get());
        }
        assertThat(stream.events().isEnded()).isTrue();
        return events;
    }

    private static List<VadEvent> eventsOfType(List<VadEvent> events, Type type) {
        return events.stream().filter(event -> event.type() == type).toList();
    }

    private static void awaitWaiting(Thread thread, Duration timeout) {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (thread.isAlive()) {
            Thread.State state = thread.getState();
            if (state == Thread.State.WAITING || state == Thread.State.TIMED_WAITING) {
                return;
            }
            if (System.nanoTime() >= deadline) {
                throw new AssertionError(
                        "Thread " + thread.getName() + " did not block in time; state=" + state);
            }
            Thread.onSpinWait();
        }
    }

    private record StreamResult(List<VadEvent> events) {
    }
}
