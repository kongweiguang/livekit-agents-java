/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eot.smartturn.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import io.github.kongweiguang.livekit.agents.eot.smartturn.SmartTurnOptions;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(30)
class OrtSmartTurnModelTest {

    @TempDir
    Path tempDir;

    @Test
    void validatesSmartTurnOptionsAndResolvesModelPaths() {
        SmartTurnOptions defaults = SmartTurnOptions.defaults();
        assertThat(defaults.threshold()).isEqualTo(0.5);
        assertThat(defaults.maxWindowSeconds()).isEqualTo(8);
        assertThat(defaults.sampleRate()).isEqualTo(16_000);
        assertThat(defaults.intraOpThreads()).isBetween(1, 4);
        assertThat(defaults.expectedSha256()).isNull();
        assertThat(defaults.resolvedModelFile()).isNull();

        Path dir = tempDir.resolve("models");
        Path explicitFile = tempDir.resolve("custom.onnx");
        SmartTurnOptions fromDir = SmartTurnOptions.builder()
                .modelDirectory(dir)
                .expectedSha256("A".repeat(64))
                .build();
        assertThat(fromDir.resolvedModelFile())
                .isEqualTo(dir.resolve(SmartTurnOptions.DEFAULT_MODEL_FILENAME));
        assertThat(fromDir.expectedSha256()).isEqualTo("a".repeat(64));

        SmartTurnOptions fromFile = fromDir.toBuilder().modelFile(explicitFile).build();
        assertThat(fromFile.resolvedModelFile()).isEqualTo(explicitFile);

        assertThatThrownBy(() -> SmartTurnOptions.builder().threshold(-0.01).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SmartTurnOptions.builder().threshold(1.01).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SmartTurnOptions.builder().threshold(Double.NaN).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SmartTurnOptions.builder().sampleRate(8000).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SmartTurnOptions.builder().maxWindowSeconds(0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SmartTurnOptions.builder().intraOpThreads(0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SmartTurnOptions.builder().expectedSha256("deadbeef").build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SmartTurnOptions.builder().expectedSha256("z".repeat(64)).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void clampsProbabilitiesAndRejectsNonFiniteOutputs() {
        assertThat(OrtSmartTurnModel.clampProbability(-0.25)).isEqualTo(0.0);
        assertThat(OrtSmartTurnModel.clampProbability(0.0)).isEqualTo(0.0);
        assertThat(OrtSmartTurnModel.clampProbability(0.625)).isEqualTo(0.625);
        assertThat(OrtSmartTurnModel.clampProbability(1.0)).isEqualTo(1.0);
        assertThat(OrtSmartTurnModel.clampProbability(1.75)).isEqualTo(1.0);

        assertThatThrownBy(() -> OrtSmartTurnModel.clampProbability(Double.NaN))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> OrtSmartTurnModel.clampProbability(Double.POSITIVE_INFINITY))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> OrtSmartTurnModel.clampProbability(Double.NEGATIVE_INFINITY))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void loadRejectsMissingDirectoryAndCorruptOnnxFiles() throws Exception {
        SmartTurnOptions options = SmartTurnOptions.defaults();

        assertThatThrownBy(() -> OrtSmartTurnModel.load(tempDir.resolve("missing.onnx"), options))
                .isInstanceOf(FileNotFoundException.class);

        assertThatThrownBy(() -> OrtSmartTurnModel.load(tempDir, options))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("not a regular file");

        Path corrupt = tempDir.resolve("corrupt.onnx");
        Files.writeString(corrupt, "not-an-onnx-protobuf", StandardCharsets.UTF_8);
        assertThatThrownBy(() -> OrtSmartTurnModel.load(corrupt, options))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to load Smart Turn ONNX model");
    }

    @Test
    void loadsRealOnnxSessionSupportsConcurrentInferenceAndIdempotentClose() throws Exception {
        Path modelFile = tempDir.resolve("tiny-smart-turn.onnx");
        Files.write(modelFile, buildMinimalSmartTurnOnnxModel(800));

        SmartTurnOptions options = SmartTurnOptions.builder()
                .intraOpThreads(1)
                .modelFile(modelFile)
                .build();

        try (OrtSmartTurnModel model = OrtSmartTurnModel.load(modelFile, options)) {
            assertThat(model.outputFrames()).isEqualTo(800);
            assertThat(model.expectedFeatureLength()).isEqualTo(80 * 800);
            assertThat(model.isClosed()).isFalse();

            // Wrong feature length is rejected before ORT call
            assertThatThrownBy(() -> model.predict(new float[123]))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("64000");

            // Mean(0.0) -> Sigmoid(0.0) = 0.5
            float[] zeros = new float[80 * 800];
            assertThat(model.predict(zeros)).isCloseTo(0.5, within(1e-6));

            // Mean(2.0) -> Sigmoid(2.0) ~= 0.880797
            float[] twos = new float[80 * 800];
            Arrays.fill(twos, 2.0f);
            double expected = 1.0 / (1.0 + Math.exp(-2.0));
            assertThat(model.predict(twos)).isCloseTo(expected, within(1e-5));

            // Concurrent inference safety under read lock
            try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
                List<Future<Double>> futures = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    float[] input = (i % 2 == 0) ? zeros : twos;
                    futures.add(pool.submit((Callable<Double>) () -> model.predict(input)));
                }
                for (int i = 0; i < futures.size(); i++) {
                    double out = futures.get(i).get();
                    double want = (i % 2 == 0) ? 0.5 : expected;
                    assertThat(out).isCloseTo(want, within(1e-5));
                }
            }

            // Idempotent close + post-close rejection
            model.close();
            assertThat(model.isClosed()).isTrue();
            model.close();
            assertThatThrownBy(() -> model.predict(zeros))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("closed");
        }
    }

    /**
     * Builds a minimal valid ONNX opset-13 {@code ModelProto}:
     * {@code input_features[1, 80, frames] -> ReduceMean(axes=[1,2], keepdims=1) -> Sigmoid -> prob[1, 1, 1]}.
     */
    private static byte[] buildMinimalSmartTurnOnnxModel(int frames) {
        byte[] axesAttr = proto(out -> {
            writeString(out, 1, "axes");
            writeVarintField(out, 8, 1);
            writeVarintField(out, 8, 2);
            writeVarintField(out, 20, 7); // INTS
        });
        byte[] keepdimsAttr = proto(out -> {
            writeString(out, 1, "keepdims");
            writeVarintField(out, 3, 1);
            writeVarintField(out, 20, 2); // INT
        });
        byte[] reduceMeanNode = proto(out -> {
            writeString(out, 1, "input_features");
            writeString(out, 2, "mean");
            writeString(out, 4, "ReduceMean");
            writeBytes(out, 5, axesAttr);
            writeBytes(out, 5, keepdimsAttr);
        });
        byte[] sigmoidNode = proto(out -> {
            writeString(out, 1, "mean");
            writeString(out, 2, "prob");
            writeString(out, 4, "Sigmoid");
        });

        byte[] inputInfo = valueInfo("input_features", 1, 80, frames);
        byte[] outputInfo = valueInfo("prob", 1, 1, 1);

        byte[] graph = proto(out -> {
            writeBytes(out, 1, reduceMeanNode);
            writeBytes(out, 1, sigmoidNode);
            writeString(out, 2, "smart_turn_test");
            writeBytes(out, 11, inputInfo);
            writeBytes(out, 12, outputInfo);
        });
        byte[] opset = proto(out -> writeVarintField(out, 2, 13));

        return proto(out -> {
            writeVarintField(out, 1, 8); // ir_version = 8
            writeBytes(out, 7, graph);
            writeBytes(out, 8, opset);
        });
    }

    private static byte[] valueInfo(String name, long... dims) {
        byte[] shape = proto(out -> {
            for (long dim : dims) {
                writeBytes(out, 1, proto(d -> writeVarintField(d, 1, dim)));
            }
        });
        byte[] tensorType = proto(out -> {
            writeVarintField(out, 1, 1); // FLOAT
            writeBytes(out, 2, shape);
        });
        byte[] typeProto = proto(out -> writeBytes(out, 1, tensorType));
        return proto(out -> {
            writeString(out, 1, name);
            writeBytes(out, 2, typeProto);
        });
    }

    private static byte[] proto(java.util.function.Consumer<ByteArrayOutputStream> writer) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writer.accept(out);
        return out.toByteArray();
    }

    private static void writeVarintField(ByteArrayOutputStream out, int field, long value) {
        writeVarint(out, ((long) field << 3));
        writeVarint(out, value);
    }

    private static void writeString(ByteArrayOutputStream out, int field, String value) {
        writeBytes(out, field, value.getBytes(StandardCharsets.UTF_8));
    }

    private static void writeBytes(ByteArrayOutputStream out, int field, byte[] payload) {
        writeVarint(out, ((long) field << 3) | 2);
        writeVarint(out, payload.length);
        out.writeBytes(payload);
    }

    private static void writeVarint(ByteArrayOutputStream out, long value) {
        long v = value;
        while ((v & ~0x7FL) != 0) {
            out.write((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        out.write((int) v);
    }
}
