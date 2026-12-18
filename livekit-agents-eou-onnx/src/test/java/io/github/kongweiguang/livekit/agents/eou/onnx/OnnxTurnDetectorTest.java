/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eou.onnx;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.AgentHandoffItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.eou.onnx.internal.InferenceBackend;
import io.github.kongweiguang.livekit.agents.eou.onnx.internal.LanguageThresholds;
import io.github.kongweiguang.livekit.agents.eou.onnx.internal.Qwen2BpeTokenizer;
import io.github.kongweiguang.livekit.agents.eou.onnx.internal.TurnDetectorPrompt;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(60)
class OnnxTurnDetectorTest {

    @TempDir
    Path tempDir;

    @Test
    void normalizesTextAndFormatsChatMlMatchingPython() {
        assertThat(TurnDetectorPrompt.normalizeText("  Hello,   WORLD!!  "))
                .isEqualTo("hello world");
        assertThat(TurnDetectorPrompt.normalizeText("It's a well-known fact."))
                .isEqualTo("it's a well-known fact");
        assertThat(TurnDetectorPrompt.normalizeText("你好，世界！"))
                .isEqualTo("你好世界");
        assertThat(TurnDetectorPrompt.normalizeText("\u3000ＡＢＣ\u3000１２３\u3000"))
                .isEqualTo("abc 123");
        assertThat(TurnDetectorPrompt.normalizeText("Don't—stop…"))
                .isEqualTo("don'tstop");
        assertThat(TurnDetectorPrompt.normalizeText("   ")).isEmpty();

        ChatContext context = ChatContext.of(List.of(
                ChatMessage.system("ignored system"),
                ChatMessage.developer("ignored developer"),
                ChatMessage.user("Hello!!"),
                ChatMessage.user("   "),
                ChatMessage.assistant("Hi there."),
                new AgentHandoffItem("agent-a", "agent-b"),
                ChatMessage.user("How are you?")));
        assertThat(TurnDetectorPrompt.formatChatContext(context))
                .isEqualTo("<|im_start|>user\nhello<|im_end|>\n"
                        + "<|im_start|>assistant\nhi there<|im_end|>\n"
                        + "<|im_start|>user\nhow are you");

        ChatContext adjacent = ChatContext.of(List.of(
                ChatMessage.user("one!"),
                ChatMessage.user("two?"),
                ChatMessage.assistant("three.")));
        assertThat(TurnDetectorPrompt.formatChatContext(adjacent))
                .isEqualTo("<|im_start|>user\none two<|im_end|>\n"
                        + "<|im_start|>assistant\nthree");
        assertThat(TurnDetectorPrompt.formatChatContext(ChatContext.empty())).isEmpty();
    }

    @Test
    void keepsOnlyLastSixUserAssistantTurns() {
        List<ChatMessage> messages = new ArrayList<>();
        for (int index = 1; index <= 8; index++) {
            messages.add(index % 2 == 1
                    ? ChatMessage.user("m" + index + "!")
                    : ChatMessage.assistant("m" + index + "?"));
        }
        String formatted = TurnDetectorPrompt.formatChatContext(ChatContext.of(messages));
        assertThat(formatted).doesNotContain("m1").doesNotContain("m2");
        assertThat(formatted)
                .isEqualTo("<|im_start|>user\nm3<|im_end|>\n"
                        + "<|im_start|>assistant\nm4<|im_end|>\n"
                        + "<|im_start|>user\nm5<|im_end|>\n"
                        + "<|im_start|>assistant\nm6<|im_end|>\n"
                        + "<|im_start|>user\nm7<|im_end|>\n"
                        + "<|im_start|>assistant\nm8");
    }

    @Test
    void predictEndOfTurnFeedsTruncatedTokenIdsAndClampsProbability() throws Exception {
        Qwen2BpeTokenizer tokenizer = fixtureTokenizer();
        StubBackend backend = new StubBackend();
        LanguageThresholds thresholds = LanguageThresholds.fromJson(
                "{\"en\":{\"threshold\":0.55},\"zh\":{\"threshold\":0.82}}");
        OnnxTurnDetector detector =
                OnnxTurnDetector.forTesting(tokenizer, backend, thresholds, null);

        ChatContext context = ChatContext.of(List.of(
                ChatMessage.user("Hello!!"),
                ChatMessage.assistant("Hi."),
                ChatMessage.user("How are you?")));
        backend.result = 0.73;
        double probability = detector.predictEndOfTurn(
                context, "en", CancellationToken.none());
        assertThat(probability).isEqualTo(0.73);
        assertThat(backend.calls).hasSize(1);

        String prompt = TurnDetectorPrompt.formatChatContext(context);
        assertThat(backend.calls.getFirst())
                .containsExactly(tokenizer.encodeForModel(prompt));

        backend.result = 1.4;
        assertThat(detector.predictEndOfTurn(
                ChatContext.of(List.of(ChatMessage.user("hi"))),
                "en",
                CancellationToken.none())).isEqualTo(1.0);
        backend.result = -0.2;
        assertThat(detector.predictEndOfTurn(
                ChatContext.of(List.of(ChatMessage.user("hi"))),
                "en",
                CancellationToken.none())).isEqualTo(0.0);
        backend.result = Double.NaN;
        assertThatThrownBy(() -> detector.predictEndOfTurn(
                        ChatContext.of(List.of(ChatMessage.user("hi"))),
                        "en",
                        CancellationToken.none()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("non-finite");

        int callsBeforeEmpty = backend.calls.size();
        assertThat(detector.predictEndOfTurn(
                ChatContext.empty(), "en", CancellationToken.none())).isEqualTo(0.5);
        assertThat(backend.calls).hasSize(callsBeforeEmpty);

        String longText = String.join(" ", java.util.Collections.nCopies(90, "hello"));
        backend.result = 0.6;
        detector.predictEndOfTurn(
                ChatContext.of(List.of(ChatMessage.user(longText))),
                "en",
                CancellationToken.none());
        assertThat(backend.calls.getLast()).hasSize(OnnxTurnDetector.MAX_HISTORY_TOKENS);
    }

    @Test
    void predictEndOfTurnHonorsCancellationAndBackendFailures() throws Exception {
        Qwen2BpeTokenizer tokenizer = fixtureTokenizer();
        StubBackend backend = new StubBackend();
        OnnxTurnDetector detector = OnnxTurnDetector.forTesting(
                tokenizer, backend, LanguageThresholds.empty(), null);
        ChatContext context = ChatContext.of(List.of(ChatMessage.user("hello")));

        CancellationToken.Source cancelled = CancellationToken.source();
        cancelled.cancel();
        assertThatThrownBy(() -> detector.predictEndOfTurn(
                        context, "en", cancelled.token()))
                .isInstanceOf(CancellationException.class);
        assertThat(backend.calls).isEmpty();

        CancellationToken.Source cancelDuringPredict = CancellationToken.source();
        StubBackend cancellingBackend = new StubBackend();
        cancellingBackend.onPredict = cancelDuringPredict::cancel;
        OnnxTurnDetector cancellingDetector = OnnxTurnDetector.forTesting(
                tokenizer, cancellingBackend, LanguageThresholds.empty(), null);
        assertThatThrownBy(() -> cancellingDetector.predictEndOfTurn(
                        context, "en", cancelDuringPredict.token()))
                .isInstanceOf(CancellationException.class);

        StubBackend failingBackend = new StubBackend();
        failingBackend.failure = new IllegalStateException("boom");
        OnnxTurnDetector failingDetector = OnnxTurnDetector.forTesting(
                tokenizer, failingBackend, LanguageThresholds.empty(), null);
        assertThatThrownBy(() -> failingDetector.predictEndOfTurn(
                        context, "en", CancellationToken.none()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("boom");
    }

    @Test
    void languageLookupSupportsExactTagBaseFallbackAndCustomOverride() throws Exception {
        Qwen2BpeTokenizer tokenizer = fixtureTokenizer();
        LanguageThresholds thresholds = LanguageThresholds.fromJson(
                "{\"en\":{\"threshold\":0.55},\"en-US\":{\"threshold\":0.65},"
                        + "\"zh\":{\"threshold\":0.82}}");
        OnnxTurnDetector detector = OnnxTurnDetector.forTesting(
                tokenizer, new StubBackend(), thresholds, null);

        assertThat(detector.supportsLanguage("en")).isTrue();
        assertThat(detector.supportsLanguage("EN")).isTrue();
        assertThat(detector.supportsLanguage("en-US")).isTrue();
        assertThat(detector.supportsLanguage("zh-CN")).isTrue();
        assertThat(detector.supportsLanguage("ja")).isFalse();
        assertThat(detector.supportsLanguage("auto")).isFalse();
        assertThat(detector.supportsLanguage(null)).isFalse();
        assertThat(detector.supportsLanguage("  ")).isFalse();

        assertThat(detector.unlikelyThreshold("en")).isEqualTo(0.55);
        assertThat(detector.unlikelyThreshold("en-US")).isEqualTo(0.65);
        assertThat(detector.unlikelyThreshold("en-GB")).isEqualTo(0.55);
        assertThat(detector.unlikelyThreshold("zh_CN")).isEqualTo(0.82);
        assertThat(detector.unlikelyThreshold("ja")).isEqualTo(0.5);
        assertThat(detector.unlikelyThreshold(null)).isEqualTo(0.5);

        OnnxTurnDetector custom = OnnxTurnDetector.forTesting(
                tokenizer, new StubBackend(), thresholds, 0.77);
        assertThat(custom.supportsLanguage("ja")).isTrue();
        assertThat(custom.supportsLanguage("zh-CN")).isTrue();
        assertThat(custom.supportsLanguage(null)).isFalse();
        assertThat(custom.unlikelyThreshold("en-US")).isEqualTo(0.77);
        assertThat(custom.unlikelyThreshold("ja")).isEqualTo(0.77);
    }

    @Test
    void closeIsIdempotentAndPredictRejectsClosedDetector() throws Exception {
        StubBackend backend = new StubBackend();
        OnnxTurnDetector detector = OnnxTurnDetector.forTesting(
                fixtureTokenizer(), backend, LanguageThresholds.empty(), null);
        detector.close();
        detector.close();
        assertThat(backend.closeCount).isEqualTo(1);
        assertThatThrownBy(() -> detector.predictEndOfTurn(
                        ChatContext.of(List.of(ChatMessage.user("hi"))),
                        "en",
                        CancellationToken.none()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");
    }

    @Test
    void validatesOptionsAndMissingModelFilesAndOnnxErrors() throws Exception {
        assertThatThrownBy(() -> OnnxTurnDetector.builder().build())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("modelDirectory");
        assertThatThrownBy(() -> OnnxTurnDetector.builder().intraOpThreads(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OnnxTurnDetector.builder().unlikelyThreshold(-0.1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OnnxTurnDetector.builder().unlikelyThreshold(Double.NaN))
                .isInstanceOf(IllegalArgumentException.class);

        Path missingDir = tempDir.resolve("missing-dir");
        assertThatThrownBy(() -> OnnxTurnDetector.fromDirectory(missingDir))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("not a directory");

        Path emptyDir = Files.createDirectory(tempDir.resolve("empty"));
        assertThatThrownBy(() -> OnnxTurnDetector.fromDirectory(emptyDir))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("ONNX model not found");

        Path missingTokenizer = Files.createDirectory(tempDir.resolve("missing-tokenizer"));
        writeModelFiles(missingTokenizer, "not-onnx".getBytes(StandardCharsets.UTF_8));
        Files.delete(missingTokenizer.resolve(ModelType.TOKENIZER_FILENAME));
        assertThatThrownBy(() -> OnnxTurnDetector.fromDirectory(missingTokenizer))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("tokenizer file not found");

        Path missingLanguages = Files.createDirectory(tempDir.resolve("missing-languages"));
        writeModelFiles(missingLanguages, "not-onnx".getBytes(StandardCharsets.UTF_8));
        Files.delete(missingLanguages.resolve(ModelType.LANGUAGES_FILENAME));
        assertThatThrownBy(() -> OnnxTurnDetector.fromDirectory(missingLanguages))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("languages file not found");

        Path nestedModel = Files.createDirectory(tempDir.resolve("nested-model"));
        writeModelFiles(nestedModel, "not-a-valid-onnx-model".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> OnnxTurnDetector.fromDirectory(nestedModel))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to load turn detector ONNX model");

        Path flatModel = Files.createDirectory(tempDir.resolve("flat-model"));
        writeModelFiles(flatModel, "not-a-valid-onnx-model".getBytes(StandardCharsets.UTF_8));
        Files.delete(flatModel.resolve("onnx").resolve(ModelType.ONNX_FILENAME));
        Files.writeString(
                flatModel.resolve(ModelType.ONNX_FILENAME),
                "not-a-valid-onnx-model",
                StandardCharsets.UTF_8);
        assertThatThrownBy(() -> OnnxTurnDetector.fromDirectory(flatModel))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to load turn detector ONNX model");
    }

    @Test
    void rejectsMalformedLanguagesJson() {
        assertThatThrownBy(() -> LanguageThresholds.fromJson("[]"))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> LanguageThresholds.fromJson("{\"en\":{}}"))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("threshold");
        assertThatThrownBy(() -> LanguageThresholds.fromJson(
                        "{\"en\":{\"threshold\":1.5}}"))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("out of range");
    }

    private static Qwen2BpeTokenizer fixtureTokenizer() throws IOException {
        return Qwen2BpeTokenizer.fromTokenizerJson(
                TokenizerTestFixtures.tinyTokenizerJson(false));
    }

    private static void writeModelFiles(Path directory, byte[] modelBytes) throws IOException {
        Path onnxDirectory = Files.createDirectories(directory.resolve("onnx"));
        Files.write(onnxDirectory.resolve(ModelType.ONNX_FILENAME), modelBytes);
        Files.writeString(
                directory.resolve(ModelType.TOKENIZER_FILENAME),
                TokenizerTestFixtures.tinyTokenizerJson(false),
                StandardCharsets.UTF_8);
        Files.writeString(
                directory.resolve(ModelType.LANGUAGES_FILENAME),
                "{\"en\":{\"threshold\":0.5}}",
                StandardCharsets.UTF_8);
    }

    private static final class StubBackend implements InferenceBackend {
        private final List<long[]> calls = new CopyOnWriteArrayList<>();
        private double result = 0.75;
        private RuntimeException failure;
        private Runnable onPredict;
        private int closeCount;

        @Override
        public double predict(long[] inputIds) {
            calls.add(Arrays.copyOf(inputIds, inputIds.length));
            if (onPredict != null) {
                onPredict.run();
            }
            if (failure != null) {
                throw failure;
            }
            return result;
        }

        @Override
        public void close() {
            closeCount++;
        }
    }
}
