/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eou.onnx;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.eou.onnx.internal.Qwen2BpeTokenizer;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class Qwen2BpeTokenizerTest {

    @TempDir
    Path tempDir;

    @Test
    void parsesStringAndArrayMergesAndEncodesAsciiCjkAndSpecialTokens() throws Exception {
        Qwen2BpeTokenizer stringMerges =
                Qwen2BpeTokenizer.fromTokenizerJson(TokenizerTestFixtures.tinyTokenizerJson(false));
        Qwen2BpeTokenizer arrayMerges =
                Qwen2BpeTokenizer.fromTokenizerJson(TokenizerTestFixtures.tinyTokenizerJson(true));

        assertThat(stringMerges.vocabSize()).isEqualTo(265);
        assertThat(arrayMerges.vocabSize()).isEqualTo(265);

        assertThat(stringMerges.encode("hello")).containsExactly(259L);
        assertThat(arrayMerges.encode("hello")).containsExactly(259L);
        assertThat(stringMerges.encode("你好")).containsExactly(264L);
        assertThat(arrayMerges.encode("你好")).containsExactly(264L);

        long[] helloWorld = stringMerges.encode("hello world");
        assertThat(helloWorld)
                .containsExactly(259L, 32L, 119L, 111L, 114L, 108L, 100L);
        assertThat(arrayMerges.encode("hello world")).containsExactly(helloWorld);

        long[] special = stringMerges.encode("<|im_start|>user\nhello<|im_end|>");
        assertThat(special)
                .containsExactly(
                        1000L,
                        117L,
                        115L,
                        101L,
                        114L,
                        10L,
                        259L,
                        1001L);
        assertThat(arrayMerges.encode("<|im_start|>user\nhello<|im_end|>"))
                .containsExactly(special);
        assertThat(stringMerges.encode("hello!")).containsExactly(259L, 33L);
        assertThat(stringMerges.encode("")).isEmpty();
    }

    @Test
    void byteLevelEncodingUsesUtf8CjkBytes() {
        assertThat(TokenizerTestFixtures.byteLevelEncoded("你"))
                .hasSize(3);
        assertThat(TokenizerTestFixtures.byteLevelEncoded("你好"))
                .hasSize(6);
    }

    @Test
    void leftTruncatesModelInputTo128Tokens() throws Exception {
        Qwen2BpeTokenizer tokenizer =
                Qwen2BpeTokenizer.fromTokenizerJson(TokenizerTestFixtures.tinyTokenizerJson(false));
        String longText = String.join(" ", Collections.nCopies(90, "hello"));
        long[] full = tokenizer.encode(longText);
        assertThat(full.length).isGreaterThan(Qwen2BpeTokenizer.MAX_HISTORY_TOKENS);

        long[] truncated = tokenizer.encodeForModel(longText);
        assertThat(truncated).hasSize(128);
        assertThat(truncated).containsExactly(Arrays.copyOfRange(
                full, full.length - 128, full.length));

        assertThat(tokenizer.encodeForModel("hello")).containsExactly(259L);
    }

    @Test
    void rejectsMalformedTokenizersAndMissingFiles() throws Exception {
        assertThatThrownBy(() -> Qwen2BpeTokenizer.fromTokenizerJson("not-json"))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> Qwen2BpeTokenizer.fromTokenizerJson("[]"))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("expected a JSON object");
        assertThatThrownBy(() -> Qwen2BpeTokenizer.fromTokenizerJson(
                        "{\"model\":{\"vocab\":{\"a\":0},\"merges\":[\"badmerge\"]}}"))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("merge entry");
        assertThatThrownBy(() -> Qwen2BpeTokenizer.fromTokenizerJson(
                        "{\"model\":{\"vocab\":{\"a\":-1}}}"))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("out of range");
        assertThatThrownBy(() -> Qwen2BpeTokenizer.fromTokenizerJson(
                        tempDir.resolve("missing-tokenizer.json")))
                .isInstanceOf(IOException.class);
    }
}
