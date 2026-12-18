/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.model.SentenceTokenizer;
import io.github.kongweiguang.livekit.agents.model.SentenceTokenizer.Stream;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class SentenceTokenizerTest {

    @Test
    void englishPunctuationAndSpacingAreClean() {
        assertThat(tokenize("  Hello world! Next sentence? Third sentence; Tail", 1))
                .containsExactly("Hello world!", "Next sentence?", "Third sentence;", "Tail");
        assertThat(tokenize("Hello world. This is fine.", 1))
                .containsExactly("Hello world.", "This is fine.");
    }

    @Test
    void shortCjkSentencesEmitWithoutWaitingForFlush() {
        try (Stream stream = SentenceTokenizer.defaultTokenizer().openStream()) {
            stream.pushText("好的，没问题。");
            assertThat(stream.sentences().poll(Duration.ofSeconds(1)))
                    .contains("好的，没问题。");
            stream.pushText("太棒了！");
            assertThat(stream.sentences().poll(Duration.ofSeconds(1))).contains("太棒了！");
            stream.pushText("真的？");
            assertThat(stream.sentences().poll(Duration.ofSeconds(1))).contains("真的？");
            stream.pushText("慢慢来；");
            assertThat(stream.sentences().poll(Duration.ofSeconds(1))).contains("慢慢来；");
            stream.pushText("第一行\n");
            assertThat(stream.sentences().poll(Duration.ofSeconds(1))).contains("第一行");

            stream.endInput();
            assertThat(drain(stream)).isEmpty();
        }
    }

    @Test
    void mixedCjkAndEnglishBypassTheEnglishDelayWhenCjkIsPresent() {
        assertThat(tokenize("你好 world. 第二句！", 12))
                .containsExactly("你好 world.", "第二句！");
        assertThat(tokenize("Hello 你好.", 12)).containsExactly("Hello 你好.");
    }

    @Test
    void decimalsVersionsAndThousandsAreNotSentenceBoundaries() {
        String text = "Pi is 3.14, version v1.2.3 costs 1,000.50. Next";
        List<String> expected = List.of(
                "Pi is 3.14, version v1.2.3 costs 1,000.50.", "Next");

        assertThat(tokenize(text, 1)).containsExactlyElementsOf(expected);
        assertThat(tokenizeOneCharacterAtATime(text, 1)).containsExactlyElementsOf(expected);
    }

    @Test
    void commonAbbreviationsAndAcronymsAreProtected() {
        assertThat(tokenize("Mr. Smith and Mrs. Jones arrived. Dr. Brown left.", 1))
                .containsExactly("Mr. Smith and Mrs. Jones arrived.", "Dr. Brown left.");
        assertThat(tokenize("Use e.g. this, i.e. that, in the U.S. etc. Next", 1))
                .containsExactly("Use e.g. this, i.e. that, in the U.S. etc. Next");
        assertThat(tokenizeOneCharacterAtATime("Mr. Smith arrived. Next", 1))
                .containsExactly("Mr. Smith arrived.", "Next");
    }

    @Test
    void urlsAndDomainsAreProtected() {
        String text = "Visit https://example.com/a.b now. Mirror example.org stays. Next";
        List<String> expected = List.of(
                "Visit https://example.com/a.b now.",
                "Mirror example.org stays.",
                "Next");

        assertThat(tokenize(text, 1)).containsExactlyElementsOf(expected);
        assertThat(tokenizeOneCharacterAtATime(text, 1)).containsExactlyElementsOf(expected);
    }

    @Test
    void ellipsesDoNotSplitEvenAcrossSingleCharacterDeltas() {
        String text = "Wait... What happened? Next.. Last";
        List<String> expected = List.of("Wait... What happened?", "Next.. Last");

        assertThat(tokenize(text, 1)).containsExactlyElementsOf(expected);
        assertThat(tokenizeOneCharacterAtATime(text, 1)).containsExactlyElementsOf(expected);
        assertThat(tokenize("Wait… What?", 1)).containsExactly("Wait… What?");
    }

    @Test
    void trailingEnglishPunctuationRunsAreRevisitedOnTheNextDelta() {
        assertThat(tokenizeOneCharacterAtATime("Really?! Yes", 1))
                .containsExactly("Really?!", "Yes");
    }

    @Test
    void minimumLengthCoalescesShortEnglishButFlushReleasesEverything() {
        try (Stream stream = SentenceTokenizer.defaultTokenizer(12).openStream()) {
            stream.pushText("Hi. ");
            assertThat(stream.sentences().poll(Duration.ZERO)).isEmpty();
            stream.pushText("There. ");
            assertThat(stream.sentences().poll(Duration.ZERO)).isEmpty();
            stream.pushText("This is long enough. ");

            assertThat(stream.sentences().poll(Duration.ofSeconds(1)))
                    .contains("Hi. There. This is long enough.");
            stream.endInput();
            assertThat(drain(stream)).isEmpty();
        }

        try (Stream stream = SentenceTokenizer.defaultTokenizer(12).openStream()) {
            stream.pushText("Hi. Yo");
            stream.flush();
            assertThat(stream.sentences().poll(Duration.ofSeconds(1))).contains("Hi.");
            assertThat(stream.sentences().poll(Duration.ofSeconds(1))).contains("Yo");
            assertThat(stream.sentences().poll(Duration.ZERO)).isEmpty();
            assertThat(stream.sentences().isEnded()).isFalse();
            stream.endInput();
            assertThat(drain(stream)).isEmpty();
        }
    }

    @Test
    void zeroMinimumAndOneCharacterMixedStreamingPreserveBoundaries() {
        assertThat(tokenize("Hi. Yo.", 0)).containsExactly("Hi.", "Yo.");

        String text = "Mr. Smith paid 3.14 at example.com. 你好！Next";
        assertThat(tokenizeOneCharacterAtATime(text, 1))
                .containsExactly("Mr. Smith paid 3.14 at example.com.", "你好！", "Next");
    }

    @Test
    void flushReleasesUnpunctuatedTextAndEmptyInputStaysEmpty() {
        try (Stream stream = SentenceTokenizer.defaultTokenizer().openStream()) {
            stream.pushText("Short");
            stream.flush();
            assertThat(stream.sentences().poll(Duration.ofSeconds(1))).contains("Short");
            stream.pushText("  relation  ");
            stream.flush();
            assertThat(stream.sentences().poll(Duration.ofSeconds(1))).contains("relation");
            stream.pushText("  \t ");
            stream.flush();
            assertThat(stream.sentences().poll(Duration.ZERO)).isEmpty();
            stream.endInput();
            stream.endInput();
            assertThat(drain(stream)).isEmpty();
            assertThatThrownBy(() -> stream.pushText("late"))
                    .isInstanceOf(IllegalStateException.class);
        }

        assertThat(tokenize("", 0)).isEmpty();
        assertThat(tokenize(" \t\n ", 0)).isEmpty();
    }

    @Test
    void invalidConfigurationAndClosedStreamsHaveExplicitBehavior() {
        assertThatThrownBy(() -> SentenceTokenizer.defaultTokenizer(-1))
                .isInstanceOf(IllegalArgumentException.class);
        Stream stream = SentenceTokenizer.defaultTokenizer().openStream();
        stream.close();
        stream.close();

        assertThatThrownBy(() -> stream.pushText("text"))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(stream::flush).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(stream::endInput).isInstanceOf(IllegalStateException.class);
    }

    private static List<String> tokenize(String text, int minSentenceLength) {
        try (Stream stream = SentenceTokenizer.defaultTokenizer(minSentenceLength).openStream()) {
            stream.pushText(text);
            stream.endInput();
            return drain(stream);
        }
    }

    private static List<String> tokenizeOneCharacterAtATime(String text, int minSentenceLength) {
        try (Stream stream = SentenceTokenizer.defaultTokenizer(minSentenceLength).openStream()) {
            for (int offset = 0; offset < text.length();) {
                int codePoint = text.codePointAt(offset);
                stream.pushText(new String(Character.toChars(codePoint)));
                offset += Character.charCount(codePoint);
            }
            stream.endInput();
            return drain(stream);
        }
    }

    /** Uses bounded polls as failure detectors; normal EOS, not a timeout, ends the drain. */
    private static List<String> drain(Stream stream) {
        List<String> result = new ArrayList<>();
        while (true) {
            Optional<String> next = stream.sentences().poll(Duration.ofSeconds(1));
            if (next.isPresent()) {
                result.add(next.get());
                continue;
            }
            assertThat(stream.sentences().isEnded())
                    .as("tokenizer did not reach EOS after its input ended")
                    .isTrue();
            return result;
        }
    }
}
