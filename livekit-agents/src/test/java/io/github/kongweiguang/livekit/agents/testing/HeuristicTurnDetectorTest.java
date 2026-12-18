/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.HeuristicTurnDetector;
import java.util.List;
import java.util.concurrent.CancellationException;
import org.junit.jupiter.api.Test;

class HeuristicTurnDetectorTest {

    private final HeuristicTurnDetector detector = new HeuristicTurnDetector();

    @Test
    void terminalPunctuationScoresHighForCjkAndEnglish() {
        for (String text : List.of("你好。", "你好？", "你好！", "hello.", "hello?", "hello!", "well…")) {
            assertThat(score(text)).as("terminal punctuation in %s", text).isEqualTo(0.90);
        }
        assertThat(score("He said \"hello.\"")).isEqualTo(0.90);
    }

    @Test
    void continuationPunctuationAndConnectorsScoreLow() {
        for (String text : List.of(
                "你好，", "hello,", "第一、", "原因：", "原因:",
                "然后", "因为", "但是", "不过", "就是", "那个", "嗯", "呃",
                "I think and", "I think but", "one or", "so", "because", "um", "uh",
                "well", "like")) {
            assertThat(score(text)).as("continuation in %s", text).isLessThan(0.5);
        }
        assertThat(score("我需要查询，")).isEqualTo(0.20);
        assertThat(score("I need to check and")).isEqualTo(0.20);
        assertThat(score("嗯")).isEqualTo(0.20);
    }

    @Test
    void unpunctuatedCompleteLookingUtteranceScoresMediumHigh() {
        assertThat(score("我今天想查询一下订单状态")).isEqualTo(0.70);
        assertThat(score("check my order status")).isEqualTo(0.70);
    }

    @Test
    void neutralAndEmptyInputsPlusLanguageSupportAndCancellation() {
        assertThat(detector.predictEndOfTurn(
                ChatContext.empty(), "auto", CancellationToken.none())).isEqualTo(0.50);
        assertThat(detector.predictEndOfTurn(
                ChatContext.of(List.of(ChatMessage.assistant("not user"))),
                "auto",
                CancellationToken.none())).isEqualTo(0.50);
        assertThat(detector.predictEndOfTurn(
                ChatContext.of(List.of(ChatMessage.user("   "))),
                "auto",
                CancellationToken.none())).isEqualTo(0.50);

        assertThat(detector.unlikelyThreshold("zh")).isEqualTo(0.5);
        assertThat(detector.unlikelyThreshold("en")).isEqualTo(0.5);
        assertThat(detector.unlikelyThreshold(null)).isEqualTo(0.5);
        assertThat(detector.supportsLanguage("zh")).isTrue();
        assertThat(detector.supportsLanguage("en")).isTrue();
        assertThat(detector.supportsLanguage("auto")).isTrue();
        assertThat(detector.supportsLanguage(null)).isTrue();

        HeuristicTurnDetector configured = new HeuristicTurnDetector(0.8);
        assertThat(configured.unlikelyThreshold()).isEqualTo(0.8);
        assertThat(configured.unlikelyThreshold("en")).isEqualTo(0.8);
        assertThatThrownBy(() -> new HeuristicTurnDetector(-0.1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new HeuristicTurnDetector(Double.NaN))
                .isInstanceOf(IllegalArgumentException.class);

        CancellationToken.Source cancelled = CancellationToken.source();
        cancelled.cancel();
        assertThatThrownBy(() -> detector.predictEndOfTurn(
                ChatContext.of(List.of(ChatMessage.user("hello."))),
                "en",
                cancelled.token()))
                .isInstanceOf(CancellationException.class);
    }

    private double score(String userText) {
        ChatContext context = ChatContext.of(List.of(ChatMessage.user(userText)));
        return detector.predictEndOfTurn(context, "auto", CancellationToken.none());
    }
}
