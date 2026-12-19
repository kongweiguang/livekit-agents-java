/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.internal.turn.BackchannelPolicy.Assessment;
import io.github.kongweiguang.livekit.agents.internal.turn.BackchannelPolicy.Verdict;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import java.time.Duration;
import java.util.OptionalDouble;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link BackchannelPolicy} bilingual phrase, duration, and probability rules. */
class BackchannelPolicyTest {
    private final BackchannelPolicy policy = new BackchannelPolicy();
    private final InterruptionOptions defaults = InterruptionOptions.builder()
            .minDuration(Duration.ofMillis(300))
            .resumeFalseInterruption(true)
            .backchannelBoundary(Duration.ofSeconds(1), Duration.ofSeconds(1))
            .build();

    @Test
    void classifiesChineseAndEnglishBackchannelCuesWithPunctuation() {
        for (String phrase : new String[] {"嗯", "嗯。", "对的", "好的！", "知道了", "uh-huh", "Yeah,", "Okay!", "mm-hmm", "got it"}) {
            Assessment result = policy.evaluate(
                    phrase,
                    Duration.ofMillis(350),
                    OptionalDouble.empty(),
                    Duration.ofSeconds(2),
                    defaults);
            assertThat(result.verdict())
                    .as("phrase '%s' should be classified as backchannel", phrase)
                    .isEqualTo(Verdict.BACKCHANNEL);
        }
    }

    @Test
    void rejectsExplicitInterruptionAndSubstantiveMultiWordUtterances() {
        for (String phrase : new String[] {"等一下", "停", "不对", "wait", "stop", "hold on", "hello world", "今天天气怎么样"}) {
            Assessment result = policy.evaluate(
                    phrase,
                    Duration.ofMillis(400),
                    OptionalDouble.empty(),
                    Duration.ofMillis(500),
                    defaults);
            assertThat(result.verdict())
                    .as("phrase '%s' must not be suppressed as backchannel", phrase)
                    .isEqualTo(Verdict.NOT_BACKCHANNEL);
        }
    }

    @Test
    void usesDetectorBackchannelProbabilityWhenShortAndNonExplicit() {
        Assessment accepted = policy.evaluate(
                "cool",
                Duration.ofMillis(300),
                OptionalDouble.of(0.85),
                Duration.ofSeconds(2),
                defaults);
        assertThat(accepted.verdict()).isEqualTo(Verdict.BACKCHANNEL);

        Assessment explicitOverride = policy.evaluate(
                "stop",
                Duration.ofMillis(300),
                OptionalDouble.of(0.9),
                Duration.ofSeconds(2),
                defaults);
        assertThat(explicitOverride.verdict()).isEqualTo(Verdict.NOT_BACKCHANNEL);
    }

    @Test
    void sustainedDurationPreventsLongFillerSuppression() {
        Assessment longUhHuh = policy.evaluate(
                "uh-huh",
                Duration.ofMillis(1500),
                OptionalDouble.empty(),
                Duration.ofMillis(500),
                defaults);
        assertThat(longUhHuh.verdict()).isEqualTo(Verdict.NOT_BACKCHANNEL);
    }

    @Test
    void boundaryWindowHelpersRespectConfiguredStartAndEndDurations() {
        assertThat(BackchannelPolicy.isWithinStartBoundary(Duration.ofMillis(800), defaults))
                .isTrue();
        assertThat(BackchannelPolicy.isWithinStartBoundary(Duration.ofMillis(1500), defaults))
                .isFalse();
        assertThat(BackchannelPolicy.isWithinEndBoundary(Duration.ofMillis(1000), defaults))
                .isTrue();
        assertThat(BackchannelPolicy.isWithinEndBoundary(Duration.ofMillis(1001), defaults))
                .isFalse();
    }
}
