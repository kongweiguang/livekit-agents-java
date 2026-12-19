/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.internal.turn.EndpointingPolicy.PauseContext;
import io.github.kongweiguang.livekit.agents.internal.turn.EndpointingPolicy.ResolvedDelays;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import java.time.Duration;
import java.time.Instant;
import org.junit.jupiter.api.Test;

/** Unit tests for bounded EMA {@link DynamicEndpointing} and {@link EndpointingPolicy}. */
class DynamicEndpointingTest {

    @Test
    void learnsIntraTurnHesitationPausesWithinFloorAndCeiling() {
        DynamicEndpointing dynamic = new DynamicEndpointing(
                Duration.ofMillis(300), Duration.ofMillis(2000), 0.5);

        assertThat(dynamic.minDelay()).isEqualTo(Duration.ofMillis(300));

        // First utterance [0s .. 1s]
        dynamic.onStartOfSpeech(Duration.ZERO, false);
        dynamic.onEndOfSpeech(Duration.ofSeconds(1), null);
        assertThat(dynamic.minDelay()).isEqualTo(Duration.ofMillis(300));

        // Pause 900ms, second utterance [1.9s .. 2.5s] -> EMA = 0.5 * 300 + 0.5 * 900 = 600ms
        dynamic.onStartOfSpeech(Duration.ofMillis(1900), false);
        dynamic.onEndOfSpeech(Duration.ofMillis(2500), null);
        assertThat(dynamic.minDelay()).isEqualTo(Duration.ofMillis(600));

        // Pause 5000ms (> maxDelay 2000ms) is ignored as a separate turn
        dynamic.onStartOfSpeech(Duration.ofMillis(7500), false);
        dynamic.onEndOfSpeech(Duration.ofMillis(8000), null);
        assertThat(dynamic.minDelay()).isEqualTo(Duration.ofMillis(600));
    }

    @Test
    void ignoresPauseAcrossCompletedAgentTurn() {
        DynamicEndpointing dynamic = new DynamicEndpointing(
                Duration.ofMillis(300), Duration.ofMillis(2500), 0.5);

        dynamic.onStartOfSpeech(Duration.ZERO, false);
        dynamic.onEndOfSpeech(Duration.ofSeconds(1), null);

        dynamic.onStartOfAgentSpeech(Duration.ofMillis(1200));
        dynamic.onEndOfAgentSpeech(Duration.ofMillis(2200));

        // User speaks after agent finishes: pause across agent turn must not inflate minDelay
        dynamic.onStartOfSpeech(Duration.ofMillis(2600), false);
        dynamic.onEndOfSpeech(Duration.ofMillis(3100), null);

        assertThat(dynamic.minDelay()).isEqualTo(Duration.ofMillis(300));
    }

    @Test
    void learnsFromImmediateFalseEotInterruption() {
        DynamicEndpointing dynamic = new DynamicEndpointing(
                Duration.ofMillis(300), Duration.ofMillis(2500), 0.5);

        // User finishes at 1.0s
        dynamic.onStartOfSpeech(Duration.ZERO, false);
        dynamic.onEndOfSpeech(Duration.ofSeconds(1), null);

        // Agent starts speaking at 1.6s (turnDelay = 600ms)
        dynamic.onStartOfAgentSpeech(Duration.ofMillis(1600));

        // User interrupts 200ms later at 1.8s (betweenUtterance = 800ms, interruptionDelay = 200ms <= 300ms)
        dynamic.onStartOfSpeech(Duration.ofMillis(1800), true);
        dynamic.onEndOfSpeech(Duration.ofMillis(2400), true);

        // EMA = 0.5 * 300 + 0.5 * 800 = 550ms
        assertThat(dynamic.minDelay()).isEqualTo(Duration.ofMillis(550));
    }

    @Test
    void skipsConfirmedNonInterruptionOutsideGracePeriod() {
        DynamicEndpointing dynamic = new DynamicEndpointing(
                Duration.ofMillis(300), Duration.ofMillis(2500), 0.5);

        dynamic.onStartOfSpeech(Duration.ZERO, false);
        dynamic.onEndOfSpeech(Duration.ofSeconds(1), null);
        dynamic.onStartOfAgentSpeech(Duration.ofMillis(1500));

        // Backchannel at 2.0s (500ms after agent start, outside 250ms grace period)
        dynamic.onStartOfSpeech(Duration.ofMillis(2000), true);
        dynamic.onEndOfSpeech(Duration.ofMillis(2200), false);

        assertThat(dynamic.minDelay()).isEqualTo(Duration.ofMillis(300));
    }

    @Test
    void clampsAlwaysInsideMinFloorAndMaxCeiling() {
        DynamicEndpointing dynamic = new DynamicEndpointing(
                Duration.ofMillis(400), Duration.ofMillis(1000), 0.0);

        dynamic.onStartOfSpeech(Duration.ZERO, false);
        dynamic.onEndOfSpeech(Duration.ofMillis(500), null);

        // Sample 100ms is below floor 400ms -> clamped to 400ms
        dynamic.onStartOfSpeech(Duration.ofMillis(600), false);
        dynamic.onEndOfSpeech(Duration.ofMillis(900), null);
        assertThat(dynamic.minDelay()).isEqualTo(Duration.ofMillis(400));

        // Update options with tighter maxDelay -> clamped to new maxDelay
        dynamic.onStartOfSpeech(Duration.ofMillis(1800), false);
        dynamic.onEndOfSpeech(Duration.ofMillis(2000), null);
        assertThat(dynamic.minDelay()).isEqualTo(Duration.ofMillis(900));

        dynamic.updateOptions(EndpointingOptions.dynamic(
                Duration.ofMillis(200), Duration.ofMillis(700), Duration.ofMillis(700), 0.5));
        assertThat(dynamic.minDelay()).isEqualTo(Duration.ofMillis(700));
    }

    @Test
    void endpointingPolicyExpandsToMaxDelayOnEotExtensionAndLearnsDynamically() {
        EndpointingPolicy policy = new EndpointingPolicy(EndpointingOptions.dynamic(
                Duration.ofMillis(300), Duration.ofMillis(2000), Duration.ofMillis(500), 0.5));
        Instant base = Instant.EPOCH;

        policy.onUserSpeechStart(base, false);
        policy.onUserSpeechEnd(base.plusSeconds(1), null);
        policy.onUserSpeechStart(base.plusMillis(1900), false);
        policy.onUserSpeechEnd(base.plusMillis(2400), null);

        ResolvedDelays normal = policy.resolve(new PauseContext(false, true));
        assertThat(normal.minDelay()).isEqualTo(Duration.ofMillis(600));
        assertThat(normal.maxDelay()).isEqualTo(Duration.ofMillis(2000));
        assertThat(normal.sttFinalTimeout()).isEqualTo(Duration.ofMillis(500));

        ResolvedDelays extended = policy.resolve(new PauseContext(true, true));
        assertThat(extended.minDelay()).isEqualTo(Duration.ofMillis(2000));
    }
}
