/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent.Type;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class TurnControllerTest {
    private FakeClock clock;
    private SessionLoop loop;
    private Recorder recorder;
    private TurnController controller;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
        loop = new SessionLoop("turn-controller-test", SessionLoopTest.fakeTimers(clock));
        recorder = new Recorder();
    }

    @AfterEach
    void tearDown() {
        if (controller != null) {
            onLoop(() -> controller.close());
        }
        loop.close();
        loop.awaitTermination(Duration.ofSeconds(1));
    }

    @Test
    void vadCommitsOneFinalAtMinDelayWithLanguage() {
        controller = controller(TurnMode.VAD, endpointing(100, 500, 200), true, 10_000);

        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.finalTranscript(" hello "), "en");
            controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH));
        });
        advance(Duration.ofMillis(99));
        assertThat(recorder.commits).isEmpty();

        advance(Duration.ofMillis(1));
        advance(Duration.ofSeconds(1));

        assertThat(recorder.commits).containsExactly("hello");
        assertThat(recorder.transcripts).containsExactly(new Transcript("hello", true, "en"));
        assertThat(recorder.states).contains(UserState.SPEAKING, UserState.LISTENING);
    }

    @Test
    void resumedSpeechCancelsPendingEndpointAndKeepsTurnAttribution() {
        controller = controller(TurnMode.VAD, endpointing(100, 500, 200), true, 10_000);
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.finalTranscript("hello"), "auto");
            controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH));
        });
        advance(Duration.ofMillis(50));

        onLoop(() -> controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH)));
        advance(Duration.ofSeconds(1));
        assertThat(recorder.commits).isEmpty();

        onLoop(() -> controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH)));
        advance(Duration.ofMillis(100));
        assertThat(recorder.commits).containsExactly("hello");
    }

    @Test
    void lateFinalInsideSttWindowCommitsImmediatelyAndOnlyOnce() {
        controller = controller(TurnMode.VAD, endpointing(100, 500, 200), true, 10_000);
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH));
        });
        advance(Duration.ofMillis(100));
        assertThat(recorder.commits).isEmpty();

        onLoop(() -> controller.onSttEvent(SpeechEvent.finalTranscript("late"), "auto"));
        advance(Duration.ofSeconds(1));

        assertThat(recorder.commits).containsExactly("late");
    }

    @Test
    void emptySpeechAndFinalOutsideAttributionWindowDoNotCommit() {
        controller = controller(TurnMode.VAD, endpointing(100, 500, 200), true, 10_000);
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.finalTranscript("   "), "auto");
            controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH));
        });
        advance(Duration.ofMillis(301));
        assertThat(recorder.commits).isEmpty();

        onLoop(() -> controller.onSttEvent(SpeechEvent.finalTranscript("too-late"), "auto"));
        advance(Duration.ofSeconds(1));

        assertThat(recorder.commits).isEmpty();
        assertThat(recorder.transcripts)
                .containsExactly(new Transcript("too-late", true, "auto"));
    }

    @Test
    void interimFallbackIsBoundedBySttTimeoutAndMaxDelay() {
        controller = controller(TurnMode.VAD, endpointing(100, 500, 1_000), true, 10_000);
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.interim("draft"), "auto");
            controller.onVadEvent(new VadEvent(Type.END_OF_SPEECH));
        });
        advance(Duration.ofMillis(499));
        assertThat(recorder.commits).isEmpty();

        advance(Duration.ofMillis(1));
        assertThat(recorder.commits).containsExactly("draft");
    }

    @Test
    void sttModeUsesSttBoundariesAndIgnoresIndependentVad() {
        controller = controller(TurnMode.STT, endpointing(100, 500, 200), true, 10_000);
        onLoop(() -> {
            controller.onVadEvent(new VadEvent(Type.START_OF_SPEECH));
            controller.onSttEvent(SpeechEvent.startOfSpeech(), "en");
            controller.onSttEvent(SpeechEvent.interim("hel"), "en");
            controller.onSttEvent(SpeechEvent.endOfSpeech(), "en");
        });
        advance(Duration.ofMillis(100));
        assertThat(recorder.commits).isEmpty();

        onLoop(() -> controller.onSttEvent(SpeechEvent.finalTranscript("hello"), "en"));
        assertThat(recorder.commits).containsExactly("hello");
        assertThat(recorder.transcripts).containsExactly(
                new Transcript("hel", false, "en"),
                new Transcript("hello", true, "en"));
    }

    @Test
    void manualModeCommitsOnceAndClearDropsBufferedText() {
        controller = controller(TurnMode.MANUAL, endpointing(100, 500, 200), true, 10_000);
        onLoop(() -> controller.onManualTranscript("first", "auto"));
        advance(Duration.ofSeconds(1));
        assertThat(recorder.commits).isEmpty();

        Optional<String> committed = onLoop(() -> controller.commitUserTurn());
        assertThat(committed).contains("first");
        assertThat(onLoop(() -> controller.commitUserTurn())).isEmpty();
        assertThat(recorder.commits).isEmpty();

        onLoop(() -> {
            controller.onSttEvent(SpeechEvent.interim("discard"), "auto");
            controller.clearUserTurn();
        });
        assertThat(onLoop(() -> controller.commitUserTurn())).isEmpty();
    }

    @Test
    void userAwayTimeoutFiresWithoutSleeping() {
        controller = controller(TurnMode.MANUAL, endpointing(100, 500, 200), true, 500);
        onLoop(() -> controller.onManualTranscript("hello", "auto"));
        advance(Duration.ofMillis(499));
        assertThat(recorder.states).doesNotContain(UserState.AWAY);

        advance(Duration.ofMillis(1));
        assertThat(recorder.states).contains(UserState.SPEAKING, UserState.AWAY);
    }

    private TurnController controller(
            TurnMode mode,
            EndpointingOptions endpointing,
            boolean sttEnabled,
            long awayMillis) {
        return loop.submit(() -> new TurnController(
                loop,
                mode,
                endpointing,
                Duration.ofMillis(awayMillis),
                sttEnabled,
                recorder)).join();
    }

    private static EndpointingOptions endpointing(
            long minMillis, long maxMillis, long finalMillis) {
        return EndpointingOptions.fixed(
                Duration.ofMillis(minMillis),
                Duration.ofMillis(maxMillis),
                Duration.ofMillis(finalMillis));
    }

    /**
     * Advances virtual time and drains loop callbacks plus timers they schedule at the new
     * instant. A single barrier is insufficient because an async timer callback can schedule a
     * zero-remaining timer after {@link FakeClock#advance} has already finished its due scan.
     */
    private void advance(Duration duration) {
        clock.advance(duration);
        for (int i = 0; i < 4; i++) {
            loop.submit(() -> null).join();
            clock.runDueTasks();
        }
        loop.submit(() -> null).join();
    }

    private void onLoop(Runnable action) {
        loop.submit(() -> {
            action.run();
            return null;
        }).join();
    }

    private <T> T onLoop(java.util.concurrent.Callable<T> action) {
        return loop.submit(action).join();
    }

    private record Transcript(String text, boolean finalTranscript, String language) {
    }

    private static final class Recorder implements TurnController.Callbacks {
        private final List<UserState> states = new CopyOnWriteArrayList<>();
        private final List<Transcript> transcripts = new CopyOnWriteArrayList<>();
        private final List<String> commits = new CopyOnWriteArrayList<>();

        @Override
        public void onUserStateChanged(UserState state) {
            states.add(state);
        }

        @Override
        public void onTranscript(String text, boolean finalTranscript, String language) {
            transcripts.add(new Transcript(text, finalTranscript, language));
        }

        @Override
        public void onTurnCompleted(String text) {
            commits.add(text);
        }
    }
}
