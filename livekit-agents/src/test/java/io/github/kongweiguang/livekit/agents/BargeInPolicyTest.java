/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioInput;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioOutput;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedLlm;
import io.github.kongweiguang.livekit.agents.testing.ScriptedStt;
import io.github.kongweiguang.livekit.agents.testing.ScriptedTts;
import io.github.kongweiguang.livekit.agents.testing.ScriptedVad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Real-session deterministic tests for v2 interruption policy and B13 VAD speech duration truth. */
@Timeout(10)
class BargeInPolicyTest {
    private final List<AgentSession> sessions = new CopyOnWriteArrayList<>();
    private FakeClock clock;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
    }

    @AfterEach
    void tearDown() throws Exception {
        for (AgentSession session : sessions) {
            session.close();
            session.closed().get(3, TimeUnit.SECONDS);
        }
    }

    @Test
    void disabledPolicyBlocksUserBargeInButNotProgrammaticInterrupt() throws Exception {
        PolicyFixture fixture = fixture(InterruptionOptions.builder()
                .enabled(false)
                .minDuration(Duration.ZERO)
                .build());
        SpeechHandle old = fixture.say("old");
        fixture.startUserSpeech();
        fixture.interim("hello world");
        fixture.loopBarrier();

        assertThat(old.isInterrupted()).isFalse();
        fixture.session.interrupt().get(3, TimeUnit.SECONDS);
        assertThat(old.isInterrupted()).isTrue();
    }

    @Test
    void perSpeechUninterruptibleGuardBlocksUserBargeIn() throws Exception {
        PolicyFixture fixture = fixture(InterruptionOptions.builder()
                .minDuration(Duration.ZERO)
                .build());
        SpeechHandle old = fixture.session.say("alert", 5, false);
        fixture.awaitTtsText("alert");
        fixture.startUserSpeech();
        fixture.interim("hello world");
        fixture.loopBarrier();

        assertThat(old.isInterrupted()).isFalse();
        fixture.session.interrupt().get(3, TimeUnit.SECONDS);
    }

    @Test
    void minDurationRejectsBriefBurstAndAcceptsVadReportedThreshold() throws Exception {
        PolicyFixture fixture = fixture(InterruptionOptions.builder()
                .minDuration(Duration.ofMillis(100))
                .build());
        SpeechHandle old = fixture.say("old");
        fixture.startUserSpeech();
        fixture.vadInference(Duration.ofMillis(99), Duration.ofMillis(99));
        clock.advance(Duration.ofMillis(500));
        fixture.session.awaitLoopBarrier();
        assertThat(old.isInterrupted())
                .as("B13: wall-clock silence must not inflate VAD speech duration")
                .isFalse();

        fixture.vadInference(Duration.ofMillis(100), Duration.ofMillis(100));
        awaitCondition(old::isInterrupted);
    }

    @Test
    void briefBurstIsIgnoredAndQualifyingTurnCommitsAfterThreshold() throws Exception {
        PolicyFixture fixture = fixture(InterruptionOptions.builder()
                .minDuration(Duration.ofMillis(100))
                .build());
        SpeechHandle old = fixture.say("old");
        fixture.startUserSpeech();
        fixture.vadInference(Duration.ofMillis(50), Duration.ofMillis(50));
        clock.advance(Duration.ofMillis(50));
        fixture.endUserSpeech(Duration.ofMillis(50));
        clock.advance(Duration.ofMillis(100));
        fixture.loopBarrier();
        assertThat(old.isInterrupted()).isFalse();
        assertThat(contents(fixture.session)).doesNotContain("brief");

        fixture.startUserSpeech();
        fixture.vadInference(Duration.ofMillis(100), Duration.ofMillis(100));
        awaitCondition(old::isInterrupted);
        fixture.finalTranscript("next");
        fixture.endUserSpeech(Duration.ofMillis(100));
        clock.advance(Duration.ofMillis(20));
        awaitCondition(() -> contents(fixture.session).contains("next"));
    }

    @Test
    void agentInterruptionOverridesSessionPolicy() throws Exception {
        PolicyFixture fixture = new PolicyFixture(
                InterruptionOptions.builder().enabled(false).build(),
                Agent.builder()
                        .turnHandling(TurnHandlingOptions.builder()
                                .turnMode(TurnMode.VAD)
                                .endpointing(EndpointingOptions.fixed(
                                        Duration.ofMillis(20),
                                        Duration.ofMillis(500),
                                        Duration.ofMillis(100)))
                                .interruption(InterruptionOptions.builder()
                                        .enabled(true)
                                        .minDuration(Duration.ZERO)
                                        .build())
                                .build())
                        .build());
        SpeechHandle old = fixture.say("old");
        fixture.startUserSpeech();
        awaitCondition(old::isInterrupted);
    }

    @Test
    void minWordsCountsEnglishWordsFromLatestInterimSnapshot() throws Exception {
        PolicyFixture fixture = fixture(InterruptionOptions.builder()
                .minDuration(Duration.ZERO)
                .minWords(2)
                .build());
        SpeechHandle old = fixture.say("old");
        fixture.startUserSpeech();
        fixture.interim("hello");
        fixture.loopBarrier();
        assertThat(old.isInterrupted()).isFalse();

        fixture.startUserSpeech();
        fixture.interim("hello world");
        awaitCondition(old::isInterrupted);
    }

    @Test
    void minWordsCountsChineseIdeographsWithoutLatinSegmentation() throws Exception {
        PolicyFixture fixture = fixture(InterruptionOptions.builder()
                .minDuration(Duration.ZERO)
                .minWords(2)
                .build());
        SpeechHandle old = fixture.say("old");
        fixture.startUserSpeech();
        fixture.interim("你");
        fixture.loopBarrier();
        assertThat(old.isInterrupted()).isFalse();

        fixture.startUserSpeech();
        fixture.interim("你好");
        awaitCondition(old::isInterrupted);
    }

    @Test
    void explicitInterruptionWordBypassesMinWordsThreshold() throws Exception {
        PolicyFixture fixture = fixture(InterruptionOptions.builder()
                .minDuration(Duration.ZERO)
                .minWords(2)
                .build());
        SpeechHandle old = fixture.say("old");
        fixture.startUserSpeech();
        fixture.interim("stop");
        awaitCondition(old::isInterrupted);
    }

    @Test
    void interruptingUserTurnIsNotLostWhenBargeInWins() throws Exception {
        PolicyFixture fixture = fixture(InterruptionOptions.builder()
                .minDuration(Duration.ZERO)
                .build());
        SpeechHandle old = fixture.say("old");
        fixture.startUserSpeech();
        awaitCondition(old::isInterrupted);
        fixture.finalTranscript("question");
        fixture.endUserSpeech(Duration.ofMillis(100));
        clock.advance(Duration.ofMillis(20));

        awaitCondition(() -> contents(fixture.session).contains("question"));
        assertThat(contents(fixture.session)).contains("question");
        assertThat(assistantContents(fixture.session)).doesNotContain("");
    }

    @Test
    void interruptingTurnWaitsForOldBarrierBeforeHistoryCommit() throws Exception {
        PolicyFixture fixture = fixture(InterruptionOptions.builder()
                .minDuration(Duration.ZERO)
                .build());
        SpeechHandle old = fixture.say("old");
        fixture.tts.latestStream().emitAudio(
                AudioFrame.fromPcm16(new short[240], 24_000, 1), 0, false);
        awaitCondition(() -> fixture.audio.inFlightCount() == 1);

        fixture.startUserSpeech();
        awaitCondition(() -> fixture.audio.clearQueueCount() >= 1);
        fixture.finalTranscript("question");
        fixture.endUserSpeech(Duration.ofMillis(100));
        clock.advance(Duration.ofMillis(20));
        java.util.concurrent.CompletableFuture<Void> pending = fixture.session.interrupt();
        assertThat(contents(fixture.session)).doesNotContain("question");

        fixture.audio.completeAllInFlight();
        pending.get(3, TimeUnit.SECONDS);
        old.awaitDone().get(3, TimeUnit.SECONDS);
        awaitCondition(() -> contents(fixture.session).contains("question"));
        assertThat(assistantContents(fixture.session)).doesNotContain("");
    }

    private PolicyFixture fixture(InterruptionOptions interruption) throws Exception {
        return new PolicyFixture(interruption, Agent.builder().build());
    }

    private static List<String> contents(AgentSession session) {
        return session.chatContext().items().stream()
                .filter(ChatMessage.class::isInstance)
                .map(ChatMessage.class::cast)
                .map(ChatMessage::content)
                .toList();
    }

    private static List<String> assistantContents(AgentSession session) {
        return session.chatContext().items().stream()
                .filter(ChatMessage.class::isInstance)
                .map(ChatMessage.class::cast)
                .filter(message -> message.role() == ChatRole.ASSISTANT)
                .map(ChatMessage::content)
                .toList();
    }

    private static void awaitCondition(Condition condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.evaluate() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(condition.evaluate()).isTrue();
    }

    @FunctionalInterface
    private interface Condition {
        boolean evaluate();
    }

    private final class PolicyFixture {
        private final ScriptedVad vad = new ScriptedVad(clock);
        private final ScriptedStt stt = new ScriptedStt(clock);
        private final ScriptedLlm llm = new ScriptedLlm(clock);
        private final ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        private final FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);
        private final FakeAudioOutput audio = new FakeAudioOutput(
                clock, 24_000, 1, Duration.ZERO, false, CancellationToken.none());
        private final PipelineEngineTestSupport.ImmediateTextOutput text =
                new PipelineEngineTestSupport.ImmediateTextOutput();
        private final LinkedBlockingQueue<SessionEvent.UserInputTranscribed> transcripts =
                new LinkedBlockingQueue<>();
        private final AgentSession session;

        private PolicyFixture(InterruptionOptions interruption, Agent agent) throws Exception {
            session = PipelineEngineTestSupport.session(
                    SessionOptions.builder()
                            .vad(vad)
                            .stt(stt)
                            .llm(llm)
                            .tts(tts)
                            .turnHandling(TurnHandlingOptions.builder()
                                    .turnMode(TurnMode.VAD)
                                    .interruption(interruption)
                                    .endpointing(EndpointingOptions.fixed(
                                            Duration.ofMillis(20),
                                            Duration.ofMillis(500),
                                            Duration.ofMillis(100)))
                                    .build())
                            .clock(clock)
                            .build(),
                    clock,
                    sessions);
            session.onEvent(event -> {
                if (event instanceof SessionEvent.UserInputTranscribed transcribed) {
                    transcripts.add(transcribed);
                }
            });
            session.start(agent, input, audio, text).join();
            awaitCondition(() -> !vad.streams().isEmpty() && !stt.streams().isEmpty());
        }

        private SpeechHandle say(String text) throws InterruptedException {
            SpeechHandle handle = session.say(text);
            awaitTtsText(text);
            return handle;
        }

        private void awaitTtsText(String expected) throws InterruptedException {
            awaitCondition(() -> !tts.streams().isEmpty()
                    && tts.latestStream().texts().contains(expected));
        }

        private void startUserSpeech() throws InterruptedException {
            vad.latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
            awaitCondition(() -> session.userState() == UserState.SPEAKING);
            session.awaitLoopBarrier();
        }

        private void vadInference(Duration speechDuration, Duration rawSpeech) {
            vad.latestStream().emit(new VadEvent(
                    VadEvent.Type.INFERENCE_DONE,
                    1600L,
                    Duration.ofMillis(100),
                    0.9,
                    true,
                    speechDuration,
                    Duration.ZERO,
                    rawSpeech,
                    Duration.ZERO,
                    Duration.ZERO));
            session.awaitLoopBarrier();
        }

        private void endUserSpeech(Duration speechDuration) throws InterruptedException {
            vad.latestStream().emit(new VadEvent(
                    VadEvent.Type.END_OF_SPEECH,
                    Duration.ofMillis(100),
                    0.1,
                    speechDuration));
            awaitCondition(() -> session.userState() == UserState.LISTENING);
            session.awaitLoopBarrier();
        }

        private void interim(String value) throws InterruptedException {
            stt.latestStream().emitInterim(value);
            awaitTranscript(value, false);
        }

        private void finalTranscript(String value) throws InterruptedException {
            stt.latestStream().emitFinal(value);
            awaitTranscript(value, true);
        }

        private void awaitTranscript(String value, boolean finalTranscript)
                throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (System.nanoTime() < deadline) {
                SessionEvent.UserInputTranscribed event = transcripts.poll(
                        Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                if (event != null
                        && event.text().equals(value)
                        && event.finalTranscript() == finalTranscript) {
                    return;
                }
            }
            throw new AssertionError("Timed out waiting for user transcript " + value);
        }

        /** Runs after the provider callback and its barge-in evaluation on the serial loop. */
        private void loopBarrier() {
            session.clearUserTurn();
        }
    }
}
