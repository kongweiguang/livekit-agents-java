/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioOutput;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.FakeTextOutput;
import io.github.kongweiguang.livekit.agents.testing.ScriptedTts;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Deterministic Phase 4B output-barrier and transcript/history integration tests. */
@Timeout(10)
class BargeInAndSyncTest {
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
    void interruptionBeforeFirstFrameCommitsNothingAndReplacementStartsCleanly() throws Exception {
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        FakeAudioOutput audio = new FakeAudioOutput(
                clock, 24_000, 1, Duration.ZERO, false, CancellationToken.none());
        RecordingTextOutput text = new RecordingTextOutput();
        AgentSession session = startSession(tts, null, audio, text);

        SpeechHandle old = session.say("not spoken");
        awaitTtsText(tts, "not spoken");
        session.interrupt().get(3, TimeUnit.SECONDS);

        assertThat(old.isInterrupted()).isTrue();
        assertThat(text.events()).isEmpty();
        assertThat(assistantMessages(session)).isEmpty();

        SpeechHandle replacement = session.say("replacement");
        awaitTtsText(tts, "replacement");
        emitAndFinish(tts, audio, 240);
        replacement.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(assistantMessages(session)).containsExactly(ChatMessage.assistant("replacement"));
        assertThat(audio.playedFrames()).hasSize(1);
        assertThat(audio.playedFrames().getFirst().samplesPerChannel()).isEqualTo(240);
        assertThat(text.finalizedSegments()).containsExactly("replacement");
    }

    @Test
    void inFlightCaptureCannotEscapeBarrierOrStartReplacementEarly() throws Exception {
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        FakeAudioOutput audio = new FakeAudioOutput(
                clock, 24_000, 1, Duration.ZERO, false, CancellationToken.none());
        RecordingTextOutput text = new RecordingTextOutput();
        AgentSession session = startSession(tts, null, audio, text);

        SpeechHandle old = session.say("old");
        awaitTtsText(tts, "old");
        tts.latestStream().emitAudio(frame(240), 0, false);
        awaitCondition(() -> audio.inFlightCount() == 1);

        CompletableFuture<Void> interruption = session.interrupt();
        awaitCondition(() -> audio.clearQueueCount() >= 1);
        assertThat(interruption).isNotDone();
        SpeechHandle replacement = session.say("new");
        assertThat(tts.streams()).hasSize(1);

        audio.completeAllInFlight();
        interruption.get(3, TimeUnit.SECONDS);
        awaitTtsText(tts, "new");
        emitAndFinish(tts, audio, 480);
        replacement.awaitDone().get(3, TimeUnit.SECONDS);
        old.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(audio.clearQueueCount()).isGreaterThanOrEqualTo(2);
        assertThat(audio.lateCompletionCount()).isEqualTo(1);
        assertThat(audio.capturedFrames()).hasSize(2);
        assertThat(audio.playedFrames()).hasSize(1);
        assertThat(audio.playedFrames().getFirst().samplesPerChannel()).isEqualTo(480);
        assertThat(assistantMessages(session)).containsExactly(ChatMessage.assistant("new"));
    }

    @Test
    void midPlaybackTimedTextPrefixIsIdenticalInCaptionsAndHistory() throws Exception {
        String script = "one two three four";
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        FakeAudioOutput audio = new FakeAudioOutput(
                clock, 24_000, 1, Duration.ZERO, false, CancellationToken.none());
        RecordingTextOutput text = new RecordingTextOutput();
        AgentSession session = startSession(tts, null, audio, text);

        SpeechHandle old = session.say(script);
        awaitTtsText(tts, script);
        tts.latestStream().emitTimedText(new Tts.TimedText(
                script, Duration.ZERO, Duration.ofSeconds(4), 0));
        tts.latestStream().emitAudio(frame(24_000), 0, false);
        awaitCondition(() -> audio.inFlightCount() == 1);
        audio.completeNextCapture();
        awaitCondition(() -> audio.currentPlayedSamples() == 24_000);
        awaitCondition(() -> text.emittedText().equals("one "));

        tts.latestStream().emitAudio(frame(24_000), 0, false);
        awaitCondition(() -> audio.inFlightCount() == 1);
        CompletableFuture<Void> interruption = session.interrupt();
        awaitCondition(() -> audio.clearQueueCount() >= 1);
        audio.completeAllInFlight();
        interruption.get(3, TimeUnit.SECONDS);
        old.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(text.finalizedSegments()).containsExactly("one ");
        assertThat(assistantMessages(session)).containsExactly(ChatMessage.assistant("one "));
        assertThat(text.finalizedSegments().getFirst())
                .isEqualTo(assistantMessages(session).getFirst().content());
        assertThat(text.flushCount()).hasValue(1);
        assertThat(audio.playedFrames()).hasSize(1);
    }

    @Test
    void normalCompletionPublishesOnlyAfterFullTranscriptAndHistoryCommit() throws Exception {
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        FakeAudioOutput audio = new FakeAudioOutput(
                clock, 24_000, 1, Duration.ZERO, false, CancellationToken.none());
        RecordingTextOutput text = new RecordingTextOutput();
        AgentSession session = startSession(tts, null, audio, text);

        SpeechHandle handle = session.say("complete");
        awaitTtsText(tts, "complete");
        emitAndFinish(tts, audio, 240);
        handle.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(handle.isInterrupted()).isFalse();
        assertThat(assistantMessages(session)).containsExactly(ChatMessage.assistant("complete"));
        assertThat(text.finalizedSegments()).containsExactly("complete");
        assertThat(text.flushCount()).hasValue(1);
    }

    @Test
    void durationFallbackPreservesCjkAndEmojiPrefixExactly() throws Exception {
        String script = "A😀你好B";
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        FakeAudioOutput audio = new FakeAudioOutput(
                clock, 24_000, 1, Duration.ZERO, false, CancellationToken.none());
        RecordingTextOutput text = new RecordingTextOutput();
        AgentSession session = startSession(tts, null, audio, text);

        SpeechHandle old = session.say(script);
        awaitTtsText(tts, script);
        tts.latestStream().emitAudio(frame(12_000), 0, false);
        awaitCondition(() -> audio.inFlightCount() == 1);
        audio.completeNextCapture();
        awaitCondition(() -> text.emittedText().equals("A😀你"));

        tts.latestStream().emitAudio(frame(12_000), 0, false);
        awaitCondition(() -> audio.inFlightCount() == 1);
        CompletableFuture<Void> interruption = session.interrupt();
        awaitCondition(() -> audio.clearQueueCount() >= 1);
        audio.completeAllInFlight();
        interruption.get(3, TimeUnit.SECONDS);
        old.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(text.finalizedSegments()).containsExactly("A😀你");
        assertThat(assistantMessages(session)).containsExactly(ChatMessage.assistant("A😀你"));
        assertThat(text.finalizedSegments().getFirst())
                .isEqualTo(assistantMessages(session).getFirst().content());
    }

    @Test
    void higherPriorityPreemptionUsesBarrierAndCommitsPrefixBeforeReplacement() throws Exception {
        String script = "one two three four";
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        FakeAudioOutput audio = new FakeAudioOutput(
                clock, 24_000, 1, Duration.ZERO, false, CancellationToken.none());
        RecordingTextOutput text = new RecordingTextOutput();
        AgentSession session = startSession(tts, null, audio, text);

        SpeechHandle old = session.say(script, 1, true);
        awaitTtsText(tts, script);
        tts.latestStream().emitTimedText(new Tts.TimedText(
                script, Duration.ZERO, Duration.ofSeconds(4), 0));
        tts.latestStream().emitAudio(frame(24_000), 0, false);
        awaitCondition(() -> audio.inFlightCount() == 1);
        audio.completeNextCapture();
        awaitCondition(() -> text.emittedText().equals("one "));
        tts.latestStream().emitAudio(frame(24_000), 0, false);
        awaitCondition(() -> audio.inFlightCount() == 1);

        SpeechHandle replacement = session.say("high", 10, true);
        awaitCondition(() -> audio.clearQueueCount() >= 1);
        assertThat(tts.streams()).hasSize(1);
        audio.completeAllInFlight();
        awaitTtsText(tts, "high");
        emitAndFinish(tts, audio, 240);
        replacement.awaitDone().get(3, TimeUnit.SECONDS);
        old.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(assistantMessages(session)).containsExactly(
                ChatMessage.assistant("one "), ChatMessage.assistant("high"));
        assertThat(text.finalizedSegments()).containsExactly("one ", "high");
        assertThat(audio.clearQueueCount()).isGreaterThanOrEqualTo(2);
    }

    @Test
    void completionInterruptionRaceNeverDoubleCommitsOrDoubleFinalizes() throws Exception {
        for (int iteration = 0; iteration < 6; iteration++) {
            ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
            FakeAudioOutput audio = new FakeAudioOutput(
                    clock, 24_000, 1, Duration.ZERO, false, CancellationToken.none());
            RecordingTextOutput text = new RecordingTextOutput();
            AgentSession session = startSession(tts, null, audio, text);
            SpeechHandle handle = session.say("race");
            awaitTtsText(tts, "race");
            tts.latestStream().emitAudio(frame(240), 0, true);
            tts.latestStream().complete();
            awaitCondition(() -> audio.inFlightCount() == 1);

            java.util.concurrent.CountDownLatch ready = new java.util.concurrent.CountDownLatch(2);
            java.util.concurrent.CountDownLatch start = new java.util.concurrent.CountDownLatch(1);
            java.util.concurrent.atomic.AtomicReference<Throwable> failure =
                    new java.util.concurrent.atomic.AtomicReference<>();
            Thread playout = Thread.ofVirtual().start(() -> {
                ready.countDown();
                try {
                    start.await();
                    audio.completeAllInFlight();
                } catch (Throwable thrown) {
                    failure.compareAndSet(null, thrown);
                }
            });
            Thread interrupter = Thread.ofVirtual().start(() -> {
                ready.countDown();
                try {
                    start.await();
                    session.interrupt().join();
                } catch (Throwable thrown) {
                    failure.compareAndSet(null, thrown);
                }
            });
            assertThat(ready.await(3, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            playout.join(3_000);
            interrupter.join(3_000);
            assertThat(playout.isAlive()).isFalse();
            assertThat(interrupter.isAlive()).isFalse();
            assertThat(failure.get()).isNull();
            handle.awaitDone().handle((ignored, thrown) -> null).get(3, TimeUnit.SECONDS);

            List<ChatMessage> assistants = assistantMessages(session);
            assertThat(handle.isDone()).isTrue();
            assertThat(assistants).hasSizeLessThanOrEqualTo(1);
            assertThat(text.finalizedSegments()).hasSize(assistants.size());
            if (!assistants.isEmpty()) {
                assertThat(text.finalizedSegments()).containsExactly(assistants.getFirst().content());
            }
        }
    }

    @Test
    void historyAndDoneWaitForOrderedCaptionTailAndFinalFlush() throws Exception {
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        FakeAudioOutput audio = new FakeAudioOutput(
                clock, 24_000, 1, Duration.ZERO, false, CancellationToken.none());
        FakeTextOutput text = new FakeTextOutput(clock, Duration.ofHours(1));
        AgentSession session = startSession(tts, null, audio, text);

        SpeechHandle handle = session.say("complete");
        awaitTtsText(tts, "complete");
        emitAndFinish(tts, audio, 240);

        assertThat(handle.awaitDone()).isNotDone();
        awaitCondition(() -> text.inFlightCount() > 0);
        text.completeNext();
        assertThat(handle.awaitDone()).isNotDone();
        // B18 commits ChatContext before waiting for caption flush, so assert handle.awaitDone()
        // stays incomplete until the ordered caption tail and final flush settle.
        for (int index = 0; index < 8; index++) {
            if (text.completedTranscriptions().stream()
                    .anyMatch(FakeTextOutput.Transcription::finalTranscript)) {
                break;
            }
            awaitCondition(() -> text.inFlightCount() > 0);
            text.completeNext();
        }
        handle.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(assistantMessages(session)).containsExactly(ChatMessage.assistant("complete"));
        assertThat(text.completedTranscriptions())
                .filteredOn(FakeTextOutput.Transcription::finalTranscript)
                .hasSize(1);
        assertThat(text.completedTranscriptions().stream()
                .map(FakeTextOutput.Transcription::text)
                .reduce("", String::concat))
                .isEqualTo("complete");
    }

    /**
     * Regression test for Ubuntu CI race where {@code SpeechRun.awaitCaptionOutput()} skipped
     * {@code synchronizer.awaitOutput()} on aborted runs: {@code interrupt()} must wait for an
     * in-flight finalized caption flush before returning.
     */
    @Test
    void midPlaybackInterruptionWaitsForDelayedCaptionFlushBeforeReturning() throws Exception {
        String script = "one two three four";
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        FakeAudioOutput audio = new FakeAudioOutput(
                clock, 24_000, 1, Duration.ZERO, false, CancellationToken.none());
        RecordingTextOutput delegate = new RecordingTextOutput();
        java.util.concurrent.CountDownLatch flushStarted =
                new java.util.concurrent.CountDownLatch(1);
        CompletableFuture<Void> flushGate = new CompletableFuture<>();
        TextOutput delayedFlush = new TextOutput() {
            @Override
            public CompletableFuture<Void> sendText(String text) {
                return delegate.sendText(text);
            }

            @Override
            public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
                return delegate.sendTranscription(text, finalTranscript);
            }

            @Override
            public CompletableFuture<Void> startSegment() {
                return delegate.startSegment();
            }

            @Override
            public CompletableFuture<Void> flush() {
                flushStarted.countDown();
                return flushGate.thenCompose(ignored -> delegate.flush());
            }

            @Override
            public void close() {
                delegate.close();
            }
        };
        AgentSession session = startSession(tts, null, audio, delayedFlush);

        SpeechHandle old = session.say(script);
        awaitTtsText(tts, script);
        tts.latestStream().emitTimedText(new Tts.TimedText(
                script, Duration.ZERO, Duration.ofSeconds(4), 0));
        tts.latestStream().emitAudio(frame(24_000), 0, false);
        awaitCondition(() -> audio.inFlightCount() == 1);
        audio.completeNextCapture();
        awaitCondition(() -> audio.currentPlayedSamples() == 24_000);
        awaitCondition(() -> delegate.emittedText().equals("one "));

        tts.latestStream().emitAudio(frame(24_000), 0, false);
        awaitCondition(() -> audio.inFlightCount() == 1);
        CompletableFuture<Void> interruption = session.interrupt();
        awaitCondition(() -> audio.clearQueueCount() >= 1);
        audio.completeAllInFlight();

        assertThat(flushStarted.await(3, TimeUnit.SECONDS)).isTrue();
        // B18: History commits while the delayed flush is still blocked; interrupt must wait.
        awaitCondition(() -> assistantMessages(session).equals(
                List.of(ChatMessage.assistant("one "))));
        assertThat(interruption).isNotDone();

        flushGate.complete(null);
        interruption.get(3, TimeUnit.SECONDS);
        old.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(delegate.finalizedSegments()).containsExactly("one ");
        assertThat(delegate.flushCount()).hasValue(1);
    }

    private AgentSession startSession(
            ScriptedTts tts,
            io.github.kongweiguang.livekit.agents.voice.AudioInput input,
            FakeAudioOutput audio,
            TextOutput text) {
        AgentSession session = PipelineEngineTestSupport.session(
                SessionOptions.builder()
                        .turnHandling(TurnHandlingOptions.builder()
                                .turnMode(TurnMode.MANUAL)
                                .build())
                        .tts(tts)
                        .clock(clock)
                        .build(),
                clock,
                sessions);
        session.start(Agent.builder().build(), input, audio, text).join();
        return session;
    }

    private static void awaitTtsText(ScriptedTts tts, String expected) throws InterruptedException {
        awaitCondition(() -> !tts.streams().isEmpty()
                && tts.latestStream().texts().contains(expected));
    }

    private static void emitAndFinish(
            ScriptedTts tts, FakeAudioOutput audio, int samples) throws InterruptedException {
        tts.latestStream().emitAudio(frame(samples), 0, true);
        tts.latestStream().complete();
        awaitCondition(() -> audio.inFlightCount() == 1);
        audio.completeAllInFlight();
    }

    private static AudioFrame frame(int samples) {
        return AudioFrame.fromPcm16(new short[samples], 24_000, 1);
    }

    private static List<ChatMessage> assistantMessages(AgentSession session) {
        return session.chatContext().items().stream()
                .filter(ChatMessage.class::isInstance)
                .map(ChatMessage.class::cast)
                .filter(message -> message.role() == ChatRole.ASSISTANT)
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

}
