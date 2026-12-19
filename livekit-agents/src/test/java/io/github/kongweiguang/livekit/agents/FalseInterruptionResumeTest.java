/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static io.github.kongweiguang.livekit.agents.PipelineEngineTestSupport.await;
import static io.github.kongweiguang.livekit.agents.PipelineEngineTestSupport.messages;
import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.PipelineEngineTestSupport.EventRecorder;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioInput;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedStt;
import io.github.kongweiguang.livekit.agents.testing.ScriptedTts;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Deterministic end-to-end tests for candidate pause, false-interruption resume with zero duplicate
 * PCM/captions, and subsequent real barge-in truncation within the same speech generation.
 */
@Timeout(15)
class FalseInterruptionResumeTest {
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
    void candidatePauseResumesWithoutDuplicatePcmOrCaptionsThenConfirmsSecondRealBargeIn()
            throws Exception {
        ControllableVad vad = new ControllableVad();
        ScriptedStt stt = new ScriptedStt(clock);
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        PauseResumeAudioOutput audio = new PauseResumeAudioOutput();
        RecordingTextOutput text = new RecordingTextOutput();
        EventRecorder events = new EventRecorder();

        Llm unusedLlm = (request, token) -> AsyncStream.empty();
        AgentSession session = PipelineEngineTestSupport.session(
                SessionOptions.builder()
                        .vad(vad)
                        .stt(stt)
                        .llm(unusedLlm)
                        .tts(tts)
                        .turnHandling(TurnHandlingOptions.builder()
                                .turnMode(TurnMode.VAD)
                                .interruption(InterruptionOptions.builder()
                                        .enabled(true)
                                        .minDuration(Duration.ofMillis(200))
                                        .minWords(0)
                                        .resumeFalseInterruption(true)
                                        .falseInterruptionTimeout(Duration.ofSeconds(2))
                                        .build())
                                .build())
                        .clock(clock)
                        .build(),
                clock,
                sessions);
        session.onEvent(events);
        session.start(Agent.builder().build(), new FakeAudioInput(clock, 16_000, 1),
                audio, text).join();
        await(() -> vad.stream != null && !stt.streams().isEmpty());

        SpeechHandle speech = session.say("hello world friend");
        await(() -> !tts.streams().isEmpty());
        tts.latestStream().emitAudio(AudioFrame.fromPcm16(new short[24_000], 24_000, 1), 0, true);
        tts.latestStream().complete();
        await(() -> audio.capturedFrames.get() == 1);

        // Advance playhead partially to 400ms (emits prefix caption once).
        audio.advancePlayhead(Duration.ofMillis(400));
        await(() -> !text.deltas.isEmpty());
        String emittedBeforePause = String.join("", text.deltas);
        assertThat(emittedBeforePause).isNotEmpty();

        // Short 200ms candidate overlap pauses playout without destroying unplayed audio.
        vad.emit(new VadEvent(
                VadEvent.Type.START_OF_SPEECH, 3_200L, Duration.ofMillis(200), 0.9, true,
                Duration.ofMillis(200), Duration.ZERO, Duration.ofMillis(200), Duration.ZERO,
                Duration.ZERO));
        await(() -> audio.pauseCount.get() == 1);
        await(() -> events.all.stream()
                .anyMatch(SessionEvent.FalseInterruptionDetected.class::isInstance));
        assertThat(speech.isInterrupted()).isFalse();

        // While paused, stale playhead updates must not emit duplicate or advancing captions.
        audio.advancePlayhead(Duration.ofMillis(600));
        session.awaitLoopBarrier();
        assertThat(String.join("", text.deltas)).isEqualTo(emittedBeforePause);

        // Candidate speech ends with no words; false interruption timeout triggers seamless resume.
        vad.emit(new VadEvent(
                VadEvent.Type.END_OF_SPEECH, 6_400L, Duration.ofMillis(400), 0.05, false,
                Duration.ofMillis(200), Duration.ofMillis(200), Duration.ZERO,
                Duration.ofMillis(200), Duration.ZERO));
        await(() -> session.userState() == UserState.LISTENING);
        session.awaitLoopBarrier();
        clock.advance(Duration.ofSeconds(2));
        await(() -> audio.resumeCount.get() == 1);
        await(() -> events.all.stream()
                .anyMatch(SessionEvent.FalseInterruptionResumed.class::isInstance));
        assertThat(speech.isInterrupted()).isFalse();
        assertThat(audio.capturedFrames.get()).isEqualTo(1);
        assertThat(String.join("", text.deltas)).isEqualTo(emittedBeforePause);

        // Same generation: second real interruption (>= 2 words) confirms barge-in & truncates.
        vad.emit(new VadEvent(
                VadEvent.Type.START_OF_SPEECH, 12_800L, Duration.ofMillis(800), 0.95, true,
                Duration.ofMillis(200), Duration.ZERO, Duration.ofMillis(200), Duration.ZERO,
                Duration.ZERO));
        await(() -> session.userState() == UserState.SPEAKING);
        stt.latestStream().emitFinal("stop right now");
        await(() -> audio.clearCount.get() == 1);
        speech.awaitPlayout().get(3, TimeUnit.SECONDS);

        assertThat(speech.isInterrupted()).isTrue();
        assertThat(messages(session)).isNotEmpty();
        ChatMessage assistant = messages(session).stream()
                .filter(m -> m.role() == io.github.kongweiguang.livekit.agents.chat.ChatRole.ASSISTANT)
                .findFirst()
                .orElseThrow();
        assertThat("hello world friend").startsWith(assistant.content());
        assertThat(assistant.content()).isNotEqualTo("hello world friend");
    }

    private static final class ControllableVad implements Vad {
        private volatile ControllableVadStream stream;

        @Override
        public Capabilities capabilities() {
            return new Capabilities(true, true, true);
        }

        @Override
        public VadStream openStream(CancellationToken cancellationToken) {
            stream = new ControllableVadStream();
            return stream;
        }

        void emit(VadEvent event) {
            stream.events.send(event, CancellationToken.none());
        }
    }

    private static final class ControllableVadStream implements Vad.VadStream {
        private final AsyncStream.Channel<VadEvent> events = AsyncStream.channel(32);

        @Override
        public void pushFrame(AudioFrame frame) {
        }

        @Override
        public void flush() {
        }

        @Override
        public void endInput() {
            events.complete();
        }

        @Override
        public AsyncStream<VadEvent> events() {
            return events;
        }

        @Override
        public void close() {
            events.close();
        }
    }

    private static final class PauseResumeAudioOutput implements AudioOutput {
        private final AtomicInteger capturedFrames = new AtomicInteger();
        private final AtomicInteger pauseCount = new AtomicInteger();
        private final AtomicInteger resumeCount = new AtomicInteger();
        private final AtomicInteger clearCount = new AtomicInteger();
        private final AtomicBoolean paused = new AtomicBoolean();
        private final AtomicReference<Consumer<Duration>> playheadListener =
                new AtomicReference<>(d -> { });
        private final CompletableFuture<PlaybackFinishedEvent> playoutFuture =
                new CompletableFuture<>();
        private volatile Duration played = Duration.ZERO;

        @Override
        public int sampleRate() {
            return 24_000;
        }

        @Override
        public int numChannels() {
            return 1;
        }

        @Override
        public boolean supportsPauseResume() {
            return true;
        }

        @Override
        public boolean supportsPlayheadReporting() {
            return true;
        }

        @Override
        public void beginSegment() {
            played = Duration.ZERO;
            paused.set(false);
        }

        @Override
        public CompletableFuture<Void> captureFrame(AudioFrame frame) {
            capturedFrames.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<PlaybackFinishedEvent> pausePlayout() {
            pauseCount.incrementAndGet();
            paused.set(true);
            return CompletableFuture.completedFuture(
                    new PlaybackFinishedEvent(toSamples(played), played, false));
        }

        @Override
        public CompletableFuture<Void> resumePlayout() {
            resumeCount.incrementAndGet();
            paused.set(false);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> clearQueue() {
            clearCount.incrementAndGet();
            playoutFuture.complete(
                    new PlaybackFinishedEvent(toSamples(played), played, true));
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
            return playoutFuture;
        }

        @Override
        public Duration playedDuration() {
            return played;
        }

        @Override
        public AutoCloseable onPlayhead(Consumer<Duration> listener) {
            playheadListener.set(listener);
            return () -> playheadListener.set(d -> { });
        }

        void advancePlayhead(Duration target) {
            played = target;
            playheadListener.get().accept(target);
        }

        private static long toSamples(Duration duration) {
            return duration.toMillis() * 24L;
        }

        @Override
        public void close() {
            playoutFuture.complete(new PlaybackFinishedEvent(toSamples(played), played, true));
        }
    }

    private static final class RecordingTextOutput implements TextOutput {
        private final List<String> deltas = new CopyOnWriteArrayList<>();

        @Override
        public CompletableFuture<Void> sendText(String text) {
            deltas.add(text);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
            if (!text.isEmpty()) {
                deltas.add(text);
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {
        }
    }
}
