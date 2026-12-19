/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechData;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Stt.SttStream;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioInput;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedTts;
import io.github.kongweiguang.livekit.agents.testing.ScriptedVad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.OptionalDouble;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** End-to-end wiring checks for agent option overrides and STT-detected language. */
@Timeout(10)
class OptionsAndLanguageWiringTest {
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
    void agentSttOptionsAndSpeechDataLanguageReachStreamAndTurnDetector() throws Exception {
        ScriptedVad vad = new ScriptedVad(clock);
        LanguageStt stt = new LanguageStt();
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        Llm llm = (request, token) -> AsyncStream.of(List.of(LlmChunk.text("ok")));
        List<String> detectorLanguages = new CopyOnWriteArrayList<>();
        TurnDetector detector = new TurnDetector() {
            @Override
            public Capabilities capabilities() {
                return new Capabilities(true, false, false, 16_000);
            }

            @Override
            public Stream openStream(StreamOptions options, CancellationToken cancellationToken) {
                return new Stream() {
                    @Override
                    public void pushAudio(AudioFrame frame) {
                    }

                    @Override
                    public void onUserSpeechStart(SpeechBoundary boundary) {
                    }

                    @Override
                    public void onUserSpeechEnd(SpeechBoundary boundary) {
                    }

                    @Override
                    public CompletableFuture<Prediction> predict(
                            PredictionRequest request, CancellationToken token) {
                        detectorLanguages.add(request.language());
                        return CompletableFuture.completedFuture(new Prediction(
                                request.requestId(),
                                request.turnId(),
                                request.speechRevision(),
                                0.95,
                                OptionalDouble.empty(),
                                0.5,
                                Duration.ofMillis(5),
                                "test-eot"));
                    }

                    @Override
                    public void cancelPrediction(long requestId) {
                    }

                    @Override
                    public void reset(long turnId) {
                    }

                    @Override
                    public void close() {
                    }
                };
            }
        };
        SessionOptions options = SessionOptions.builder()
                .vad(vad)
                .stt(stt)
                .llm(llm)
                .tts(tts)
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.VAD)
                        .endpointing(EndpointingOptions.fixed(
                                Duration.ofMillis(50), Duration.ofMillis(500),
                                Duration.ofMillis(100)))
                        .build())
                .clock(clock)
                .build();
        AgentSession session = session(options);
        List<SessionEvent.UserInputTranscribed> transcripts = new CopyOnWriteArrayList<>();
        session.onEvent(event -> {
            if (event instanceof SessionEvent.UserInputTranscribed transcript) {
                transcripts.add(transcript);
            }
        });
        Agent agent = Agent.builder()
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.EOT)
                        .turnDetector(detector)
                        .endpointing(EndpointingOptions.fixed(
                                Duration.ofMillis(50), Duration.ofMillis(500),
                                Duration.ofMillis(100)))
                        .build())
                .sttOptions(new SttOptions("zh", true))
                .ttsOptions(new TtsOptions("zh", "voice-z"))
                .onUserTurnCompleted((context, chat, message) -> {
                    throw new StopResponseException("no reply for language test");
                })
                .build();
        session.start(agent, new FakeAudioInput(clock, 16_000, 1),
                new PipelineEngineTestSupport.ImmediateAudioOutput(),
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();
        awaitCondition(() -> stt.options.size() == 1 && stt.streams.size() == 1);
        assertThat(stt.options.getFirst()).isEqualTo(new SttOptions("zh", true));

        vad.latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        awaitCondition(() -> session.userState() == UserState.SPEAKING);
        session.awaitLoopBarrier();
        stt.latestStream().emit(new SpeechEvent(
                SpeechEvent.Type.FINAL_TRANSCRIPT,
                new SpeechData("bonjour", 1.0, "fr")));
        awaitFinalTranscript(session, transcripts, "bonjour");
        vad.latestStream().emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
        awaitCondition(() -> detectorLanguages.size() == 1);
        assertThat(detectorLanguages).containsExactly("fr");
        session.awaitLoopBarrier();
        clock.advance(Duration.ofMillis(50));
        awaitCondition(() -> userTexts(session).contains("bonjour"));

        vad.latestStream().emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
        awaitCondition(() -> session.userState() == UserState.SPEAKING);
        session.awaitLoopBarrier();
        stt.latestStream().emit(new SpeechEvent(
                SpeechEvent.Type.FINAL_TRANSCRIPT,
                new SpeechData("merci", 1.0, null)));
        awaitFinalTranscript(session, transcripts, "merci");
        vad.latestStream().emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
        awaitCondition(() -> detectorLanguages.size() == 2);
        assertThat(detectorLanguages).containsExactly("fr", "zh");
        session.awaitLoopBarrier();
        clock.advance(Duration.ofMillis(50));
        awaitCondition(() -> userTexts(session).contains("merci"));
    }

    @Test
    void agentTtsOptionsOverrideReachTtsOpenStream() throws Exception {
        ScriptedTts tts = new ScriptedTts(clock, 24_000, 1, 16);
        SessionOptions options = SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .ttsOptions(new TtsOptions("en", "session-voice"))
                .tts(tts)
                .clock(clock)
                .build();
        AgentSession session = session(options);
        session.start(Agent.builder()
                .ttsOptions(new TtsOptions("zh", "agent-voice"))
                .build(),
                null,
                new PipelineEngineTestSupport.ImmediateAudioOutput(),
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();

        session.say("hello");
        awaitCondition(() -> tts.streams().size() == 1);
        assertThat(tts.latestStream().options())
                .isEqualTo(new TtsOptions("zh", "agent-voice"));
    }

    private AgentSession session(SessionOptions options) {
        return PipelineEngineTestSupport.session(options, clock, sessions);
    }

    private static List<String> userTexts(AgentSession session) {
        return session.chatContext().items().stream()
                .filter(ChatMessage.class::isInstance)
                .map(ChatMessage.class::cast)
                .filter(message -> message.role() == ChatRole.USER)
                .map(ChatMessage::content)
                .toList();
    }

    private static void awaitFinalTranscript(
            AgentSession session,
            List<SessionEvent.UserInputTranscribed> transcripts,
            String text) throws InterruptedException {
        awaitCondition(() -> transcripts.stream()
                .anyMatch(event -> event.finalTranscript() && event.text().equals(text)));
        session.awaitLoopBarrier();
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

    /** STT that records options and exposes an externally driven event channel per stream. */
    private static final class LanguageStt implements Stt {
        private final List<SttOptions> options = new CopyOnWriteArrayList<>();
        private final List<LanguageStream> streams = new CopyOnWriteArrayList<>();

        @Override
        public SttStream openStream(SttOptions options, CancellationToken cancellationToken) {
            this.options.add(options);
            LanguageStream stream = new LanguageStream(cancellationToken);
            streams.add(stream);
            return stream;
        }

        LanguageStream latestStream() {
            return streams.getLast();
        }
    }

    /** Minimal streaming STT whose events are pushed by the test. */
    private static final class LanguageStream implements SttStream {
        private final AsyncStream.Channel<SpeechEvent> events = AsyncStream.channel(16);
        private final CancellationToken cancellationToken;

        private LanguageStream(CancellationToken cancellationToken) {
            this.cancellationToken = cancellationToken;
        }

        void emit(SpeechEvent event) {
            events.send(event, cancellationToken);
        }

        @Override
        public void pushFrame(AudioFrame frame) {
        }

        @Override
        public void flush() {
        }

        @Override
        public void endInput() {
        }

        @Override
        public AsyncStream<SpeechEvent> events() {
            return events;
        }

        @Override
        public void close() {
            events.close();
        }
    }
}
