/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static io.github.kongweiguang.livekit.agents.SessionOptionsTestSupport.withClock;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentConfigurationException;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKind;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.OptionalDouble;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ConfigurationTest {

    @Test
    void sessionOptionsDefaultsAndToBuilderPreserveConfiguration() {
        FakeClock clock = new FakeClock();
        ScriptedVad vad = new ScriptedVad(clock);
        ScriptedStt stt = new ScriptedStt(clock);
        ScriptedLlm llm = new ScriptedLlm(clock);
        ScriptedTts tts = new ScriptedTts(clock);
        SttOptions sttOptions = new SttOptions("zh", false);
        TtsOptions ttsOptions = new TtsOptions("zh", "voice-a");
        SessionOptions options = withClock(SessionOptions.builder()
                .vad(vad)
                .stt(stt)
                .llm(llm)
                .tts(tts)
                .sttOptions(sttOptions)
                .ttsOptions(ttsOptions), clock)
                .build();

        assertThat(options.vad()).contains(vad);
        assertThat(options.stt()).contains(stt);
        assertThat(options.llm()).contains(llm);
        assertThat(options.tts()).contains(tts);
        assertThat(options.turnHandling().turnMode()).isEqualTo(TurnMode.AUTO);
        assertThat(options.turnHandling().turnDetector()).isEmpty();
        assertThat(options.sttOptions()).isEqualTo(sttOptions);
        assertThat(options.ttsOptions()).isEqualTo(ttsOptions);
        assertThat(options.userAwayTimeout()).isEqualTo(Duration.ofSeconds(15));
        assertThat(options.sessionCloseTimeout()).isEqualTo(Duration.ofSeconds(5));
        assertThat(options.clock()).isSameAs(clock);
        assertThat(options.turnHandling().endpointing()).isEqualTo(EndpointingOptions.defaults());
        assertThat(options.turnHandling().interruption()).isEqualTo(InterruptionOptions.defaults());

        SessionOptions copy = options.toBuilder().build();
        assertThat(copy.vad()).contains(vad);
        assertThat(copy.clock()).isSameAs(clock);
        assertThat(copy.turnHandling().turnDetector()).isEmpty();
        assertThat(copy.sttOptions()).isEqualTo(sttOptions);
        assertThat(copy.ttsOptions()).isEqualTo(ttsOptions);
    }

    @Test
    void sessionOptionsAllowOptionalProvidersButValidateEotDetector() {
        FakeClock clock = new FakeClock();
        SessionOptions manual = withClock(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build()),
                clock)
                .build();
        assertThat(manual.vad()).isEmpty();
        assertThat(manual.stt()).isEmpty();
        assertThat(manual.llm()).isEmpty();
        assertThat(manual.tts()).isEmpty();
        assertThat(manual.toBuilder().vad(null).stt(null).llm(null).tts(null).build().vad())
                .isEmpty();

        SessionOptions sttWithoutVad = withClock(SessionOptions.builder()
                .stt(new ScriptedStt(clock))
                .llm(new ScriptedLlm(clock))
                .tts(new ScriptedTts(clock))
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.STT).build()),
                clock)
                .build();
        assertThat(sttWithoutVad.vad()).isEmpty();
        assertThat(sttWithoutVad.stt()).isPresent();

        assertThatThrownBy(() -> TurnHandlingOptions.builder()
                        .turnMode(TurnMode.EOT)
                        .build())
                .isInstanceOf(AgentConfigurationException.class)
                .hasMessageContaining("turnDetector");
        TurnDetector detector = stubTurnDetector();
        TurnHandlingOptions eot = TurnHandlingOptions.builder()
                .turnMode(TurnMode.EOT)
                .turnDetector(detector)
                .build();
        assertThat(validOptionsBuilder(clock).turnHandling(eot).build()
                .turnHandling().turnDetector())
                .contains(detector);
    }

    @Test
    void sessionOptionsValidateNumericAndDurationBoundaries() {
        FakeClock clock = new FakeClock();

        assertThatThrownBy(() -> validOptionsBuilder(clock)
                .userAwayTimeout(Duration.ZERO)
                .build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> validOptionsBuilder(clock)
                .sessionCloseTimeout(Duration.ofNanos(-1))
                .build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SessionOptions.builder().sttOptions(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> SessionOptions.builder().ttsOptions(null))
                .isInstanceOf(NullPointerException.class);
    }

    @Test
    void endpointingFactoryAndValidationAreDeterministic() {
        EndpointingOptions options = EndpointingOptions.fixed(
                Duration.ofMillis(500), Duration.ofSeconds(3));

        assertThat(options.sttFinalTimeout()).isEqualTo(options.maxDelay());
        assertThat(EndpointingOptions.fixed(Duration.ZERO, Duration.ZERO).minDelay())
                .isEqualTo(Duration.ZERO);
        assertThatThrownBy(() -> EndpointingOptions.fixed(
                Duration.ofSeconds(2), Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> EndpointingOptions.fixed(
                Duration.ofNanos(-1), Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void interruptionDefaultsCustomBuilderAndValidation() {
        InterruptionOptions defaults = InterruptionOptions.defaults();
        assertThat(defaults.enabled()).isTrue();
        assertThat(defaults.minDuration()).isEqualTo(Duration.ofMillis(500));
        assertThat(defaults.minWords()).isZero();
        assertThat(defaults.discardAudioIfUninterruptible()).isFalse();

        InterruptionOptions custom = defaults.toBuilder()
                .enabled(false)
                .minDuration(Duration.ZERO)
                .minWords(2)
                .discardAudioIfUninterruptible(true)
                .build();
        assertThat(custom.enabled()).isFalse();
        assertThat(custom.minDuration()).isEqualTo(Duration.ZERO);
        assertThat(custom.minWords()).isEqualTo(2);
        assertThat(custom.discardAudioIfUninterruptible()).isTrue();
        assertThat(custom.toBuilder().minWords(3).build().minWords()).isEqualTo(3);

        assertThatThrownBy(() -> InterruptionOptions.builder()
                .minDuration(Duration.ofNanos(-1))
                .build())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("minDuration");
        assertThatThrownBy(() -> InterruptionOptions.builder().minWords(-1).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void roomOptionsDefaultsAndParticipantKindsAreDefensivelyCopied() {
        RoomOptions defaults = RoomOptions.defaults();
        assertThat(defaults.participantIdentity()).isEmpty();
        assertThat(defaults.participantKinds())
                .containsExactlyInAnyOrder(
                        ParticipantKind.STANDARD,
                        ParticipantKind.SIP,
                        ParticipantKind.INGRESS,
                        ParticipantKind.CONNECTOR,
                        ParticipantKind.BRIDGE)
                .doesNotContain(ParticipantKind.AGENT, ParticipantKind.EGRESS);
        assertThat(defaults.inputSampleRate()).isEqualTo(48_000);
        assertThat(defaults.outputSampleRate()).isEqualTo(48_000);
        assertThat(defaults.inputFrameSizeMs()).isEqualTo(20);
        assertThat(defaults.textInputEnabled()).isTrue();
        assertThat(defaults.transcriptionEnabled()).isTrue();
        assertThat(defaults.syncTranscription()).isTrue();
        assertThat(defaults.closeOnDisconnect()).isTrue();

        EnumSet<ParticipantKind> kinds = EnumSet.of(ParticipantKind.STANDARD);
        RoomOptions options = RoomOptions.builder().participantKinds(kinds).build();
        kinds.add(ParticipantKind.AGENT);

        assertThat(options.participantKinds()).containsExactly(ParticipantKind.STANDARD);
        assertThatThrownBy(() -> options.participantKinds().add(ParticipantKind.AGENT))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(options.toBuilder().build().participantKinds())
                .isEqualTo(options.participantKinds());
        assertThat(RoomOptions.builder().participantIdentity(null).build().participantIdentity())
                .isEmpty();
        assertThat(RoomOptions.builder().participantIdentity("agent").build().participantIdentity())
                .contains("agent");
        assertThat(options.toBuilder().build().participantIdentity())
                .isEqualTo(options.participantIdentity());
    }

    @Test
    void roomOptionsRejectInvalidGeometryIdentityAndKinds() {
        assertThatThrownBy(() -> RoomOptions.builder().participantIdentity(" ").build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RoomOptions.builder().participantIdentity("\t"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RoomOptions.builder()
                .participantKinds(new ParticipantKind[0])
                .build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RoomOptions.builder().inputSampleRate(0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RoomOptions.builder().inputChannels(0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RoomOptions.builder().inputFrameSizeMs(0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RoomOptions.builder().outputSampleRate(0).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RoomOptions.builder().outputChannels(0).build())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void agentBuilderComposesOptionsHooksAndNodes() {
        AtomicInteger enters = new AtomicInteger();
        ChatContext initial = new ChatContext(List.of(ChatMessage.system("system")));
        TurnDetector detector = stubTurnDetector();
        SttOptions sttOptions = new SttOptions("en", false);
        TtsOptions ttsOptions = new TtsOptions("en", "warm");
        Agent agent = Agent.builder()
                .id("agent-1")
                .instructions("Be concise")
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.EOT)
                        .turnDetector(detector)
                        .build())
                .sttOptions(sttOptions)
                .ttsOptions(ttsOptions)
                .chatContext(initial)
                .onEnter(context -> enters.incrementAndGet())
                .onUserTurnCompleted((context, chat, message) -> { })
                .sttNode((delegate, options, token) -> delegate.openStream(options, token))
                .llmNode((delegate, request, token) -> delegate.chat(request, token))
                .ttsNode((delegate, options, token) -> delegate.openStream(options, token))
                .build();

        assertThat(agent.id()).isEqualTo("agent-1");
        assertThat(agent.instructions()).isEqualTo("Be concise");
        assertThat(agent.turnHandling().orElseThrow().turnDetector()).contains(detector);
        assertThat(agent.sttOptions()).contains(sttOptions);
        assertThat(agent.ttsOptions()).contains(ttsOptions);
        assertThat(agent.chatContext()).isSameAs(initial);
        assertThat(agent.onEnter()).isPresent();
        assertThat(agent.onUserTurnCompleted()).isPresent();
        assertThat(agent.sttNode()).isPresent();
        assertThat(agent.llmNode()).isPresent();
        assertThat(agent.ttsNode()).isPresent();
        agent.onEnter().orElseThrow().accept(null);
        assertThat(enters).hasValue(1);
        Agent copy = agent.toBuilder().build();
        assertThat(copy.turnHandling().orElseThrow().turnDetector()).contains(detector);
        assertThat(copy.sttOptions()).contains(sttOptions);
        assertThat(copy.ttsOptions()).contains(ttsOptions);
        assertThat(agent.toBuilder()
                .turnHandling(null).sttOptions(null).ttsOptions(null)
                .build().turnHandling()).isEmpty();
    }

    @Test
    void agentSessionRejectsRuntimeBeforeStartAndClosesIdempotently() {
        FakeClock clock = new FakeClock();
        AgentSession session = new AgentSession(validOptionsBuilder(clock).build());

        assertThat(session.state()).isEqualTo(AgentState.INITIALIZING);
        assertThat(session.userState()).isEqualTo(UserState.AWAY);
        assertThat(session.chatContext().items()).isEmpty();
        assertThat(session.userdata()).isEmpty();
        assertThat(session.closed().isDone()).isFalse();
        assertThatThrownBy(() -> session.say("hello"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not started");
        assertThatThrownBy(session::generateReply)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not started");
        assertThatThrownBy(() -> session.updateAgent(Agent.builder().build()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not started");
        CancellationToken.Registration registration = session.onEvent(event -> { });
        registration.close();

        session.close();
        session.close();
        assertThat(session.state()).isEqualTo(AgentState.CLOSED);
        assertThat(session.closed().isDone()).isTrue();
        assertThat(session.closed().join()).isNull();
        assertThatThrownBy(() -> session.say("hello"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");
    }

    @Test
    void agentEotOverrideRequiresEffectiveDetector() {
        FakeClock clock = new FakeClock();
        AgentSession session = new AgentSession(validOptionsBuilder(clock).build());
        session.start(Agent.builder().build(), null, null, null).join();

        assertThatThrownBy(() -> TurnHandlingOptions.builder()
                        .turnMode(TurnMode.EOT)
                        .build())
                .isInstanceOf(AgentConfigurationException.class)
                .hasMessageContaining("turnDetector");

        Agent withDetector = Agent.builder()
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.EOT)
                        .turnDetector(stubTurnDetector())
                        .build())
                .build();
        session.updateAgent(withDetector).join();
        session.close();
    }

    @Test
    void effectiveConfigurationAllowsSttWithoutVadAndAgentProviderOverrides() {
        FakeClock clock = new FakeClock();
        SessionOptions sttOptions = SessionOptions.builder()
                .stt(new ScriptedStt(clock))
                .llm(new ScriptedLlm(clock))
                .tts(new ScriptedTts(clock))
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.STT).build())
                .build();
        AgentSession sttSession = new AgentSession(sttOptions);
        sttSession.start(Agent.builder().build(), null, null, null).join();
        sttSession.close();

        SessionOptions emptySttOptions = SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.STT).build())
                .build();
        Agent overrides = Agent.builder()
                .stt(new ScriptedStt(clock))
                .llm(new ScriptedLlm(clock))
                .tts(new ScriptedTts(clock))
                .build();
        AgentSession overrideSession = new AgentSession(emptySttOptions);
        overrideSession.start(overrides, null, null, null).join();
        overrideSession.close();

        AgentSession invalid = new AgentSession(emptySttOptions);
        assertThatThrownBy(() -> invalid.start(Agent.builder().build(), null, null, null))
                .isInstanceOf(AgentConfigurationException.class)
                .hasMessageContaining("stt");
        invalid.close();
    }

    private static TurnDetector stubTurnDetector() {
        return new TurnDetector() {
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
                        return CompletableFuture.completedFuture(new Prediction(
                                request.requestId(),
                                request.turnId(),
                                request.speechRevision(),
                                0.9,
                                OptionalDouble.empty(),
                                0.5,
                                Duration.ofMillis(5),
                                "stub-eot"));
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
    }

    private static SessionOptions.Builder validOptionsBuilder(FakeClock clock) {
        return withClock(SessionOptions.builder()
                .vad(new ScriptedVad(clock))
                .stt(new ScriptedStt(clock))
                .llm(new ScriptedLlm(clock))
                .tts(new ScriptedTts(clock)), clock);
    }
}
