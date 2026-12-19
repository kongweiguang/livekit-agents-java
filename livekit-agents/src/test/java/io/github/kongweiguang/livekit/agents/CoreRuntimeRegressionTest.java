/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedLlm;
import io.github.kongweiguang.livekit.agents.testing.ScriptedStt;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(15)
class CoreRuntimeRegressionTest {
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
    void llmFactoriesBridgeContextTokenAndSingleStringResponders() {
        CancellationToken.Source source = CancellationToken.source();
        ChatContext context = ChatContext.of(List.of(ChatMessage.user("question")));
        AtomicReference<ChatContext> seenContext = new AtomicReference<>();
        AtomicReference<CancellationToken> seenToken = new AtomicReference<>();

        Llm tokenBridge = Llm.of((chatContext, cancellationToken) -> {
            seenContext.set(chatContext);
            seenToken.set(cancellationToken);
            return AsyncStream.of(List.of("Hello ", "world"));
        });
        AsyncStream<LlmChunk> chunks = tokenBridge.chat(
                new LlmRequest(context, source.token()), source.token());

        assertThat(chunks.next()).contains(LlmChunk.text("Hello "));
        assertThat(chunks.next()).contains(LlmChunk.text("world"));
        assertThat(chunks.next()).isEmpty();
        assertThat(seenContext.get()).isSameAs(context);
        assertThat(seenToken.get()).isSameAs(source.token());

        Llm contextBridge = Llm.of((ChatContext ignored) ->
                AsyncStream.of(List.of("context-only")));
        assertThat(contextBridge.chat(new LlmRequest(context, CancellationToken.none()))
                .next()).contains(LlmChunk.text("context-only"));

        Llm textBridge = Llm.fromText(ignored -> "single reply");
        LlmChunk reply = textBridge.chat(
                new LlmRequest(ChatContext.empty(), CancellationToken.none())).next().orElseThrow();
        assertThat(reply.text()).isEqualTo("single reply");
    }

    @Test
    void externalTextStreamFlowsThroughSayToTtsTranscriptAndHistory() throws Exception {
        PipelineEngineTestSupport.ImmediateTextOutput text = new PipelineEngineTestSupport.ImmediateTextOutput();
        PipelineEngineTestSupport.ImmediateAudioOutput audio = new PipelineEngineTestSupport.ImmediateAudioOutput();
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .tts(immediateTts())
                .clock(clock)
                .build());
        session.start(Agent.builder().build(), null, audio, text).join();

        AsyncStream.Channel<String> stream = AsyncStream.channel(2);
        SpeechHandle handle = session.say(stream);
        stream.send("Hello ", CancellationToken.none());
        stream.send("world", CancellationToken.none());
        stream.complete();
        handle.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(handle.isInterrupted()).isFalse();
        assertThat(text.transcriptions).contains(
                new PipelineEngineTestSupport.Transcription("Hello ", false),
                new PipelineEngineTestSupport.Transcription("world", false),
                new PipelineEngineTestSupport.Transcription("", true));
        assertThat(audio.frames).isNotEmpty();
        assertThat(messages(session)).containsExactly(ChatMessage.assistant("Hello world"));
    }

    @Test
    void llmNodeGeneratesReplyWithoutDummyLlmProvider() throws Exception {
        AtomicReference<Llm> delegateSeen = new AtomicReference<>();
        AtomicReference<LlmRequest> requestSeen = new AtomicReference<>();
        PipelineEngineTestSupport.ImmediateTextOutput text = new PipelineEngineTestSupport.ImmediateTextOutput();
        PipelineEngineTestSupport.ImmediateAudioOutput audio = new PipelineEngineTestSupport.ImmediateAudioOutput();
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.STT).build())
                .stt(new ScriptedStt(clock))
                .tts(immediateTts())
                .clock(clock)
                .build());
        Agent agent = Agent.builder()
                .instructions("node instructions")
                .llmNode((delegate, request, token) -> {
                    delegateSeen.set(delegate);
                    requestSeen.set(request);
                    return AsyncStream.of(List.of(LlmChunk.text("node reply")));
                })
                .build();
        session.start(agent, null, audio, text).join();

        SpeechHandle handle = session.generateReply("question");
        handle.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(delegateSeen.get()).isNull();
        assertThat(requestSeen.get().chatContext().items())
                .contains(ChatMessage.system("node instructions"), ChatMessage.user("question"));
        assertThat(handle.isInterrupted()).isFalse();
        assertThat(messages(session)).containsExactly(
                ChatMessage.user("question"), ChatMessage.assistant("node reply"));
        assertThat(audio.frames).isNotEmpty();
    }

    @Test
    void onUserTurnCompletedHookStartsWithoutLlmProvider() {
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.STT).build())
                .stt(new ScriptedStt(clock))
                .tts(immediateTts())
                .clock(clock)
                .build());
        Agent agent = Agent.builder()
                .onUserTurnCompleted((context, chat, message) -> { })
                .build();

        session.start(agent, null, null, new PipelineEngineTestSupport.ImmediateTextOutput()).join();

        assertThat(session.state()).isEqualTo(AgentState.LISTENING);
    }

    @Test
    void generateReplyGreetingWorksWithoutPriorUserText() throws Exception {
        ScriptedLlm unused = new ScriptedLlm(clock);
        PipelineEngineTestSupport.ImmediateTextOutput text = new PipelineEngineTestSupport.ImmediateTextOutput();
        PipelineEngineTestSupport.ImmediateAudioOutput audio = new PipelineEngineTestSupport.ImmediateAudioOutput();
        Llm llm = Llm.of((context, token) -> {
            assertThat(unused.calls()).isEmpty();
            return AsyncStream.of(List.of("Welcome back"));
        });
        AgentSession session = session(SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .llm(llm)
                .tts(immediateTts())
                .clock(clock)
                .build());
        session.start(Agent.builder().instructions("greet the caller").build(),
                null, audio, text).join();

        SpeechHandle handle = session.generateReply();
        handle.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(handle.isInterrupted()).isFalse();
        assertThat(messages(session)).containsExactly(ChatMessage.assistant("Welcome back"));
        assertThat(audio.frames).isNotEmpty();
    }

    @Test
    void effectiveOptionsPreferAgentOverridesForSttAndTts() {
        Stt.SttOptions sessionStt = new Stt.SttOptions("auto", true);
        Stt.SttOptions agentStt = new Stt.SttOptions("zh", false);
        TtsOptions sessionTts = new TtsOptions("auto", "default");
        TtsOptions agentTts = new TtsOptions("zh", "voice-z");
        SessionOptions options = SessionOptions.builder()
                .sttOptions(sessionStt)
                .ttsOptions(sessionTts)
                .build();
        Agent agent = Agent.builder()
                .sttOptions(agentStt)
                .ttsOptions(agentTts)
                .build();

        io.github.kongweiguang.livekit.agents.internal.turn.ProviderSet providers =
                io.github.kongweiguang.livekit.agents.internal.turn.ProviderSet.from(agent, options);

        assertThat(providers.sttOptions()).isEqualTo(agentStt);
        assertThat(providers.ttsOptions()).isEqualTo(agentTts);
        Agent plain = Agent.builder().build();
        io.github.kongweiguang.livekit.agents.internal.turn.ProviderSet fallback =
                io.github.kongweiguang.livekit.agents.internal.turn.ProviderSet.from(plain, options);
        assertThat(fallback.sttOptions()).isEqualTo(sessionStt);
        assertThat(fallback.ttsOptions()).isEqualTo(sessionTts);
    }

    private AgentSession session(SessionOptions options) {
        return PipelineEngineTestSupport.session(options, clock, sessions);
    }

    private static Tts immediateTts() {
        return Tts.adaptWithTokenizer((text, options, token) ->
                CompletableFuture.completedFuture(PipelineEngineTestSupport.audioFrame()));
    }

    private static List<ChatMessage> messages(AgentSession session) {
        return PipelineEngineTestSupport.messages(session);
    }
}
