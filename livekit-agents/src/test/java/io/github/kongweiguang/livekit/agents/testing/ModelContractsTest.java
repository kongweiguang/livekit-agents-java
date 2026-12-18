/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentException;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.Llm.ToolCallDelta;
import io.github.kongweiguang.livekit.agents.model.Llm.ToolChoice;
import io.github.kongweiguang.livekit.agents.model.Llm.Usage;
import io.github.kongweiguang.livekit.agents.model.SentenceTokenizer;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechData;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.SynthesizedAudio;
import io.github.kongweiguang.livekit.agents.model.Tts.TimedText;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.tools.Tool;
import io.github.kongweiguang.livekit.agents.tools.ToolArguments;
import io.github.kongweiguang.livekit.agents.tools.ToolContext;
import io.github.kongweiguang.livekit.agents.tools.ToolError;
import io.github.kongweiguang.livekit.agents.tools.ToolResult;
import io.github.kongweiguang.livekit.agents.tools.ToolSchema;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class ModelContractsTest {

    @Test
    void asyncStreamCopiesInputDrainsAndIterates() {
        List<String> source = new ArrayList<>(List.of("a", "b"));
        AsyncStream<String> stream = AsyncStream.of(source);
        source.add("c");

        assertThat(stream.next()).contains("a");
        assertThat(stream.poll(Duration.ZERO)).contains("b");
        assertThat(stream.next()).isEmpty();
        assertThat(stream.isEnded()).isTrue();

        AsyncStream<String> iterable = AsyncStream.of(List.of("a", "b"));
        assertThat(iterable).containsExactly("a", "b");
        assertThat(iterable.isEnded()).isTrue();
        assertThat(AsyncStream.empty().isEnded()).isTrue();
    }

    @Test
    void asyncStreamCloseAndInvalidInputsHaveExplicitBehavior() {
        AsyncStream<String> stream = AsyncStream.of(List.of("a", "b"));
        assertThat(stream.next()).contains("a");
        stream.close();

        assertThat(stream.next()).isEmpty();
        assertThat(stream.isEnded()).isTrue();
        assertThatThrownBy(() -> AsyncStream.of(Arrays.asList("a", null)))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> AsyncStream.empty().poll(Duration.ofNanos(-1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AsyncStream.<String>empty().iterator().next())
                .isInstanceOf(NoSuchElementException.class);
    }

    @Test
    void vadAndSttEventsCarryValidatedData() {
        VadEvent vadEvent = new VadEvent(
                VadEvent.Type.INFERENCE_DONE, Duration.ofMillis(5), 0.75);
        assertThat(vadEvent.probability()).isEqualTo(0.75);
        assertThat(new VadEvent(VadEvent.Type.START_OF_SPEECH).timestamp())
                .isEqualTo(Duration.ZERO);
        assertThatThrownBy(() -> new VadEvent(
                VadEvent.Type.END_OF_SPEECH, Duration.ZERO, 1.1))
                .isInstanceOf(IllegalArgumentException.class);

        SpeechEvent finalEvent = SpeechEvent.finalTranscript("hello");
        assertThat(finalEvent.type()).isEqualTo(SpeechEvent.Type.FINAL_TRANSCRIPT);
        assertThat(finalEvent.data()).isEqualTo(new SpeechData("hello", 1.0));
        assertThat(Stt.SttOptions.defaults().language()).isEqualTo("auto");
        assertThat(Stt.SttOptions.defaults().interimResults()).isTrue();
        assertThatThrownBy(() -> new SpeechData("bad", Double.NaN))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void llmChunksAndRequestsDefensivelyCopyToolData() {
        ToolCallDelta delta = new ToolCallDelta(0, "call-1", "lookup", "{");
        List<ToolCallDelta> deltas = new ArrayList<>();
        deltas.add(delta);
        Usage usage = new Usage(3, 5, 8);
        LlmChunk chunk = new LlmChunk("", deltas, usage);
        deltas.add(new ToolCallDelta(1, "{}"));

        assertThat(chunk.toolCallDeltas()).containsExactly(delta);
        assertThat(chunk.usage()).contains(usage);
        assertThatThrownBy(() -> chunk.toolCallDeltas().add(delta))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(new LlmChunk("text").usage()).isEmpty();
        assertThat(new ToolCallDelta(0, "{}").callId()).isEmpty();
        assertThatThrownBy(() -> new ToolChoice.Named(" "))
                .isInstanceOf(IllegalArgumentException.class);

        Tool tool = Tool.of("lookup", "Lookup", (args, context) -> ToolResult.silent());
        List<Tool> tools = new ArrayList<>();
        tools.add(tool);
        LlmRequest request = new LlmRequest(
                ChatContext.empty(), tools, new ToolChoice.Required());
        tools.clear();
        assertThat(request.tools()).containsExactly(tool);
        assertThat(request.toolChoice()).isEqualTo(new ToolChoice.Required());
    }

    @Test
    void ttsEventsExposeAudioAndTimedText() {
        AudioFrame frame = AudioFrame.create(24_000, 1, 240);
        SynthesizedAudio audio = new SynthesizedAudio(frame, 2, true);
        TimedText timedText = new TimedText(
                "hello", Duration.ZERO, Duration.ofMillis(10), 2);

        assertThat(audio.frame()).isSameAs(frame);
        assertThat(audio.segmentIndex()).isEqualTo(2);
        assertThat(audio.lastFrame()).isTrue();
        assertThat(timedText.endTime()).isEqualTo(Duration.ofMillis(10));
        assertThat(Tts.TtsOptions.defaults().voice()).isEqualTo("default");
        assertThatThrownBy(() -> new TimedText(
                "bad", Duration.ofSeconds(1), Duration.ZERO, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void phaseThreeAdaptersExposeWorkingContracts() {
        FakeClock clock = new FakeClock();
        Stt.BatchStt batchStt = (audio, options, token) ->
                CompletableFuture.completedFuture(new SpeechData("ok"));
        Tts.BatchTts batchTts = (text, options, token) ->
                CompletableFuture.completedFuture(AudioFrame.create(24_000, 1, 240));
        ScriptedVad vad = new ScriptedVad(clock);

        Stt stt = Stt.adaptWithVad(batchStt, vad);
        Tts tts = Tts.adaptWithTokenizer(batchTts);
        assertThat(stt.capabilities()).isEqualTo(new Stt.Capabilities(true, false, true));
        assertThat(tts.capabilities()).isEqualTo(new Tts.Capabilities(true, true));
        assertThat(tts.sampleRate()).isEqualTo(24_000);
        assertThat(tts.numChannels()).isEqualTo(1);
        assertThat(SentenceTokenizer.defaultTokenizer(1)).isNotNull();

        try (Stt.SttStream stream = stt.openStream(
                Stt.SttOptions.defaults(), CancellationToken.none())) {
            assertThat(stream.events()).isNotNull();
        }
        try (Tts.TtsStream stream = tts.openStream(
                Tts.TtsOptions.defaults(), CancellationToken.none())) {
            assertThat(stream.events()).isNotNull();
        }
        try (SentenceTokenizer.Stream stream =
                SentenceTokenizer.defaultTokenizer().openStream()) {
            stream.endInput();
            assertThat(stream.sentences().next()).isEmpty();
        }
    }

    @Test
    void sessionEventsAreImmutableAndSealedSwitchIsExhaustive() {
        List<SessionEvent.FunctionToolExecution> executions = new ArrayList<>();
        executions.add(new SessionEvent.FunctionToolExecution(
                "call-1", "lookup", ToolResult.text("ok")));
        SessionEvent.FunctionToolsExecuted toolsEvent =
                new SessionEvent.FunctionToolsExecuted(executions);
        executions.clear();

        assertThat(toolsEvent.executions()).hasSize(1);
        assertThatThrownBy(() -> toolsEvent.executions().add(
                new SessionEvent.FunctionToolExecution("call-2", "lookup", ToolResult.silent())))
                .isInstanceOf(UnsupportedOperationException.class);

        SessionEvent event = new SessionEvent.AgentStateChanged(AgentState.IDLE);
        String description = switch (event) {
            case SessionEvent.AgentStateChanged changed -> changed.state().name();
            case SessionEvent.UserStateChanged changed -> changed.state().name();
            case SessionEvent.UserInputTranscribed transcribed -> transcribed.text();
            case SessionEvent.ConversationItemAdded added -> "item";
            case SessionEvent.SpeechCreated created -> "speech";
            case SessionEvent.FunctionToolsExecuted executed -> "tools";
            case SessionEvent.ErrorOccurred error -> "error";
            case SessionEvent.SessionClosed closed -> "closed";
        };
        assertThat(description).isEqualTo("IDLE");
    }

    @Test
    void toolFactoryExecutionResultsAndErrorsStayProviderNeutral() {
        ToolContext context = new ToolContext() {
            @Override
            public String callId() {
                return "call-1";
            }

            @Override
            public String toolName() {
                return "double";
            }

            @Override
            public AgentSession session() {
                return null;
            }

            @Override
            public CancellationToken cancellationToken() {
                return CancellationToken.none();
            }

            @Override
            public Map<String, Object> userdata() {
                return Map.of();
            }
        };
        Tool tool = Tool.of(
                "double",
                "Double an integer",
                ToolSchema.builder().integerProperty("value", true).build(),
                (args, ctx) -> ToolResult.text(Integer.toString(args.getInt("value") * 2)));

        ToolResult result = tool.execute(new ToolArguments("{\"value\":2}"), context);

        assertThat(result).isEqualTo(ToolResult.text("4"));
        assertThat(ToolResult.silent().replyRequired()).isFalse();
        assertThat(ToolResult.silent("done").content()).isEqualTo("done");
        assertThat(ToolResult.error("bad", true).retryable()).isTrue();
        Agent next = Agent.builder().id("next").build();
        assertThat(ToolResult.handoff(next, "switch").nextAgent()).isSameAs(next);
        ToolError error = new ToolError("bad", true);
        assertThat(error.toResult()).isEqualTo(ToolResult.error("bad", true));
        assertThat(error).isInstanceOf(AgentException.class);
        assertThat(new StopResponseException()).isInstanceOf(AgentException.class);
    }

    @Test
    void playbackFinishedEventValidatesCursor() {
        PlaybackFinishedEvent event = new PlaybackFinishedEvent(
                160, Duration.ofMillis(10), false);
        assertThat(event.playedSamples()).isEqualTo(160);

        assertThatThrownBy(() -> new PlaybackFinishedEvent(-1, Duration.ZERO, false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PlaybackFinishedEvent(
                0, Duration.ofNanos(-1), false))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
