/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.Llm.Usage;
import io.github.kongweiguang.livekit.agents.model.SentenceTokenizer;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechData;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.SynthesizedAudio;
import io.github.kongweiguang.livekit.agents.model.Tts.TimedText;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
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
    void channelFactoryValidatesCapacityAndSupportsPushBasedEndOfStream() {
        assertThatThrownBy(() -> AsyncStream.channel(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> AsyncStream.channel(-1))
                .isInstanceOf(IllegalArgumentException.class);

        AsyncStream.Channel<String> channel = AsyncStream.channel(2);
        assertThat(channel.trySend("a")).isTrue();
        assertThat(channel.trySend("b")).isTrue();
        assertThat(channel.trySend("c")).isFalse();
        channel.complete();
        assertThat(channel.next()).contains("a");
        assertThat(channel.next()).contains("b");
        assertThat(channel.next()).isEmpty();
        assertThat(channel.isEnded()).isTrue();
        assertThatThrownBy(() -> channel.send("late", CancellationToken.none()))
                .isInstanceOf(IllegalStateException.class);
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
        assertThat(finalEvent.data().language()).isNull();
        assertThat(new SpeechData("hello", 0.8, "zh").language()).isEqualTo("zh");
        assertThat(new SpeechData("hello", 0.8, "  ").language()).isNull();
        assertThat(Stt.SttOptions.defaults().language()).isEqualTo("auto");
        assertThat(Stt.SttOptions.defaults().interimResults()).isTrue();
        assertThatThrownBy(() -> new SpeechData("bad", Double.NaN))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void llmChunksAndRequestsCarryCleanTextAndCancellation() {
        CancellationToken.Source source = CancellationToken.source();
        ChatContext context = ChatContext.empty().withItem(ChatMessage.user("hi"));
        LlmRequest request = new LlmRequest(context, source.token());

        assertThat(request.chatContext()).isSameAs(context);
        assertThat(request.cancellationToken()).isSameAs(source.token());
        assertThat(LlmRequest.of(ChatContext.empty(), CancellationToken.none())
                .cancellationToken().isCancelled()).isFalse();
        assertThatThrownBy(() -> new LlmRequest(null, CancellationToken.none()))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new LlmRequest(context, null))
                .isInstanceOf(NullPointerException.class);

        LlmChunk chunk = LlmChunk.text("hello");
        assertThat(chunk).isEqualTo(new io.github.kongweiguang.livekit.agents.model.Llm.TextDelta("hello"));
        assertThat(chunk.text()).isEqualTo("hello");
        assertThat(chunk.deltaText()).isEqualTo("hello");
        assertThat(chunk.usage()).isEmpty();
        assertThatThrownBy(() -> LlmChunk.text(null)).isInstanceOf(NullPointerException.class);
        assertThat(Usage.EMPTY.totalTokens()).isZero();
        assertThat(new Usage(3, 5, 8).totalTokens()).isEqualTo(8);
        assertThatThrownBy(() -> new Usage(-1, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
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
    void batchAdaptersExposeWorkingContracts() {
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
        SessionEvent event = new SessionEvent.AgentStateChanged(AgentState.IDLE);
        String description = switch (event) {
            case SessionEvent.AgentStateChanged changed -> changed.state().name();
            case SessionEvent.UserStateChanged changed -> changed.state().name();
            case SessionEvent.UserInputTranscribed transcribed -> transcribed.text();
            case SessionEvent.ConversationItemAdded added -> "item";
            case SessionEvent.SpeechCreated created -> "speech";
            case SessionEvent.EotPredicted predicted -> "eot:" + predicted.model();
            case SessionEvent.EotPredictionSkipped skipped -> "eot-skipped:" + skipped.reason();
            case SessionEvent.FalseInterruptionDetected detected ->
                    "false-int:" + detected.speechGeneration();
            case SessionEvent.FalseInterruptionResumed resumed ->
                    "false-resume:" + resumed.speechGeneration();
            case SessionEvent.BackchannelDetected backchannel ->
                    "backchannel:" + backchannel.text();
            case SessionEvent.ErrorOccurred error -> "error";
            case SessionEvent.SessionClosed closed -> "closed";
        };
        assertThat(description).isEqualTo("IDLE");
        assertThat(new StopResponseException()).isInstanceOf(RuntimeException.class);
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
