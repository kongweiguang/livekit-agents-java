/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Tts.SynthesizedAudio;
import io.github.kongweiguang.livekit.agents.model.Tts.TimedText;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Timeout guards are failure detectors only; coordination uses fake time and explicit barriers. */
@Timeout(2)
class ScriptedProvidersTest {

    @Test
    void vadAndSttDeliverDelayedEventsAtExactFakeTimes() {
        FakeClock clock = new FakeClock();
        ScriptedVad.ScriptedVadStream vad = new ScriptedVad(clock)
                .openStream(CancellationToken.none());
        VadEvent start = new VadEvent(VadEvent.Type.START_OF_SPEECH);
        VadEvent end = new VadEvent(VadEvent.Type.END_OF_SPEECH);
        vad.scheduleEmit(Duration.ofMillis(5), start);
        vad.scheduleEmit(Duration.ofMillis(10), end);

        ScriptedStt.ScriptedSttStream stt = new ScriptedStt(clock)
                .openStream(SttOptions.defaults(), CancellationToken.none());
        SpeechEvent interim = SpeechEvent.interim("h");
        SpeechEvent finalTranscript = SpeechEvent.finalTranscript("hello");
        stt.scheduleEmit(Duration.ofMillis(2), interim);
        stt.scheduleEmit(Duration.ofMillis(7), finalTranscript);

        clock.advance(Duration.ofMillis(2));
        assertThat(stt.events().next()).contains(interim);
        assertThat(vad.events().poll(Duration.ZERO)).isEmpty();

        clock.advance(Duration.ofMillis(3));
        assertThat(vad.events().next()).contains(start);
        assertThat(stt.events().poll(Duration.ZERO)).isEmpty();

        clock.advance(Duration.ofMillis(5));
        assertThat(stt.events().next()).contains(finalTranscript);
        assertThat(vad.events().next()).contains(end);
        stt.complete();
        vad.complete();
        assertThat(stt.events().isEnded()).isTrue();
        assertThat(vad.events().isEnded()).isTrue();
    }

    @Test
    void ttsRecordsInputAndEmitsTimedTextThenAudio() {
        FakeClock clock = new FakeClock();
        ScriptedTts.ScriptedTtsStream tts = new ScriptedTts(clock)
                .openStream(TtsOptions.defaults(), CancellationToken.none());
        AudioFrame frame = AudioFrame.create(24_000, 1, 240);
        TimedText timedText = new TimedText(
                "Hello", Duration.ZERO, Duration.ofMillis(10), 0);
        SynthesizedAudio audio = new SynthesizedAudio(frame, 0, true);
        tts.pushText("Hello.");
        tts.flush();
        tts.endInput();
        tts.scheduleEmit(Duration.ofMillis(5), timedText);
        tts.scheduleEmit(Duration.ofMillis(5), audio);

        clock.advance(Duration.ofMillis(5));

        assertThat(tts.texts()).containsExactly("Hello.");
        assertThat(tts.flushCount()).isEqualTo(1);
        assertThat(tts.inputEnded()).isTrue();
        assertThat(tts.events().next()).contains(timedText);
        assertThat(tts.events().next()).contains(audio);
        tts.complete();
        assertThat(tts.events().isEnded()).isTrue();
    }

    @Test
    void cancellationDropsLateCallbacksAndRejectsNewInput() {
        FakeClock clock = new FakeClock();
        CancellationToken.Source source = CancellationToken.source();
        ScriptedStt.ScriptedSttStream stt = new ScriptedStt(clock)
                .openStream(SttOptions.defaults(), source.token());
        stt.scheduleEmit(Duration.ofMillis(10), SpeechEvent.finalTranscript("late"));

        source.cancel();
        clock.advance(Duration.ofMillis(10));

        assertThat(stt.isCancelled()).isTrue();
        assertThat(stt.lateCallbackCount()).isEqualTo(1);
        assertThat(stt.events().isEnded()).isTrue();
        assertThat(stt.events().next()).isEmpty();
        assertThatThrownBy(() -> stt.pushFrame(AudioFrame.create(16_000, 1, 160)))
                .isInstanceOf(CancellationException.class);
    }

    @Test
    void cancellationReleasesBlockedLlmProducer() throws InterruptedException {
        FakeClock clock = new FakeClock();
        CancellationToken.Source source = CancellationToken.source();
        ScriptedLlm llm = new ScriptedLlm(clock, 1);
        ScriptedAsyncStream<LlmChunk> stream = llm.chat(
                new LlmRequest(ChatContext.empty()), source.token());
        ScriptedLlm.Call call = llm.latestCall();
        call.emit(LlmChunk.text("first"));
        AtomicReference<Throwable> failure = new AtomicReference<>();

        Thread producer = Thread.ofVirtual().start(() -> {
            try {
                call.emit(LlmChunk.text("blocked"));
            } catch (Throwable throwable) {
                failure.set(throwable);
            }
        });
        call.awaitBlockedProducer();
        source.cancel();
        producer.join(5_000);

        assertThat(producer.isAlive()).isFalse();
        assertThat(failure.get()).isNull();
        assertThat(call.lateCallbackCount()).isEqualTo(1);
        assertThat(call.isCancelled()).isTrue();
        assertThat(stream.isEnded()).isTrue();
    }

    @Test
    void closeReleasesBlockedStreamConsumer() throws InterruptedException {
        ScriptedAsyncStream<String> stream = new ScriptedAsyncStream<>();
        AtomicReference<Optional<String>> result = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread consumer = Thread.ofVirtual().start(() -> {
            try {
                result.set(stream.next());
            } catch (Throwable throwable) {
                failure.set(throwable);
            }
        });

        stream.awaitBlockedConsumer();
        stream.close();
        consumer.join(5_000);

        assertThat(consumer.isAlive()).isFalse();
        assertThat(failure.get()).isNull();
        assertThat(result.get()).isEmpty();
        assertThat(stream.isEnded()).isTrue();
    }

    @Test
    void independentLlmCallsCompleteOutOfOrder() {
        FakeClock clock = new FakeClock();
        ScriptedLlm llm = new ScriptedLlm(clock);
        LlmRequest firstRequest = new LlmRequest(
                ChatContext.empty().withItem(ChatMessage.user("first")));
        ScriptedAsyncStream<LlmChunk> firstStream = llm.chat(
                firstRequest, CancellationToken.none());
        ScriptedLlm.Call first = llm.latestCall();
        clock.advance(Duration.ofSeconds(1));
        ScriptedAsyncStream<LlmChunk> secondStream = llm.chat(
                new LlmRequest(ChatContext.empty().withItem(ChatMessage.user("second"))),
                CancellationToken.none());
        ScriptedLlm.Call second = llm.latestCall();

        second.emit(LlmChunk.text("second"));
        second.complete();
        first.emit(LlmChunk.text("first"));
        first.complete();

        assertThat(secondStream.next()).contains(LlmChunk.text("second"));
        assertThat(secondStream.next()).isEmpty();
        assertThat(secondStream.isEnded()).isTrue();
        assertThat(firstStream.next()).contains(LlmChunk.text("first"));
        assertThat(firstStream.next()).isEmpty();
        assertThat(firstStream.isEnded()).isTrue();
        assertThat(second.createdAt()).isAfter(first.createdAt());
        assertThat(first.request().chatContext().items()).hasSize(1);
    }

    @Test
    void providerFailureDrainsAcceptedEventsBeforeThrowing() {
        ScriptedVad.ScriptedVadStream vad = new ScriptedVad(new FakeClock())
                .openStream(CancellationToken.none());
        VadEvent start = new VadEvent(VadEvent.Type.START_OF_SPEECH);
        IllegalStateException failure = new IllegalStateException("expected");
        vad.emit(start);
        vad.fail(failure);

        assertThat(vad.events().next()).contains(start);
        assertThatThrownBy(() -> vad.events().next())
                .isSameAs(failure);
        assertThat(vad.events().isEnded()).isTrue();
    }

    @Test
    void turnDetectorWaitsForFakeClockRelease() throws InterruptedException {
        FakeClock clock = new FakeClock();
        ScriptedTurnDetector detector = new ScriptedTurnDetector(clock);
        detector.enqueueDelayed(Duration.ofMillis(5), 0.8);
        AtomicReference<Double> result = new AtomicReference<>();
        AtomicReference<Throwable> failure = new AtomicReference<>();

        Thread prediction = Thread.ofVirtual().start(() -> {
            try {
                result.set(detector.predictEndOfTurn(
                        ChatContext.empty(), "en", CancellationToken.none()));
            } catch (Throwable throwable) {
                failure.set(throwable);
            }
        });
        clock.advance(Duration.ofMillis(5));
        prediction.join(5_000);

        assertThat(prediction.isAlive()).isFalse();
        assertThat(failure.get()).isNull();
        assertThat(result.get()).isEqualTo(0.8);
        assertThat(detector.calls()).hasSize(1);
        assertThat(detector.pendingStepCount()).isZero();
    }

    @Test
    void turnDetectorCancellationReleasesBlockedPrediction() throws InterruptedException {
        FakeClock clock = new FakeClock();
        ScriptedTurnDetector detector = new ScriptedTurnDetector(clock);
        detector.enqueueDelayed(Duration.ofHours(1), 0.8);
        CancellationToken.Source source = CancellationToken.source();
        AtomicReference<Throwable> failure = new AtomicReference<>();

        Thread prediction = Thread.ofVirtual().start(() -> {
            try {
                detector.predictEndOfTurn(ChatContext.empty(), "en", source.token());
            } catch (Throwable throwable) {
                failure.set(throwable);
            }
        });
        source.cancel();
        prediction.join(5_000);

        assertThat(prediction.isAlive()).isFalse();
        assertThat(failure.get()).isInstanceOf(CancellationException.class);
        assertThat(detector.cancelledCallCount()).isEqualTo(1);
    }

    @Test
    void turnDetectorPropagatesScriptedFailure() {
        ScriptedTurnDetector detector = new ScriptedTurnDetector(new FakeClock());
        detector.enqueueError(new IllegalArgumentException("expected"));

        assertThatThrownBy(() -> detector.predictEndOfTurn(
                ChatContext.empty(), "en", CancellationToken.none()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("expected");
    }
}
