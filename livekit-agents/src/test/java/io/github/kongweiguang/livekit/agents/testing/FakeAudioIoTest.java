/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Timeout guards are failure detectors only; coordination uses fake time and explicit barriers. */
@Timeout(2)
class FakeAudioIoTest {

    @Test
    void audioInputDeliversScheduledFramesAndEndOfInput() {
        FakeClock clock = new FakeClock();
        FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);
        AudioFrame frame = frame(160);
        input.scheduleEmit(Duration.ofMillis(5), frame);

        clock.advance(Duration.ofMillis(4));
        assertThat(input.frames().poll(Duration.ZERO)).isEmpty();
        clock.advance(Duration.ofMillis(1));

        assertThat(input.frames().next()).contains(frame);
        input.endInput();
        assertThat(input.inputEnded()).isTrue();
        assertThat(input.frames().isEnded()).isTrue();
        assertThat(input.emittedFrames()).containsExactly(frame);
    }

    @Test
    void audioInputCloseReleasesBlockedProducerWithoutRecordingLateFrame()
            throws InterruptedException {
        FakeAudioInput input = new FakeAudioInput(
                new FakeClock(), 16_000, 1, 1, CancellationToken.none());
        AudioFrame first = frame(160);
        input.emit(first);
        AtomicReference<Throwable> failure = new AtomicReference<>();

        Thread producer = Thread.ofVirtual().start(() -> {
            try {
                input.emit(frame(160));
            } catch (Throwable throwable) {
                failure.set(throwable);
            }
        });
        input.awaitBlockedProducer();
        input.close();
        producer.join(5_000);

        assertThat(producer.isAlive()).isFalse();
        assertThat(failure.get()).isNull();
        assertThat(input.lateCallbackCount()).isEqualTo(1);
        assertThat(input.emittedFrames()).containsExactly(first);
        assertThat(input.frames().isEnded()).isTrue();
    }

    @Test
    void audioOutputCompletesCaptureAndPlayoutAtExactFakeTime() {
        FakeClock clock = new FakeClock();
        FakeAudioOutput output = new FakeAudioOutput(
                clock, 16_000, 1, Duration.ofMillis(2));
        AudioFrame frame = frame(160);

        CompletableFuture<Void> capture = output.captureFrame(frame);
        CompletableFuture<PlaybackFinishedEvent> playout = output.waitForPlayout();
        clock.advance(Duration.ofMillis(11));
        assertThat(capture.isDone()).isFalse();
        assertThat(playout.isDone()).isFalse();

        clock.advance(Duration.ofMillis(1));
        PlaybackFinishedEvent event = playout.join();
        assertThat(capture.isDone()).isTrue();
        assertThat(event.playedSamples()).isEqualTo(160);
        assertThat(event.playoutDuration()).isEqualTo(Duration.ofMillis(10));
        assertThat(event.interrupted()).isFalse();
        assertThat(output.playedFrames()).containsExactly(frame);
        assertThat(output.inFlightCount()).isZero();
    }

    @Test
    void clearQueuePreservesPlayedPrefixAndDropsLateOldFrame() {
        FakeAudioOutput output = new FakeAudioOutput(
                new FakeClock(), 16_000, 1, Duration.ZERO, false, CancellationToken.none());
        AudioFrame first = frame(160);
        AudioFrame oldInFlight = frame(160);
        AudioFrame replacement = frame(320);
        output.captureFrame(first);
        output.completeNextCapture();
        output.captureFrame(oldInFlight);
        CompletableFuture<PlaybackFinishedEvent> oldPlayout = output.waitForPlayout();

        output.clearQueue().join();
        output.captureFrame(replacement);
        CompletableFuture<PlaybackFinishedEvent> newPlayout = output.waitForPlayout();
        output.completeAllInFlight();

        PlaybackFinishedEvent oldEvent = oldPlayout.join();
        PlaybackFinishedEvent newEvent = newPlayout.join();
        assertThat(oldEvent.playedSamples()).isEqualTo(160);
        assertThat(oldEvent.interrupted()).isTrue();
        assertThat(newEvent.playedSamples()).isEqualTo(320);
        assertThat(newEvent.playoutDuration()).isEqualTo(Duration.ofMillis(20));
        assertThat(newEvent.interrupted()).isFalse();
        assertThat(output.lateCompletionCount()).isEqualTo(1);
        assertThat(output.clearQueueCount()).isEqualTo(1);
        assertThat(output.capturedFrames()).containsExactly(first, oldInFlight, replacement);
        assertThat(output.playedFrames()).containsExactly(first, replacement);
        assertThat(output.currentPlayedSamples()).isEqualTo(320);
        assertThat(output.inFlightCount()).isZero();
    }

    @Test
    void outputCancellationFailsInFlightCaptureAndPlayoutWaiter() {
        CancellationToken.Source source = CancellationToken.source();
        FakeAudioOutput output = new FakeAudioOutput(
                new FakeClock(), 16_000, 1, Duration.ZERO, false, source.token());
        CompletableFuture<Void> capture = output.captureFrame(frame(160));
        CompletableFuture<PlaybackFinishedEvent> playout = output.waitForPlayout();

        source.cancel();

        assertThat(output.isCancelled()).isTrue();
        assertThat(output.inFlightCount()).isZero();
        assertThatThrownBy(capture::join).isInstanceOf(CancellationException.class);
        assertThatThrownBy(playout::join).isInstanceOf(CancellationException.class);
    }

    @Test
    void textOutputCompletesWritesAndTranscriptionsOnFakeClock() {
        FakeClock clock = new FakeClock();
        FakeTextOutput output = new FakeTextOutput(clock, Duration.ofMillis(5));

        CompletableFuture<Void> text = output.sendText("hello");
        CompletableFuture<Void> interim = output.sendTranscription("hel", false);
        CompletableFuture<Void> finalTranscript = output.sendTranscription("hello", true);
        assertThat(output.inFlightCount()).isEqualTo(3);
        clock.advance(Duration.ofMillis(4));
        assertThat(output.completedTexts()).isEmpty();

        clock.advance(Duration.ofMillis(1));
        assertThat(text.isDone()).isTrue();
        assertThat(interim.isDone()).isTrue();
        assertThat(finalTranscript.isDone()).isTrue();
        assertThat(output.completedTexts()).containsExactly("hello");
        assertThat(output.completedTranscriptions()).containsExactly(
                new FakeTextOutput.Transcription("hel", false),
                new FakeTextOutput.Transcription("hello", true));
        assertThat(output.inFlightCount()).isZero();
    }

    @Test
    void textOutputInjectsFailureAndCancelsPendingSend() {
        FakeClock clock = new FakeClock();
        FakeTextOutput output = new FakeTextOutput(clock, Duration.ZERO);
        output.failNext(new IllegalStateException("expected"));

        CompletableFuture<Void> failed = output.sendText("x");
        assertThatThrownBy(failed::join)
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(IllegalStateException.class);

        CancellationToken.Source source = CancellationToken.source();
        FakeTextOutput cancellable = new FakeTextOutput(
                clock, Duration.ofHours(1), source.token());
        CompletableFuture<Void> pending = cancellable.sendText("wait");
        source.cancel();

        assertThat(cancellable.isCancelled()).isTrue();
        assertThat(cancellable.inFlightCount()).isZero();
        assertThatThrownBy(pending::join).isInstanceOf(CancellationException.class);
        cancellable.close();
    }

    private static AudioFrame frame(int samplesPerChannel) {
        return AudioFrame.create(16_000, 1, samplesPerChannel);
    }
}
