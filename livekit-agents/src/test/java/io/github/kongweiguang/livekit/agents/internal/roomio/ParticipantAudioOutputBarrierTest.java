/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.AudioSourcePort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.PublicationPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.RoomTransport;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Native-owner tests for the strong clear barrier and its bounded reconciliation path. */
@Timeout(5)
class ParticipantAudioOutputBarrierTest {
    @Test
    void strongClearWaitsForOldCaptureAndSecondaryClearBeforeReplacement() throws Exception {
        FakeTransport transport = new FakeTransport();
        CompletableFuture<Void> oldNative = new CompletableFuture<>();
        transport.source.captureResults.add(oldNative);
        transport.source.captureResults.add(CompletableFuture.completedFuture(null));
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);
        transport.source.queuedDuration = 0.020;
        output.captureFrame(frame(960));
        assertThat(transport.source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<PlaybackFinishedEvent> barrier = output.clearBufferAndWait();
        CompletableFuture<Void> replacement = output.captureFrame(frame(960));
        assertThat(barrier).isNotDone();
        assertThat(replacement).isNotDone();
        assertThat(transport.source.frames).hasSize(1);

        oldNative.complete(null);
        PlaybackFinishedEvent event = barrier.get(1, TimeUnit.SECONDS);
        replacement.get(1, TimeUnit.SECONDS);

        assertThat(event.interrupted()).isTrue();
        assertThat(event.playedSamples()).isZero();
        assertThat(event.playedDuration()).isZero();
        assertThat(transport.source.clearCount.get()).isGreaterThanOrEqualTo(2);
        assertThat(transport.source.frames).hasSize(2);
        output.close();
    }

    @Test
    void reconciliationTimeoutFailsBarrierAndKeepsReplacementFenced() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.source.captureResults.add(new CompletableFuture<>());
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);
        output.captureFrame(frame(960));
        assertThat(transport.source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<PlaybackFinishedEvent> barrier = output.clearBufferAndWait();
        CompletableFuture<Void> replacement = output.captureFrame(frame(960));

        assertThatThrownBy(() -> barrier.get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThat(replacement).isCompletedExceptionally();
        assertThatThrownBy(replacement::join)
                .hasRootCauseInstanceOf(TimeoutException.class);
        assertThat(transport.source.frames).hasSize(1);
        assertThat(transport.source.playoutWaitCalls).hasValue(0);
        output.close();
        assertThat(replacement).isCompletedExceptionally();
        assertThat(transport.source.frames).hasSize(1);
    }

    /**
     * Regression for the old two-command composition: a synchronously completed
     * {@code source.waitForPlayout()} must never resolve the strong barrier before the in-flight
     * native capture settles and the secondary clear runs.
     */
    @Test
    void strongClearNeverCompletesEarlyOnImmediateNativePlayoutWhileCaptureInFlight()
            throws Exception {
        for (int iteration = 0; iteration < 20; iteration++) {
            FakeTransport transport = new FakeTransport();
            CompletableFuture<Void> oldNative = new CompletableFuture<>();
            transport.source.captureResults.add(oldNative);
            transport.source.captureResults.add(CompletableFuture.completedFuture(null));
            CountDownLatch clearGate = new CountDownLatch(1);
            transport.source.clearGate = clearGate;
            ParticipantAudioOutput output = new ParticipantAudioOutput(
                    transport, RoomOptions.defaults());
            try {
                output.start().get(1, TimeUnit.SECONDS);
                transport.source.queuedDuration = 0.020;
                output.captureFrame(frame(960));
                assertThat(transport.source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();

                CompletableFuture<PlaybackFinishedEvent> barrier = output.clearBufferAndWait();
                CompletableFuture<Void> replacement = output.captureFrame(frame(960));
                assertThat(transport.source.firstClearEntered.await(1, TimeUnit.SECONDS))
                        .isTrue();

                /* Queue a fence behind the owner's clear command before releasing its gate. */
                CountDownLatch ownerFence = new CountDownLatch(1);
                AutoCloseable registration = output.onPlayhead(
                        duration -> ownerFence.countDown());
                clearGate.countDown();
                assertThat(ownerFence.await(1, TimeUnit.SECONDS)).isTrue();
                registration.close();

                assertThat(barrier).isNotDone();
                assertThat(replacement).isNotDone();
                assertThat(transport.source.frames).hasSize(1);
                assertThat(transport.source.playoutWaitCalls).hasValue(0);
                assertThat(transport.source.clearCount.get()).isEqualTo(1);

                oldNative.complete(null);
                PlaybackFinishedEvent event = barrier.get(1, TimeUnit.SECONDS);
                replacement.get(1, TimeUnit.SECONDS);
                assertThat(event.interrupted()).isTrue();
                assertThat(event.playedSamples()).isZero();
                assertThat(event.playedDuration()).isZero();
                assertThat(transport.source.clearCount.get()).isGreaterThanOrEqualTo(2);
                assertThat(transport.source.frames).hasSize(2);
                assertThat(transport.source.playoutWaitCalls).hasValue(0);
            } finally {
                clearGate.countDown();
                output.close();
            }
        }
    }

    private static AudioFrame frame(int samples) {
        return AudioFrame.fromPcm16(new short[samples], 48_000, 1);
    }

    private static final class FakeTransport implements RoomTransport {
        private final FakeSource source = new FakeSource();

        @Override
        public AudioSourcePort createAudioSource(int sampleRate, int numChannels, int queueSizeMs) {
            return source;
        }

        @Override
        public CompletableFuture<PublicationPort> publishAudioTrack(
                AudioSourcePort source, String trackName) {
            return CompletableFuture.completedFuture(new FakePublication());
        }
    }

    private static final class FakePublication implements PublicationPort {
        @Override
        public String trackId() {
            return "track";
        }

        @Override
        public CompletableFuture<Void> waitForSubscription() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> unpublish() {
            return CompletableFuture.completedFuture(null);
        }
    }

    private static final class FakeSource implements AudioSourcePort {
        private final List<AudioFrame> frames = new CopyOnWriteArrayList<>();
        private final Queue<CompletableFuture<Void>> captureResults =
                new ConcurrentLinkedQueue<>();
        private final AtomicInteger clearCount = new AtomicInteger();
        private final AtomicInteger playoutWaitCalls = new AtomicInteger();
        private final CountDownLatch firstCapture = new CountDownLatch(1);
        private final CountDownLatch firstClearEntered = new CountDownLatch(1);
        private volatile CountDownLatch clearGate;
        private volatile double queuedDuration;

        @Override
        public CompletableFuture<Void> captureFrame(AudioFrame frame) {
            frames.add(frame);
            firstCapture.countDown();
            CompletableFuture<Void> result = captureResults.poll();
            return result == null ? CompletableFuture.completedFuture(null) : result;
        }

        @Override
        public void clearQueue() {
            int count = clearCount.incrementAndGet();
            if (count == 1) {
                firstClearEntered.countDown();
                CountDownLatch gate = clearGate;
                if (gate != null) {
                    try {
                        gate.await(1, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
            queuedDuration = 0.0;
        }

        @Override
        public double queuedDurationSeconds() {
            return queuedDuration;
        }

        @Override
        public CompletableFuture<Void> waitForPlayout() {
            playoutWaitCalls.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {
        }
    }
}
