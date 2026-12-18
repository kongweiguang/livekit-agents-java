/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioSourcePort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.PublicationPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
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
    void reconciliationTimeoutFencesReplacementUntilLateCaptureCompletesThenRecovers()
            throws Exception {
        FakeTransport transport = new FakeTransport();
        CompletableFuture<Void> oldNative = new CompletableFuture<>();
        transport.source.captureResults.add(oldNative);
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);
        output.captureFrame(frame(960));
        assertThat(transport.source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<PlaybackFinishedEvent> barrier = output.clearBufferAndWait();
        CompletableFuture<Void> replacement = output.captureFrame(frame(960));

        assertThatThrownBy(() -> barrier.get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThat(replacement).isNotDone();
        assertThat(transport.source.frames).hasSize(1);
        assertThat(transport.source.playoutWaitCalls).hasValue(0);

        oldNative.complete(null);
        replacement.get(1, TimeUnit.SECONDS);
        assertThat(transport.source.frames).hasSize(2);
        assertThat(transport.source.clearCount.get()).isGreaterThanOrEqualTo(2);

        output.captureFrame(frame(960)).get(1, TimeUnit.SECONDS);
        PlaybackFinishedEvent recovered = output.clearBufferAndWait().get(1, TimeUnit.SECONDS);
        assertThat(recovered.interrupted()).isTrue();
        output.close();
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

    @Test
    void concurrentStrongClearAndCloseFailsAllWaitersWithoutHanging() throws Exception {
        FakeTransport transport = new FakeTransport();
        CompletableFuture<Void> oldNative = new CompletableFuture<>();
        transport.source.captureResults.add(oldNative);
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);
        output.captureFrame(frame(960));
        assertThat(transport.source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<PlaybackFinishedEvent> barrier = output.clearBufferAndWait();
        CompletableFuture<Void> replacement = output.captureFrame(frame(960));
        assertTimeoutPreemptively(Duration.ofSeconds(1), output::close);

        assertThat(barrier).isCompletedExceptionally();
        assertThat(replacement).isCompletedExceptionally();
        assertThat(transport.source.closed).isTrue();
        assertThat(transport.publications).hasSize(1);
        assertThat(transport.publications.get(0).unpublished).isTrue();
    }

    @Test
    void queuedOperationsKeepStrictFifoOrderBeforeSubscription() throws Exception {
        FakeTransport transport = new FakeTransport();
        CompletableFuture<Void> subscription = new CompletableFuture<>();
        transport.subscription = subscription;
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start();

        CompletableFuture<Void> first = output.captureFrame(frame(480));
        CompletableFuture<Void> firstFlush = output.flush();
        CompletableFuture<Void> clear = output.clearBuffer();
        CompletableFuture<Void> second = output.captureFrame(frame(480));
        CompletableFuture<Void> secondFlush = output.flush();
        CompletableFuture<PlaybackFinishedEvent> playout = output.waitForPlayout();
        assertThat(transport.source.events).isEmpty();

        subscription.complete(null);
        first.get(1, TimeUnit.SECONDS);
        firstFlush.get(1, TimeUnit.SECONDS);
        clear.get(1, TimeUnit.SECONDS);
        second.get(1, TimeUnit.SECONDS);
        secondFlush.get(1, TimeUnit.SECONDS);
        PlaybackFinishedEvent event = playout.get(1, TimeUnit.SECONDS);

        assertThat(transport.source.events)
                .containsExactly("capture:480", "clear", "capture:480", "wait");
        assertThat(event.playedSamples()).isEqualTo(480);
        assertThat(event.interrupted()).isFalse();
        output.close();
    }

    @Test
    void queuedOperationsKeepStrictFifoOrderDuringClearReconciliation() throws Exception {
        FakeTransport transport = new FakeTransport();
        CompletableFuture<Void> oldNative = new CompletableFuture<>();
        transport.source.captureResults.add(oldNative);
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);
        output.captureFrame(frame(960));
        assertThat(transport.source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<PlaybackFinishedEvent> barrier = output.clearBufferAndWait();
        CompletableFuture<Void> first = output.captureFrame(frame(480));
        CompletableFuture<Void> firstFlush = output.flush();
        CompletableFuture<Void> clear = output.clearBuffer();
        CompletableFuture<Void> second = output.captureFrame(frame(480));
        CompletableFuture<Void> secondFlush = output.flush();
        CompletableFuture<PlaybackFinishedEvent> playout = output.waitForPlayout();
        assertThat(transport.source.firstClearEntered.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(first).isNotDone();
        assertThat(playout).isNotDone();

        oldNative.complete(null);
        barrier.get(1, TimeUnit.SECONDS);
        first.get(1, TimeUnit.SECONDS);
        firstFlush.get(1, TimeUnit.SECONDS);
        clear.get(1, TimeUnit.SECONDS);
        second.get(1, TimeUnit.SECONDS);
        secondFlush.get(1, TimeUnit.SECONDS);
        PlaybackFinishedEvent event = playout.get(1, TimeUnit.SECONDS);

        assertThat(transport.source.events).containsExactly(
                "capture:960", "clear", "clear", "capture:480", "clear",
                "capture:480", "wait");
        assertThat(event.playedSamples()).isEqualTo(480);
        output.close();
    }

    @Test
    void failedNativeCaptureNeverAdvancesMonotonicPlayhead() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.source.captureResults.add(
                CompletableFuture.failedFuture(new IllegalStateException("native failed")));
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);

        CompletableFuture<Void> failed = output.captureFrame(frame(960));
        assertThatThrownBy(failed::join)
                .hasRootCauseInstanceOf(IllegalStateException.class);
        assertThat(output.submittedSamples()).isZero();
        assertThat(output.playedDuration()).isZero();
        PlaybackFinishedEvent failedPlayout = output.waitForPlayout().get(1, TimeUnit.SECONDS);
        assertThat(failedPlayout.playedSamples()).isZero();
        assertThat(failedPlayout.interrupted()).isFalse();

        transport.source.captureResults.add(CompletableFuture.completedFuture(null));
        output.captureFrame(frame(960)).get(1, TimeUnit.SECONDS);
        assertThat(output.submittedSamples()).isEqualTo(960);
        assertThat(output.playedDuration()).isEqualTo(Duration.ofMillis(20));
        assertThat(output.waitForPlayout().get(1, TimeUnit.SECONDS).playedSamples())
                .isEqualTo(960);
        output.close();
    }

    @Test
    void closeCompletesNativeTeardownBeforeReturning() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);
        assertThat(transport.publications).hasSize(1);
        FakePublication publication = transport.publications.get(0);

        output.close();

        assertThat(transport.source.closed).isTrue();
        assertThat(publication.unpublished).isTrue();
        assertThat(publication.unpublishFuture.get(1, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void closeUnpublishesPublicationThatCompletesAfterClose() throws Exception {
        FakeTransport transport = new FakeTransport();
        CompletableFuture<PublicationPort> publishFuture = new CompletableFuture<>();
        transport.publishResult = publishFuture;
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start();
        assertThat(transport.publishCalled.await(1, TimeUnit.SECONDS)).isTrue();

        assertTimeoutPreemptively(Duration.ofSeconds(1), output::close);
        assertThat(output.subscribed()).isCompletedExceptionally();

        FakePublication late = new FakePublication();
        publishFuture.complete(late);
        assertThat(late.unpublishedLatch.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(late.unpublished.get()).isTrue();
    }

    @Test
    void constructorDoesNotStartThreadsOrTimerAndUnstartedCloseIsClean() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        Field owner = ParticipantAudioOutput.class.getDeclaredField("owner");
        owner.setAccessible(true);
        Field timer = ParticipantAudioOutput.class.getDeclaredField("timer");
        timer.setAccessible(true);
        assertThat(owner.get(output)).isNull();
        assertThat(timer.get(output)).isNull();

        CompletableFuture<Void> queued = output.captureFrame(frame(960));
        assertTimeoutPreemptively(Duration.ofSeconds(1), output::close);
        assertThat(queued).isCompletedExceptionally();
        assertThat(output.subscribed()).isCompletedExceptionally();
        assertThat(transport.publishCalled.getCount()).isEqualTo(1);
        assertThat(output.start()).isCompletedExceptionally();
    }

    @Test
    void playheadReportingFollowsSyncTranscriptionOption() {
        ParticipantAudioOutput enabled = new ParticipantAudioOutput(
                new FakeTransport(), RoomOptions.defaults());
        ParticipantAudioOutput disabled = new ParticipantAudioOutput(
                new FakeTransport(),
                RoomOptions.builder().syncTranscription(false).build());
        assertThat(enabled.supportsPlayheadReporting()).isTrue();
        assertThat(disabled.supportsPlayheadReporting()).isFalse();
        enabled.close();
        disabled.close();
    }

    private static AudioFrame frame(int samples) {
        return AudioFrame.fromPcm16(new short[samples], 48_000, 1);
    }

    private static final class FakeTransport implements RoomTransport {
        private final FakeSource source = new FakeSource();
        private final List<FakePublication> publications = new CopyOnWriteArrayList<>();
        private final CountDownLatch publishCalled = new CountDownLatch(1);
        private volatile CompletableFuture<Void> subscription =
                CompletableFuture.completedFuture(null);
        private volatile CompletableFuture<PublicationPort> publishResult;

        @Override
        public AudioSourcePort createAudioSource(int sampleRate, int numChannels, int queueSizeMs) {
            return source;
        }

        @Override
        public CompletableFuture<PublicationPort> publishAudioTrack(
                AudioSourcePort source, String trackName) {
            publishCalled.countDown();
            if (publishResult != null) {
                return publishResult;
            }
            FakePublication publication = new FakePublication();
            publication.subscription = subscription;
            publications.add(publication);
            return CompletableFuture.<PublicationPort>completedFuture(publication);
        }
    }

    private static final class FakePublication implements PublicationPort {
        private volatile CompletableFuture<Void> subscription =
                CompletableFuture.completedFuture(null);
        private final AtomicBoolean unpublished = new AtomicBoolean();
        private final CountDownLatch unpublishedLatch = new CountDownLatch(1);
        private final CompletableFuture<Boolean> unpublishFuture = new CompletableFuture<>();

        @Override
        public String trackId() {
            return "track";
        }

        @Override
        public CompletableFuture<Void> waitForSubscription() {
            return subscription;
        }

        @Override
        public CompletableFuture<Void> unpublish() {
            unpublished.set(true);
            unpublishedLatch.countDown();
            unpublishFuture.complete(true);
            return CompletableFuture.completedFuture(null);
        }
    }

    private static final class FakeSource implements AudioSourcePort {
        private final List<AudioFrame> frames = new CopyOnWriteArrayList<>();
        private final List<String> events = new CopyOnWriteArrayList<>();
        private final Queue<CompletableFuture<Void>> captureResults =
                new ConcurrentLinkedQueue<>();
        private final AtomicInteger clearCount = new AtomicInteger();
        private final AtomicInteger playoutWaitCalls = new AtomicInteger();
        private final CountDownLatch firstCapture = new CountDownLatch(1);
        private final CountDownLatch firstClearEntered = new CountDownLatch(1);
        private final AtomicBoolean closed = new AtomicBoolean();
        private volatile CountDownLatch clearGate;
        private volatile double queuedDuration;

        @Override
        public CompletableFuture<Void> captureFrame(AudioFrame frame) {
            frames.add(frame);
            events.add("capture:" + frame.samplesPerChannel());
            firstCapture.countDown();
            CompletableFuture<Void> result = captureResults.poll();
            return result == null ? CompletableFuture.completedFuture(null) : result;
        }

        @Override
        public void clearQueue() {
            events.add("clear");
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
            events.add("wait");
            playoutWaitCalls.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {
            events.add("close");
            closed.set(true);
        }
    }
}
