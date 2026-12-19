/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioSourcePort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.PublicationPort;
import io.github.kongweiguang.livekit.agents.internal.speech.PlaybackResult;
import io.github.kongweiguang.livekit.agents.internal.speech.PlaybackSegment;
import io.github.kongweiguang.livekit.agents.internal.speech.ReplayableAudioBuffer;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput.RecoveryOutcome;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Native-owner tests for clear barriers, unsubscribed clears, recovery rebuilds, segment cursor
 * isolation, and zero-duplicate pause/resume playback.
 */
@Timeout(10)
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
        assertThat(transport.source.firstClearEntered.await(1, TimeUnit.SECONDS)).isTrue();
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

    /**
     * B17: when a wedged native capture never settles within the reconcile timeout, the owner
     * destroys the wedged AudioSource, isolates late callbacks, rebuilds/republishes a fresh
     * AudioSource, and resumes playback cleanly.
     */
    @Test
    void reconciliationTimeoutTriggersRecoveryRebuildsSourceAndIsolatesLateOldNative()
            throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.createFreshSourceOnSubsequentCalls = true;
        CompletableFuture<Void> wedgedOldNative = new CompletableFuture<>();
        transport.source.captureResults.add(wedgedOldNative);
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);
        output.captureFrame(frame(960));
        assertThat(transport.source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<PlaybackFinishedEvent> barrier = output.clearBufferAndWait();
        CompletableFuture<Void> replacement = output.captureFrame(frame(960));

        assertThatThrownBy(() -> barrier.get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);

        /* Recovery closes wedged old source, unpublishes old track, and rebuilds new source. */
        replacement.get(2, TimeUnit.SECONDS);
        assertThat(transport.sources).hasSize(2);
        FakeSource oldSource = transport.sources.get(0);
        FakeSource newSource = transport.sources.get(1);
        assertThat(oldSource.closed).isTrue();
        assertThat(oldSource.playoutWaitCalls).hasValue(0);
        assertThat(transport.publications).hasSize(2);
        assertThat(transport.publications.get(0).unpublished).isTrue();
        assertThat(newSource.frames).hasSize(1);

        /* Late settlement of the wedged old native future must not affect the new source/segment. */
        wedgedOldNative.complete(null);
        output.captureFrame(frame(960)).get(1, TimeUnit.SECONDS);
        assertThat(newSource.frames).hasSize(2);
        assertThat(output.submittedSamples()).isEqualTo(1920);
        PlaybackFinishedEvent recovered = output.clearBufferAndWait().get(1, TimeUnit.SECONDS);
        assertThat(recovered.interrupted()).isTrue();
        assertThat(recovered.playedSamples()).isEqualTo(1920);
        output.close();
    }

    /** B17: failure while rebuilding AudioSource enters terminal state and fails waiters. */
    @Test
    void recoveryRebuildFailureEntersTerminalStateAndFailsWaiters() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.failNextCreateAudioSource.set(false);
        CompletableFuture<Void> wedgedOldNative = new CompletableFuture<>();
        transport.source.captureResults.add(wedgedOldNative);
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);
        output.captureFrame(frame(960));
        assertThat(transport.source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();

        transport.failNextCreateAudioSource.set(true);
        CompletableFuture<PlaybackFinishedEvent> barrier = output.clearBufferAndWait();
        CompletableFuture<Void> replacement = output.captureFrame(frame(960));

        assertThatThrownBy(() -> barrier.get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThatThrownBy(() -> replacement.get(2, TimeUnit.SECONDS))
                .hasRootCauseInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> output.captureFrame(frame(960)).get(1, TimeUnit.SECONDS))
                .isInstanceOf(Exception.class);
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

    /** B16: clearBufferAndWait and clearBuffer complete immediately without waiting for subscriber. */
    @Test
    void clearBufferAndWaitCompletesImmediatelyWithoutSubscriber() throws Exception {
        FakeTransport transport = new FakeTransport();
        CompletableFuture<Void> subscription = new CompletableFuture<>();
        transport.subscription = subscription;
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start();

        CompletableFuture<Void> queuedCapture = output.captureFrame(frame(480));
        CompletableFuture<Void> queuedFlush = output.flush();
        CompletableFuture<PlaybackFinishedEvent> queuedWait = output.waitForPlayout();

        PlaybackFinishedEvent cleared = output.clearBufferAndWait().get(1, TimeUnit.SECONDS);
        assertThat(cleared.interrupted()).isTrue();
        assertThat(cleared.playedSamples()).isZero();
        assertThat(cleared.playedDuration()).isZero();
        assertThat(queuedCapture).isCancelled();
        assertThat(queuedFlush).isCancelled();
        assertThat(queuedWait.get(1, TimeUnit.SECONDS).interrupted()).isTrue();

        /* Subsequent operations after unsubscribed clear still run cleanly once subscribed. */
        CompletableFuture<Void> next = output.captureFrame(frame(480));
        CompletableFuture<Void> nextFlush = output.flush();
        CompletableFuture<PlaybackFinishedEvent> nextWait = output.waitForPlayout();
        subscription.complete(null);
        next.get(1, TimeUnit.SECONDS);
        nextFlush.get(1, TimeUnit.SECONDS);
        PlaybackFinishedEvent event = nextWait.get(1, TimeUnit.SECONDS);
        assertThat(event.playedSamples()).isEqualTo(480);
        assertThat(event.interrupted()).isFalse();
        assertThat(transport.source.events).containsExactly("clear", "capture:480", "wait");
        output.close();
    }

    @Test
    void queuedAudioOperationsKeepStrictFifoOrderBeforeSubscription() throws Exception {
        FakeTransport transport = new FakeTransport();
        CompletableFuture<Void> subscription = new CompletableFuture<>();
        transport.subscription = subscription;
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start();

        CompletableFuture<Void> first = output.captureFrame(frame(480));
        CompletableFuture<Void> firstFlush = output.flush();
        CompletableFuture<Void> second = output.captureFrame(frame(480));
        CompletableFuture<Void> secondFlush = output.flush();
        CompletableFuture<PlaybackFinishedEvent> playout = output.waitForPlayout();
        assertThat(transport.source.events).isEmpty();

        subscription.complete(null);
        first.get(1, TimeUnit.SECONDS);
        firstFlush.get(1, TimeUnit.SECONDS);
        second.get(1, TimeUnit.SECONDS);
        secondFlush.get(1, TimeUnit.SECONDS);
        PlaybackFinishedEvent event = playout.get(1, TimeUnit.SECONDS);

        assertThat(transport.source.events)
                .containsExactly("capture:480", "capture:480", "wait");
        assertThat(event.playedSamples()).isEqualTo(960);
        assertThat(event.interrupted()).isFalse();
        output.close();
    }

    @Test
    void queuedAudioOperationsKeepStrictFifoOrderDuringClearReconciliation() throws Exception {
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
        second.get(1, TimeUnit.SECONDS);
        secondFlush.get(1, TimeUnit.SECONDS);
        PlaybackFinishedEvent event = playout.get(1, TimeUnit.SECONDS);

        assertThat(transport.source.events).containsExactly(
                "capture:960", "clear", "clear", "capture:480", "capture:480", "wait");
        assertThat(event.playedSamples()).isEqualTo(960);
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

    /**
     * B14: across 100 consecutive speech segments, each segment resets its cursor to zero so
     * {@code playedDuration()}, {@code onPlayhead}, and {@code waitForPlayout()} never accumulate
     * samples from previous turns.
     */
    @Test
    void hundredConsecutiveSegmentsResetRelativePlayheadToZeroEachTurn() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);

        long expectedGlobalSubmitted = 0L;
        for (int segment = 0; segment < 100; segment++) {
            int segmentFrames = (segment % 3) + 1;
            long segmentSamples = segmentFrames * 960L;
            output.beginSegment();
            List<Duration> observed = new CopyOnWriteArrayList<>();
            AutoCloseable registration = output.onPlayhead(observed::add);
            assertThat(output.playedDuration()).isZero();

            for (int f = 0; f < segmentFrames; f++) {
                output.captureFrame(frame(960)).get(1, TimeUnit.SECONDS);
            }
            output.flush().get(1, TimeUnit.SECONDS);
            PlaybackFinishedEvent finished = output.waitForPlayout().get(1, TimeUnit.SECONDS);
            registration.close();

            expectedGlobalSubmitted += segmentSamples;
            assertThat(output.submittedSamples()).isEqualTo(expectedGlobalSubmitted);
            assertThat(finished.interrupted()).isFalse();
            assertThat(finished.playedSamples()).isEqualTo(segmentSamples);
            assertThat(finished.playedDuration())
                    .isEqualTo(Duration.ofMillis(segmentFrames * 20L));
            assertThat(observed).isNotEmpty();
            assertThat(observed.getFirst()).isZero();
            assertThat(output.playedDuration()).isZero();
        }
        output.close();
    }

    /**
     * Pause/Resume: pausing mid-frame retains only the unplayed suffix in {@link
     * ReplayableAudioBuffer} and {@code resumePlayout()} replays exact remaining samples with zero
     * duplicates.
     */
    @Test
    void pauseAndResumeReplaysExactUnplayedSuffixWithZeroDuplicateSamples() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);
        assertThat(output.supportsPauseResume()).isTrue();

        short[] s1 = rampPcm(0, 960);
        short[] s2 = rampPcm(960, 960);
        short[] s3 = rampPcm(1920, 960);

        transport.source.queuedDuration = 0.0;
        output.captureFrame(AudioFrame.fromPcm16(s1, 48_000, 1)).get(1, TimeUnit.SECONDS);
        transport.source.queuedDuration = 960.0 / 48_000.0;
        output.captureFrame(AudioFrame.fromPcm16(s2, 48_000, 1)).get(1, TimeUnit.SECONDS);
        /* Simulate 1680 samples still queued (2880 submitted - 1680 queued = 1200 played). */
        transport.source.queuedDuration = 1680.0 / 48_000.0;
        output.captureFrame(AudioFrame.fromPcm16(s3, 48_000, 1)).get(1, TimeUnit.SECONDS);
        CompletableFuture<PlaybackFinishedEvent> playout = output.waitForPlayout();

        PlaybackFinishedEvent paused = output.pausePlayout().get(1, TimeUnit.SECONDS);
        assertThat(paused.interrupted()).isTrue();
        assertThat(paused.playedSamples()).isEqualTo(1200L);
        assertThat(playout).isNotDone();

        int framesBeforeResume = transport.source.frames.size();
        assertThat(framesBeforeResume).isEqualTo(3);

        /* Resume; only [1200, 2880) must be re-submitted (720 + 960 = 1680 samples). */
        output.resumePlayout().get(1, TimeUnit.SECONDS);
        PlaybackFinishedEvent completed = playout.get(1, TimeUnit.SECONDS);
        assertThat(completed.interrupted()).isFalse();
        assertThat(completed.playedSamples()).isEqualTo(2880L);

        List<AudioFrame> replayed = transport.source.frames.subList(
                framesBeforeResume, transport.source.frames.size());
        short[] replayedPcm = flatten(replayed);
        assertThat(replayedPcm).hasSize(1680);
        for (int i = 0; i < replayedPcm.length; i++) {
            assertThat(replayedPcm[i]).isEqualTo((short) (1200 + i));
        }
        output.close();
    }

    @Test
    void pauseThenClearDiscardsUnplayedBufferAndCompletesAtPausedCursor() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);

        output.captureFrame(frame(960)).get(1, TimeUnit.SECONDS);
        transport.source.queuedDuration = 960.0 / 48_000.0;
        output.captureFrame(frame(960)).get(1, TimeUnit.SECONDS);
        CompletableFuture<PlaybackFinishedEvent> playout = output.waitForPlayout();

        PlaybackFinishedEvent paused = output.pausePlayout().get(1, TimeUnit.SECONDS);
        assertThat(paused.playedSamples()).isEqualTo(960L);

        CompletableFuture<Void> queuedWhilePaused = output.captureFrame(frame(960));
        PlaybackFinishedEvent cleared = output.clearBufferAndWait().get(1, TimeUnit.SECONDS);
        assertThat(cleared.interrupted()).isTrue();
        assertThat(cleared.playedSamples()).isEqualTo(960L);
        assertThat(queuedWhilePaused).isCancelled();
        assertThat(playout.get(1, TimeUnit.SECONDS).playedSamples()).isEqualTo(960L);
        assertThat(transport.source.frames).hasSize(2);
        output.close();
    }

    @Test
    void playbackSegmentAndReplayableBufferContractsHold() {
        PlaybackSegment segment = new PlaybackSegment(3L, 1_000L, 500L);
        assertThat(segment.relativePlayedSamples(800L)).isZero();
        assertThat(segment.relativePlayedSamples(1_250L)).isEqualTo(250L);
        assertThat(segment.relativePlayedSamples(2_000L)).isEqualTo(500L);
        assertThat(segment.withAdditionalSamples(100L).submittedSamples()).isEqualTo(600L);

        PlaybackResult result = PlaybackResult.completed("hello", Duration.ofSeconds(1), 48_000L);
        assertThat(result.normalCompletion()).isTrue();
        assertThat(result.interrupted()).isFalse();

        ReplayableAudioBuffer buffer = new ReplayableAudioBuffer(48_000, 1, 2_000L);
        buffer.append(AudioFrame.fromPcm16(rampPcm(0, 960), 48_000, 1));
        buffer.append(AudioFrame.fromPcm16(rampPcm(960, 960), 48_000, 1));
        buffer.trimPlayedPrefix(500L);
        assertThat(buffer.bufferedSamples()).isEqualTo(1420L);
        short[] sliced = flatten(buffer.sliceFrom(1_200L));
        assertThat(sliced).hasSize(720);
        for (int i = 0; i < sliced.length; i++) {
            assertThat(sliced[i]).isEqualTo((short) (1_200 + i));
        }
        /* Exceeding max capacity evicts oldest prefix while preserving newest samples. */
        buffer.append(AudioFrame.fromPcm16(rampPcm(1920, 1_500), 48_000, 1));
        assertThat(buffer.bufferedSamples()).isLessThanOrEqualTo(2_000L);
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

    /** B30: playhead reporting stays active even when remote transcription sync is disabled. */
    @Test
    void playheadReportingAlwaysEnabledEvenWhenSyncTranscriptionDisabled() {
        ParticipantAudioOutput enabled = new ParticipantAudioOutput(
                new FakeTransport(), RoomOptions.defaults());
        ParticipantAudioOutput disabled = new ParticipantAudioOutput(
                new FakeTransport(),
                RoomOptions.builder().syncTranscription(false).build());
        assertThat(enabled.supportsPlayheadReporting()).isTrue();
        assertThat(disabled.supportsPlayheadReporting()).isTrue();
        enabled.close();
        disabled.close();
    }

    /** P0-05 (B15): revoked playback generations are rejected immediately at admission and flush. */
    @Test
    void generationFencedCaptureAndFlushRejectRevokedGenerationAfterClear() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);

        long gen1 = output.beginSegmentGeneration();
        output.clearBufferAndWait().get(1, TimeUnit.SECONDS);

        CompletableFuture<Void> staleCapture = output.captureFrame(frame(960), gen1);
        CompletableFuture<Void> staleFlush = output.flush(gen1);
        assertThat(staleCapture).isCompletedExceptionally();
        assertThat(staleFlush).isCompletedExceptionally();
        assertThatThrownBy(staleCapture::join)
                .isInstanceOf(java.util.concurrent.CancellationException.class)
                .hasMessage("Audio output generation revoked");
        assertThat(transport.source.frames).isEmpty();

        long gen2 = output.beginSegmentGeneration();
        CompletableFuture<Void> pending = new CompletableFuture<>();
        transport.source.captureResults.add(pending);
        CompletableFuture<Void> fresh = output.captureFrame(frame(960), gen2);
        assertThat(transport.source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(output.queuedDuration()).isEqualTo(Duration.ofMillis(20));
        pending.complete(null);
        fresh.get(1, TimeUnit.SECONDS);
        output.flush(gen2).get(1, TimeUnit.SECONDS);
        assertThat(transport.source.frames).hasSize(1);
        output.close();
    }

    /**
     * P1-07: pause-timeout recovery settles active capture, pause, resume, and waiter futures
     * without stranding callers, then emits RecoveryOutcome(true, null) once rebuilt.
     */
    @Test
    void pauseTimeoutRecoverySettlesActiveCapturesAndEmitsRecoveryOutcome() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.createFreshSourceOnSubsequentCalls = true;
        CompletableFuture<Void> wedged = new CompletableFuture<>();
        transport.source.captureResults.add(wedged);
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        List<RecoveryOutcome> outcomes = new CopyOnWriteArrayList<>();
        CountDownLatch recovered = new CountDownLatch(1);
        output.onRecoveryOutcome(outcome -> {
            outcomes.add(outcome);
            if (outcome.recovered()) {
                recovered.countDown();
            }
        });
        output.start().get(1, TimeUnit.SECONDS);

        CompletableFuture<Void> strandedCapture = output.captureFrame(frame(960));
        assertThat(transport.source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<PlaybackFinishedEvent> pause = output.pausePlayout();
        CompletableFuture<Void> resume = output.resumePlayout();

        assertThatThrownBy(() -> pause.get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThatThrownBy(() -> resume.get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThatThrownBy(() -> strandedCapture.get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThat(recovered.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(outcomes).singleElement().satisfies(outcome -> {
            assertThat(outcome.recovered()).isTrue();
            assertThat(outcome.cause()).isNull();
        });

        output.captureFrame(frame(960)).get(1, TimeUnit.SECONDS);
        assertThat(transport.sources).hasSize(2);
        assertThat(transport.sources.get(1).frames).hasSize(1);
        output.close();
    }

    /**
     * P1-08: clearing while RECOVERING with an async publication pending must not discard the
     * replacement source publication, and trackId() refreshes to the newly published track ID.
     */
    @Test
    void clearDuringAsyncRecoveryPublicationKeepsReplacementAndRefreshesTrackId() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.createFreshSourceOnSubsequentCalls = true;
        CompletableFuture<Void> wedged = new CompletableFuture<>();
        transport.source.captureResults.add(wedged);
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        List<RecoveryOutcome> outcomes = new CopyOnWriteArrayList<>();
        output.onRecoveryOutcome(outcomes::add);
        output.start().get(1, TimeUnit.SECONDS);
        String originalTrackId = output.trackId().get(1, TimeUnit.SECONDS);
        output.captureFrame(frame(960));
        assertThat(transport.source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<PublicationPort> asyncRecoveryPublish = new CompletableFuture<>();
        CountDownLatch recoveryPublishStarted = new CountDownLatch(1);
        transport.nextPublishOverride = () -> {
            recoveryPublishStarted.countDown();
            return asyncRecoveryPublish;
        };

        CompletableFuture<PlaybackFinishedEvent> barrier = output.clearBufferAndWait();
        assertThatThrownBy(() -> barrier.get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThat(recoveryPublishStarted.await(2, TimeUnit.SECONDS)).isTrue();

        // Issue another clear while RECOVERING before asyncRecoveryPublish finishes.
        PlaybackFinishedEvent midRecoveryClear =
                output.clearBufferAndWait().get(1, TimeUnit.SECONDS);
        assertThat(midRecoveryClear.interrupted()).isTrue();

        FakePublication replacementPublication = new FakePublication();
        asyncRecoveryPublish.complete(replacementPublication);

        CompletableFuture<Void> postRecoveryCapture = output.captureFrame(frame(960));
        postRecoveryCapture.get(2, TimeUnit.SECONDS);

        assertThat(replacementPublication.unpublished).isFalse();
        String refreshedTrackId = output.trackId().get(1, TimeUnit.SECONDS);
        assertThat(refreshedTrackId).isEqualTo(replacementPublication.trackId());
        assertThat(refreshedTrackId).isNotEqualTo(originalTrackId);
        assertThat(outcomes).singleElement().satisfies(outcome -> assertThat(outcome.recovered()).isTrue());
        output.close();
    }

    /** P0-01: terminal recovery failure emits RecoveryOutcome(false, cause) after bounded retries. */
    @Test
    void permanentRecoveryFailureEmitsNegativeRecoveryOutcome() throws Exception {
        FakeTransport transport = new FakeTransport();
        CompletableFuture<Void> wedged = new CompletableFuture<>();
        transport.source.captureResults.add(wedged);
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        CountDownLatch failedOutcome = new CountDownLatch(1);
        List<RecoveryOutcome> outcomes = new CopyOnWriteArrayList<>();
        output.onRecoveryOutcome(outcome -> {
            outcomes.add(outcome);
            if (!outcome.recovered()) {
                failedOutcome.countDown();
            }
        });
        output.start().get(1, TimeUnit.SECONDS);
        output.captureFrame(frame(960));
        assertThat(transport.source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();

        transport.failNextCreateAudioSource.set(true);
        CompletableFuture<PlaybackFinishedEvent> barrier = output.clearBufferAndWait();
        assertThatThrownBy(() -> barrier.get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThat(failedOutcome.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(outcomes).singleElement().satisfies(outcome -> {
            assertThat(outcome.recovered()).isFalse();
            assertThat(outcome.cause()).isInstanceOf(IllegalStateException.class);
        });
        output.close();
    }

    /** Section 6.3: out-of-order native capture completions preserve submission order on replay. */
    @Test
    void outOfOrderNativeCaptureCompletionPreservesSubmissionOrderOnReplay() throws Exception {
        FakeTransport transport = new FakeTransport();
        CompletableFuture<Void> futureA = new CompletableFuture<>();
        CompletableFuture<Void> futureB = new CompletableFuture<>();
        transport.source.captureResults.add(futureA);
        transport.source.captureResults.add(futureB);
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);

        short[] pcmA = rampPcm(0, 960);
        short[] pcmB = rampPcm(960, 960);
        output.captureFrame(AudioFrame.fromPcm16(pcmA, 48_000, 1));
        output.captureFrame(AudioFrame.fromPcm16(pcmB, 48_000, 1));
        // Strict single-in-flight serialization holds B until A settles.
        long waitA = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (transport.source.frames.size() < 1 && System.nanoTime() < waitA) {
            Thread.onSpinWait();
        }
        assertThat(transport.source.frames).hasSize(1);
        // Keep native queue full before completing A so releasePlayhead sees 0 played samples.
        transport.source.queuedDuration = 1920.0 / 48_000.0;
        futureA.complete(null);
        long waitB = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (transport.source.frames.size() < 2 && System.nanoTime() < waitB) {
            Thread.onSpinWait();
        }
        assertThat(transport.source.frames).hasSize(2);
        futureB.complete(null);
        // Pause at 0 played samples so replay returns both A and B in submission order.
        PlaybackFinishedEvent paused = output.pausePlayout().get(1, TimeUnit.SECONDS);
        assertThat(paused.playedSamples()).isZero();

        int framesBeforeResume = transport.source.frames.size();
        output.resumePlayout().get(1, TimeUnit.SECONDS);
        // Wait for both serialized replay captures to complete.
        long waitReplay = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (transport.source.frames.size() < framesBeforeResume + 2
                && System.nanoTime() < waitReplay) {
            Thread.onSpinWait();
        }
        List<AudioFrame> replayed = transport.source.frames.subList(
                framesBeforeResume, transport.source.frames.size());
        short[] replayedPcm = flatten(replayed);
        assertThat(replayedPcm).hasSize(1920);
        for (int i = 0; i < replayedPcm.length; i++) {
            assertThat(replayedPcm[i]).isEqualTo((short) i);
        }
        output.close();
    }

    /** B16: subscriber wait timeout fails cleanly while control clears remain non-blocking. */
    @Test
    void subscriberWaitTimeoutFailsCleanlyWhileControlsRemainNonBlocking() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.subscription = new CompletableFuture<>();
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults(), Duration.ofMillis(80));
        CompletableFuture<Void> subscribed = output.start();

        CompletableFuture<Void> queued = output.captureFrame(frame(480));
        PlaybackFinishedEvent cleared = output.clearBufferAndWait().get(1, TimeUnit.SECONDS);
        assertThat(cleared.interrupted()).isTrue();
        assertThat(queued).isCancelled();

        assertThatThrownBy(() -> subscribed.get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        output.close();
    }

    /**
     * P1-E / P0-A: candidate B publishes then fails subscription -> retry C succeeds -> B is
     * unpublished, trackId() resolves to C (never B), and RecoveryOutcome carries the matching
     * output epoch.
     */
    @Test
    void recoveryRetryUnpublishesFailedCandidateAndPublishesOnlyAcceptedTrackId()
            throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.createFreshSourceOnSubsequentCalls = true;
        CompletableFuture<Void> wedged = new CompletableFuture<>();
        transport.source.captureResults.add(wedged);
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        List<RecoveryOutcome> outcomes = new CopyOnWriteArrayList<>();
        output.onRecoveryOutcome(outcomes::add);
        output.start().get(1, TimeUnit.SECONDS);
        String originalTrackId = output.trackId().get(1, TimeUnit.SECONDS);
        assertThat(output.currentOutputEpoch()).isZero();

        output.captureFrame(frame(960));
        assertThat(transport.source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();

        FakePublication candidateB = new FakePublication();
        candidateB.subscription = CompletableFuture.failedFuture(
                new IllegalStateException("candidate B subscription failed"));
        FakePublication candidateC = new FakePublication();
        candidateC.subscription = CompletableFuture.completedFuture(null);
        AtomicInteger recoveryPublishCount = new AtomicInteger();
        transport.nextPublishOverride = () -> {
            FakePublication next = recoveryPublishCount.incrementAndGet() == 1
                    ? candidateB
                    : candidateC;
            transport.publications.add(next);
            return CompletableFuture.completedFuture(next);
        };

        CompletableFuture<PlaybackFinishedEvent> barrier = output.clearBufferAndWait();
        assertThatThrownBy(() -> barrier.get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);

        output.captureFrame(frame(960)).get(2, TimeUnit.SECONDS);
        assertThat(candidateB.unpublished).isTrue();
        assertThat(candidateC.unpublished).isFalse();
        assertThat(transport.sources).hasSize(3);
        assertThat(transport.sources.get(1).closed).isTrue();
        assertThat(transport.sources.get(2).closed).isFalse();

        String refreshedTrackId = output.trackId().get(1, TimeUnit.SECONDS);
        assertThat(refreshedTrackId).isEqualTo(candidateC.trackId());
        assertThat(refreshedTrackId).isNotEqualTo(candidateB.trackId());
        assertThat(refreshedTrackId).isNotEqualTo(originalTrackId);
        assertThat(output.currentOutputEpoch()).isEqualTo(1L);
        assertThat(outcomes).singleElement().satisfies(outcome -> {
            assertThat(outcome.epoch()).isZero();
            assertThat(outcome.recovered()).isTrue();
            assertThat(outcome.cause()).isNull();
        });
        output.close();
    }

    /**
     * P1-F: Duration.ZERO keeps the initial output alive waiting indefinitely for the first
     * subscriber, while an explicit positive timeout emits RecoveryOutcome(epoch, false, cause).
     */
    @Test
    void subscriberTimeoutPolicySupportsIndefiniteInitialWaitAndEmitsTerminalOutcome()
            throws Exception {
        FakeTransport indefiniteTransport = new FakeTransport();
        CompletableFuture<Void> delayedSub = new CompletableFuture<>();
        indefiniteTransport.subscription = delayedSub;
        ParticipantAudioOutput indefiniteOutput = new ParticipantAudioOutput(
                indefiniteTransport, RoomOptions.defaults());
        indefiniteOutput.start();
        CountDownLatch ownerFence = new CountDownLatch(1);
        AutoCloseable reg = indefiniteOutput.onPlayhead(ignored -> ownerFence.countDown());
        assertThat(ownerFence.await(1, TimeUnit.SECONDS)).isTrue();
        reg.close();
        assertThat(indefiniteOutput.subscribed()).isNotDone();
        delayedSub.complete(null);
        indefiniteOutput.subscribed().get(1, TimeUnit.SECONDS);
        indefiniteOutput.close();

        FakeTransport timedTransport = new FakeTransport();
        timedTransport.subscription = new CompletableFuture<>();
        RoomOptions timedOptions = RoomOptions.builder()
                .outputSubscriberTimeout(Duration.ofMillis(60))
                .build();
        ParticipantAudioOutput timedOutput = new ParticipantAudioOutput(
                timedTransport, timedOptions);
        List<RecoveryOutcome> outcomes = new CopyOnWriteArrayList<>();
        CountDownLatch failedOutcome = new CountDownLatch(1);
        timedOutput.onRecoveryOutcome(outcome -> {
            outcomes.add(outcome);
            if (!outcome.recovered()) {
                failedOutcome.countDown();
            }
        });
        CompletableFuture<Void> sub = timedOutput.start();
        assertThatThrownBy(() -> sub.get(2, TimeUnit.SECONDS))
                .hasCauseInstanceOf(TimeoutException.class);
        assertThat(failedOutcome.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(outcomes).singleElement().satisfies(outcome -> {
            assertThat(outcome.epoch()).isZero();
            assertThat(outcome.recovered()).isFalse();
            assertThat(outcome.cause()).isInstanceOf(TimeoutException.class);
        });
        timedOutput.close();
    }

    /**
     * P1-K: equal-length A fails and B succeeds -> advancing playhead by B.length retires B
     * completely so pause/resume replays zero samples of B.
     */
    @Test
    void failedReservationCollapsesTimelineSoPauseResumeDoesNotReplaySucceededFrame()
            throws Exception {
        ReplayableAudioBuffer buffer = new ReplayableAudioBuffer(48_000, 1, 10_000L);
        ReplayableAudioBuffer.Slot slotA = buffer.reserve(
                AudioFrame.fromPcm16(rampPcm(0, 960), 48_000, 1));
        ReplayableAudioBuffer.Slot slotB = buffer.reserve(
                AudioFrame.fromPcm16(rampPcm(960, 960), 48_000, 1));
        // Out-of-order: B settles while A is still pending; trim must stop at unsettled A (P1-K).
        buffer.settle(slotB, true);
        buffer.trimPlayedPrefix(960L);
        assertThat(buffer.bufferedSamples()).isEqualTo(1920);
        // Once A fails and collapses, trimming 960L retires B cleanly (mirrors releasePlayhead).
        buffer.settle(slotA, false);
        buffer.trimPlayedPrefix(960L);
        assertThat(buffer.bufferedSamples()).isZero();
        assertThat(buffer.sliceFrom(960L)).isEmpty();

        FakeTransport transport = new FakeTransport();
        CompletableFuture<Void> failA = CompletableFuture.failedFuture(
                new IllegalStateException("A failed"));
        CompletableFuture<Void> succeedB = CompletableFuture.completedFuture(null);
        transport.source.captureResults.add(failA);
        transport.source.captureResults.add(succeedB);
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);

        CompletableFuture<Void> captureA = output.captureFrame(
                AudioFrame.fromPcm16(rampPcm(0, 960), 48_000, 1));
        CompletableFuture<Void> captureB = output.captureFrame(
                AudioFrame.fromPcm16(rampPcm(960, 960), 48_000, 1));
        assertThatThrownBy(captureA::join).hasRootCauseInstanceOf(IllegalStateException.class);
        captureB.get(1, TimeUnit.SECONDS);

        // Advance playhead by full B length (queuedDuration = 0 -> played = 960).
        transport.source.queuedDuration = 0.0;
        PlaybackFinishedEvent paused = output.pausePlayout().get(1, TimeUnit.SECONDS);
        assertThat(paused.playedSamples()).isEqualTo(960L);
        int framesBeforeResume = transport.source.frames.size();
        output.resumePlayout().get(1, TimeUnit.SECONDS);
        assertThat(transport.source.frames).hasSize(framesBeforeResume);
        output.close();
    }

    @Test
    void p1kTrimPlayedPrefixNeverSkipsUnsettledEarlierSlot() {
        ReplayableAudioBuffer buffer = new ReplayableAudioBuffer(48_000, 1);
        ReplayableAudioBuffer.Slot slotA =
                buffer.reserve(AudioFrame.fromPcm16(rampPcm(100, 4), 48_000, 1));
        ReplayableAudioBuffer.Slot slotB =
                buffer.reserve(AudioFrame.fromPcm16(rampPcm(200, 4), 48_000, 1));

        // Out-of-order settle: B completes first while A is still pending.
        buffer.settle(slotB, true);
        buffer.trimPlayedPrefix(4);
        buffer.settle(slotA, true);

        // Once both are settled, advancing past A (4 samples) must retain B, not A.
        buffer.trimPlayedPrefix(4);
        assertThat(flatten(buffer.sliceFrom(4))).containsExactly(200, 201, 202, 203);
    }

    /**
     * Regression for live native FFI {@code InvalidState - failed to capture frame}:
     * LiveKit's AudioSource allows only serialized capture admission across sliced bursts,
     * pre-subscription backlog drains, and pause/resume replays.
     */
    @Test
    void nativeCapturesAreStrictlySerializedAcrossBurstPreSubscriptionAndReplay() throws Exception {
        // 1. Single 600 ms frame (30 x 20 ms slices) + waitForPlayout().
        FakeTransport burstTransport = new FakeTransport();
        burstTransport.source.enforceSingleInFlight = true;
        ParticipantAudioOutput burstOutput = new ParticipantAudioOutput(
                burstTransport, RoomOptions.defaults());
        burstOutput.start().get(1, TimeUnit.SECONDS);
        burstOutput.captureFrame(frame(28_800)).get(5, TimeUnit.SECONDS);
        PlaybackFinishedEvent burstDone = burstOutput.waitForPlayout().get(5, TimeUnit.SECONDS);
        assertThat(burstTransport.source.maxInFlight.get()).isEqualTo(1);
        assertThat(burstTransport.source.frames).hasSize(30);
        assertThat(burstOutput.submittedSamples()).isEqualTo(28_800L);
        assertThat(burstDone.playedSamples()).isEqualTo(28_800L);
        assertThat(burstDone.interrupted()).isFalse();
        burstOutput.close();

        // 2. 20 frames queued before remote subscription.
        FakeTransport preSubTransport = new FakeTransport();
        preSubTransport.source.enforceSingleInFlight = true;
        CompletableFuture<Void> subGate = new CompletableFuture<>();
        preSubTransport.subscription = subGate;
        ParticipantAudioOutput preSubOutput = new ParticipantAudioOutput(
                preSubTransport, RoomOptions.defaults());
        preSubOutput.start();
        List<CompletableFuture<Void>> preSubCaptures = new java.util.ArrayList<>();
        for (int i = 0; i < 20; i++) {
            preSubCaptures.add(preSubOutput.captureFrame(frame(960)));
        }
        assertThat(preSubTransport.source.frames).isEmpty();
        subGate.complete(null);
        CompletableFuture.allOf(preSubCaptures.toArray(new CompletableFuture[0]))
                .get(5, TimeUnit.SECONDS);
        assertThat(preSubTransport.source.maxInFlight.get()).isEqualTo(1);
        assertThat(preSubTransport.source.frames).hasSize(20);
        assertThat(preSubOutput.submittedSamples()).isEqualTo(19_200L);
        preSubOutput.close();

        // 3. Pause mid-segment then resume with multiple unplayed frames.
        FakeTransport replayTransport = new FakeTransport();
        replayTransport.source.enforceSingleInFlight = true;
        replayTransport.source.queuedDuration = 0.080; // 4 unplayed 20 ms frames out of 5.
        ParticipantAudioOutput replayOutput = new ParticipantAudioOutput(
                replayTransport, RoomOptions.defaults());
        replayOutput.start().get(1, TimeUnit.SECONDS);
        replayOutput.captureFrame(AudioFrame.fromPcm16(rampPcm(0, 4_800), 48_000, 1))
                .get(5, TimeUnit.SECONDS);
        CompletableFuture<PlaybackFinishedEvent> playoutWait = replayOutput.waitForPlayout();
        PlaybackFinishedEvent paused = replayOutput.pausePlayout().get(2, TimeUnit.SECONDS);
        assertThat(paused.playedSamples()).isEqualTo(960L);
        assertThat(playoutWait).isNotDone();
        int framesBeforeResume = replayTransport.source.frames.size();
        replayOutput.resumePlayout().get(2, TimeUnit.SECONDS);
        PlaybackFinishedEvent resumedDone = playoutWait.get(5, TimeUnit.SECONDS);
        assertThat(replayTransport.source.maxInFlight.get()).isEqualTo(1);
        assertThat(replayTransport.source.frames.size() - framesBeforeResume).isEqualTo(4);
        assertThat(resumedDone.playedSamples()).isEqualTo(4_800L);
        assertThat(resumedDone.interrupted()).isFalse();
        replayOutput.close();
    }

    private static AudioFrame frame(int samples) {
        return AudioFrame.fromPcm16(new short[samples], 48_000, 1);
    }

    private static short[] rampPcm(int start, int length) {
        short[] samples = new short[length];
        for (int i = 0; i < length; i++) {
            samples[i] = (short) (start + i);
        }
        return samples;
    }

    private static short[] flatten(List<AudioFrame> frames) {
        int total = frames.stream().mapToInt(AudioFrame::samplesPerChannel).sum();
        short[] combined = new short[total];
        int offset = 0;
        for (AudioFrame f : frames) {
            short[] pcm = f.pcm16();
            System.arraycopy(pcm, 0, combined, offset, pcm.length);
            offset += pcm.length;
        }
        return combined;
    }

    private static final class FakeTransport implements RoomTransport {
        private final FakeSource source = new FakeSource();
        private final List<FakeSource> sources = new CopyOnWriteArrayList<>();
        private final List<FakePublication> publications = new CopyOnWriteArrayList<>();
        private final CountDownLatch publishCalled = new CountDownLatch(1);
        private final AtomicBoolean failNextCreateAudioSource = new AtomicBoolean();
        private volatile boolean createFreshSourceOnSubsequentCalls;
        private volatile CompletableFuture<Void> subscription =
                CompletableFuture.completedFuture(null);
        private volatile CompletableFuture<PublicationPort> publishResult;
        private volatile java.util.function.Supplier<CompletableFuture<PublicationPort>>
                nextPublishOverride;

        @Override
        public AudioSourcePort createAudioSource(int sampleRate, int numChannels, int queueSizeMs) {
            if (failNextCreateAudioSource.get()) {
                throw new IllegalStateException("createAudioSource failed");
            }
            FakeSource created = sources.isEmpty() || !createFreshSourceOnSubsequentCalls
                    ? source
                    : new FakeSource();
            sources.add(created);
            return created;
        }

        @Override
        public CompletableFuture<PublicationPort> publishAudioTrack(
                AudioSourcePort source, String trackName) {
            publishCalled.countDown();
            var override = nextPublishOverride;
            if (override != null && !publications.isEmpty()) {
                return override.get();
            }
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
            return "track-" + System.identityHashCode(this);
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
        private final AtomicInteger activeInFlight = new AtomicInteger();
        private final AtomicInteger maxInFlight = new AtomicInteger();
        private volatile boolean enforceSingleInFlight;
        private volatile CountDownLatch clearGate;
        private volatile double queuedDuration;

        @Override
        public CompletableFuture<Void> captureFrame(AudioFrame frame) {
            int inFlightNow = activeInFlight.incrementAndGet();
            maxInFlight.accumulateAndGet(inFlightNow, Math::max);
            frames.add(frame);
            events.add("capture:" + frame.samplesPerChannel());
            firstCapture.countDown();
            if (enforceSingleInFlight && inFlightNow > 1) {
                activeInFlight.decrementAndGet();
                return CompletableFuture.failedFuture(new IllegalStateException(
                        "InvalidState - failed to capture frame (inFlight=" + inFlightNow + ")"));
            }
            CompletableFuture<Void> result = captureResults.poll();
            if (result != null) {
                return result.whenComplete((ignored, err) -> activeInFlight.decrementAndGet());
            }
            if (enforceSingleInFlight) {
                CompletableFuture<Void> async = new CompletableFuture<>();
                CompletableFuture.delayedExecutor(2, TimeUnit.MILLISECONDS).execute(() -> {
                    activeInFlight.decrementAndGet();
                    async.complete(null);
                });
                return async;
            }
            activeInFlight.decrementAndGet();
            return CompletableFuture.completedFuture(null);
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
