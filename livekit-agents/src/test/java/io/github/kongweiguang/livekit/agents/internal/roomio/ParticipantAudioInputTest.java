/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioStreamConfig;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioStreamPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.ParticipantInfo;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TrackInfo;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TrackListener;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Regression tests for ParticipantAudioInput drain lifecycle, track-epoch filtering, and bounded
 * stream recovery.
 */
@Timeout(5)
class ParticipantAudioInputTest {
    @Test
    void cancellationDuringBlockedChannelSendExitsDrainCleanlyAndCloseJoins() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("user"));
        ParticipantAudioInput input = new ParticipantAudioInput(
                transport, RoomOptions.defaults());
        input.start();
        TrackInfo track = track("mic-1", "user");
        CountDownLatch blockedPoll = new CountDownLatch(1);
        AtomicInteger polls = new AtomicInteger();
        AtomicReference<Thread> drainThread = new AtomicReference<>();
        ControlledStream stream = new ControlledStream();
        stream.poller = () -> {
            drainThread.set(Thread.currentThread());
            int count = polls.incrementAndGet();
            if (count == 101) {
                blockedPoll.countDown();
            }
            return Optional.of(monoFrame(count));
        };
        stream.ended = () -> false;
        transport.streams.put("mic-1", stream);
        transport.emitTrackSubscribed(track, participant("user", track));

        assertThat(blockedPoll.await(2, TimeUnit.SECONDS)).isTrue();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (drainThread.get().getState() != Thread.State.WAITING
                && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(drainThread.get().getState()).isEqualTo(Thread.State.WAITING);
        input.close();
        assertThat(stream.closed).isTrue();
        assertThat(polls).hasValue(101);
    }

    /** B20: frames already queued by an old track are discarded once a new track epoch attaches. */
    @Test
    void hotSwapDiscardsQueuedFramesFromSupersededTrackEpoch() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantInfo user = participant("user");
        transport.participants.add(user);
        ParticipantAudioInput input = new ParticipantAudioInput(
                transport, RoomOptions.defaults());
        input.start();

        CountDownLatch firstQueued = new CountDownLatch(3);
        ControlledStream first = new ControlledStream();
        AtomicInteger firstEmits = new AtomicInteger();
        first.poller = () -> {
            int n = firstEmits.incrementAndGet();
            if (n <= 3) {
                firstQueued.countDown();
                return Optional.of(monoFrame(100 + n));
            }
            return Optional.empty();
        };
        first.ended = () -> false;
        TrackInfo track1 = track("mic-1", "user");
        transport.streams.put("mic-1", first);
        transport.emitTrackSubscribed(track1, participant("user", track1));
        assertThat(firstQueued.await(1, TimeUnit.SECONDS)).isTrue();

        /* Swap to mic-2 before the consumer reads any of mic-1's buffered frames. */
        ControlledStream second = new ControlledStream();
        AtomicInteger secondEmits = new AtomicInteger();
        second.poller = () -> secondEmits.incrementAndGet() == 1
                ? Optional.of(monoFrame(201))
                : Optional.empty();
        second.ended = () -> false;
        TrackInfo track2 = track("mic-2", "user");
        transport.streams.put("mic-2", second);
        transport.emitTrackSubscribed(track2, participant("user", track1, track2));

        Optional<AudioFrame> frame = input.frames().poll(Duration.ofSeconds(1));
        assertThat(frame).isPresent();
        assertThat(frame.orElseThrow().pcm16()).containsExactly(201);
        assertThat(first.closed).isTrue();
        input.close();
    }

    /** B20: unsubscribing the active track invalidates its already-queued frames. */
    @Test
    void unsubscribeDiscardsStaleQueuedFrames() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantInfo user = participant("user");
        transport.participants.add(user);
        ParticipantAudioInput input = new ParticipantAudioInput(
                transport, RoomOptions.defaults());
        input.start();

        CountDownLatch queued = new CountDownLatch(1);
        ControlledStream first = new ControlledStream();
        AtomicInteger emits = new AtomicInteger();
        first.poller = () -> {
            if (emits.incrementAndGet() == 1) {
                queued.countDown();
                return Optional.of(monoFrame(77));
            }
            return Optional.empty();
        };
        first.ended = () -> false;
        TrackInfo track1 = track("mic-1", "user");
        transport.streams.put("mic-1", first);
        transport.emitTrackSubscribed(track1, participant("user", track1));
        assertThat(queued.await(1, TimeUnit.SECONDS)).isTrue();

        transport.emitTrackUnsubscribed(track1, participant("user"));
        assertThat(input.frames().poll(Duration.ofMillis(60))).isEmpty();
        input.close();
    }

    /**
     * B21: poll exceptions while the track remains valid trigger bounded resubscription and
     * report the error without silently dropping audio input.
     */
    @Test
    void pollFailureResubscribesWhileTrackValidAndReportsError() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("user"));
        ParticipantAudioInput input = new ParticipantAudioInput(
                transport, RoomOptions.defaults());
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        input.onError(errors::add);
        input.start();

        ControlledStream failingStream = new ControlledStream();
        AtomicInteger firstPolls = new AtomicInteger();
        failingStream.poller = () -> {
            if (firstPolls.incrementAndGet() == 1) {
                return Optional.of(monoFrame(1));
            }
            throw new IllegalStateException("poll failed");
        };
        failingStream.ended = () -> false;

        ControlledStream recoveredStream = new ControlledStream();
        AtomicInteger secondPolls = new AtomicInteger();
        recoveredStream.poller = () -> secondPolls.incrementAndGet() == 1
                ? Optional.of(monoFrame(2))
                : Optional.empty();
        recoveredStream.ended = () -> false;

        transport.streamQueue.put("mic-1", new ConcurrentLinkedQueue<>(
                List.of(failingStream, recoveredStream)));
        TrackInfo track = track("mic-1", "user");
        transport.emitTrackSubscribed(track, participant("user", track));

        assertThat(input.frames().poll(Duration.ofSeconds(1))).isPresent()
                .get().satisfies(f -> assertThat(f.pcm16()).containsExactly(1));
        assertThat(input.frames().poll(Duration.ofSeconds(1))).isPresent()
                .get().satisfies(f -> assertThat(f.pcm16()).containsExactly(2));
        assertThat(failingStream.closed).isTrue();
        assertThat(errors).singleElement().satisfies(error ->
                assertThat(error).isInstanceOf(IllegalStateException.class).hasMessage("poll failed"));
        assertThat(transport.openCalls.get()).isEqualTo(2);
        input.close();
    }

    /** B21: persistent poll failures exhaust bounded resubscription and detach cleanly. */
    @Test
    void persistentPollFailuresStopAfterBoundedRetries() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("user"));
        ParticipantAudioInput input = new ParticipantAudioInput(
                transport, RoomOptions.defaults());
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        CountDownLatch detached = new CountDownLatch(1);
        input.onError(errors::add);
        input.onTrackChanged(t -> {
            if (t == null) {
                detached.countDown();
            }
        });
        input.start();

        Queue<ControlledStream> broken = new ConcurrentLinkedQueue<>();
        for (int i = 0; i < 5; i++) {
            ControlledStream s = new ControlledStream();
            s.poller = () -> {
                throw new IllegalStateException("persistent poll failure");
            };
            s.ended = () -> false;
            broken.add(s);
        }
        transport.streamQueue.put("mic-1", broken);
        TrackInfo track = track("mic-1", "user");
        transport.emitTrackSubscribed(track, participant("user", track));

        assertThat(detached.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(transport.openCalls.get()).isEqualTo(3);
        assertThat(errors).hasSize(3);
        input.close();
    }

    /** P2-05 (B21): transient openAudioStream() failure during recovery retries within budget. */
    @Test
    void transientReopenFailureRetriesAndRecoversAudioStream() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("user"));
        ParticipantAudioInput input = new ParticipantAudioInput(
                transport, RoomOptions.defaults());
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        input.onError(errors::add);
        input.start();

        ControlledStream failingStream = new ControlledStream();
        failingStream.poller = () -> {
            throw new IllegalStateException("poll failed");
        };
        failingStream.ended = () -> false;

        ControlledStream recoveredStream = new ControlledStream();
        AtomicInteger recoveredEmits = new AtomicInteger();
        recoveredStream.poller = () -> recoveredEmits.incrementAndGet() == 1
                ? Optional.of(monoFrame(99))
                : Optional.empty();
        recoveredStream.ended = () -> false;

        AtomicInteger openAttempt = new AtomicInteger();
        transport.openOverride = (track, config) -> {
            int attempt = openAttempt.incrementAndGet();
            if (attempt == 1) {
                return failingStream;
            }
            if (attempt == 2) {
                throw new IllegalStateException("native stream still releasing");
            }
            return recoveredStream;
        };

        TrackInfo track = track("mic-1", "user");
        transport.emitTrackSubscribed(track, participant("user", track));

        assertThat(input.frames().poll(Duration.ofSeconds(1))).isPresent()
                .get().satisfies(frame -> assertThat(frame.pcm16()).containsExactly(99));
        assertThat(openAttempt).hasValue(3);
        assertThat(errors).hasSize(2);
        assertThat(errors.get(0)).hasMessage("poll failed");
        assertThat(errors.get(1)).hasMessage("native stream still releasing");
        input.close();
    }

    /** P2-05: blocking openAudioStream() runs off-lock so close() finishes and discards late stream. */
    @Test
    void blockingOpenAudioStreamDoesNotBlockCloseAndDiscardsLateStream() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("user"));
        ParticipantAudioInput input = new ParticipantAudioInput(
                transport, RoomOptions.defaults());
        input.start();

        CountDownLatch openEntered = new CountDownLatch(1);
        CountDownLatch releaseOpen = new CountDownLatch(1);
        ControlledStream lateStream = new ControlledStream();
        transport.openOverride = (track, config) -> {
            openEntered.countDown();
            await(releaseOpen);
            return lateStream;
        };

        TrackInfo track = track("mic-slow", "user");
        CompletableFuture<Void> attach = CompletableFuture.runAsync(
                () -> transport.emitTrackSubscribed(track, participant("user", track)));
        assertThat(openEntered.await(1, TimeUnit.SECONDS)).isTrue();

        input.close();

        releaseOpen.countDown();
        attach.get(1, TimeUnit.SECONDS);
        assertThat(lateStream.closed).isTrue();
    }

    @Test
    void staleDrainCleanupCannotDeliverNullAfterNewerTrackAttach() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("user"));
        ParticipantAudioInput input = new ParticipantAudioInput(
                transport, RoomOptions.defaults());
        input.start();
        List<String> events = new CopyOnWriteArrayList<>();
        input.onTrackChanged(value -> events.add(value == null ? null : value.trackId()));

        CountDownLatch firstCloseEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstClose = new CountDownLatch(1);
        ControlledStream first = new ControlledStream();
        first.poller = Optional::empty;
        first.ended = () -> true;
        first.closeHook = () -> {
            firstCloseEntered.countDown();
            await(releaseFirstClose);
        };
        transport.streams.put("mic-1", first);
        TrackInfo track1 = track("mic-1", "user");
        transport.emitTrackSubscribed(track1, participant("user", track1));
        assertThat(firstCloseEntered.await(1, TimeUnit.SECONDS)).isTrue();

        CountDownLatch secondPollGate = new CountDownLatch(1);
        ControlledStream second = new ControlledStream();
        second.poller = () -> {
            await(secondPollGate);
            return Optional.empty();
        };
        second.ended = () -> true;
        transport.streams.put("mic-2", second);
        TrackInfo track2 = track("mic-2", "user");
        CompletableFuture<Void> secondAttach = CompletableFuture.runAsync(
                () -> transport.emitTrackSubscribed(
                        track2, participant("user", track1, track2)));

        releaseFirstClose.countDown();
        secondAttach.get(1, TimeUnit.SECONDS);
        assertThat(events).containsExactly("mic-1", null, "mic-2");
        secondPollGate.countDown();
        input.close();
    }

    @Test
    void closeJoinsDrainThreadBeforeReturning() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("user"));
        ParticipantAudioInput input = new ParticipantAudioInput(
                transport, RoomOptions.defaults());
        input.start();
        CountDownLatch pollEntered = new CountDownLatch(1);
        CountDownLatch releasePoll = new CountDownLatch(1);
        AtomicBoolean pollReturned = new AtomicBoolean();
        CountDownLatch closeCalled = new CountDownLatch(1);
        ControlledStream stream = new ControlledStream();
        stream.poller = () -> {
            pollEntered.countDown();
            await(releasePoll);
            pollReturned.set(true);
            return Optional.empty();
        };
        stream.ended = () -> true;
        stream.closeHook = closeCalled::countDown;
        transport.streams.put("mic-1", stream);
        TrackInfo track = track("mic-1", "user");
        transport.emitTrackSubscribed(track, participant("user", track));
        assertThat(pollEntered.await(1, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<Void> closeDone = CompletableFuture.runAsync(input::close);
        assertThat(closeCalled.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(closeDone).isNotDone();
        releasePoll.countDown();
        closeDone.get(1, TimeUnit.SECONDS);
        assertThat(pollReturned).isTrue();
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(2, TimeUnit.SECONDS)) {
                throw new AssertionError("Timed out waiting for latch");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting for latch", interrupted);
        }
    }

    private static ParticipantInfo participant(String identity, TrackInfo... tracks) {
        return new ParticipantInfo(identity, ParticipantKind.STANDARD, List.of(tracks));
    }

    private static TrackInfo track(String id, String identity) {
        return new TrackInfo(id, identity, TrackKind.AUDIO, TrackSource.MICROPHONE);
    }

    private static AudioFrame monoFrame(int... samples) {
        short[] pcm = new short[samples.length];
        for (int i = 0; i < samples.length; i++) {
            pcm[i] = (short) samples[i];
        }
        return AudioFrame.fromPcm16(pcm, 48_000, 1);
    }

    private static AudioFrame monoFrame() {
        return monoFrame(1, 2, 3);
    }

    private static final class ControlledStream implements AudioStreamPort {
        private volatile Supplier<Optional<AudioFrame>> poller = Optional::empty;
        private volatile BooleanSupplier ended = () -> true;
        private volatile Runnable closeHook = () -> {
        };
        private final AtomicBoolean closed = new AtomicBoolean();

        @Override
        public Optional<AudioFrame> pollFrame(Duration timeout) {
            return poller.get();
        }

        @Override
        public boolean isEnded() {
            return ended.getAsBoolean();
        }

        @Override
        public void close() {
            closed.set(true);
            closeHook.run();
        }
    }

    private static final class FakeTransport implements RoomTransport {
        private final List<ParticipantInfo> participants = new CopyOnWriteArrayList<>();
        private final List<Consumer<ParticipantInfo>> connectListeners =
                new CopyOnWriteArrayList<>();
        private final List<Consumer<ParticipantInfo>> disconnectListeners =
                new CopyOnWriteArrayList<>();
        private final List<TrackListener> subscribedListeners = new CopyOnWriteArrayList<>();
        private final List<TrackListener> unsubscribedListeners = new CopyOnWriteArrayList<>();
        private final Map<String, ControlledStream> streams = new ConcurrentHashMap<>();
        private final Map<String, Queue<ControlledStream>> streamQueue = new ConcurrentHashMap<>();
        private final AtomicInteger openCalls = new AtomicInteger();
        private volatile java.util.function.BiFunction<TrackInfo, AudioStreamConfig, AudioStreamPort>
                openOverride;

        @Override
        public List<ParticipantInfo> remoteParticipants() {
            return List.copyOf(participants);
        }

        @Override
        public AutoCloseable onParticipantConnected(Consumer<ParticipantInfo> listener) {
            connectListeners.add(listener);
            return () -> connectListeners.remove(listener);
        }

        @Override
        public AutoCloseable onParticipantDisconnected(Consumer<ParticipantInfo> listener) {
            disconnectListeners.add(listener);
            return () -> disconnectListeners.remove(listener);
        }

        @Override
        public AutoCloseable onTrackSubscribed(TrackListener listener) {
            subscribedListeners.add(listener);
            return () -> subscribedListeners.remove(listener);
        }

        @Override
        public AutoCloseable onTrackUnsubscribed(TrackListener listener) {
            unsubscribedListeners.add(listener);
            return () -> unsubscribedListeners.remove(listener);
        }

        @Override
        public AudioStreamPort openAudioStream(TrackInfo track, AudioStreamConfig config) {
            openCalls.incrementAndGet();
            var override = openOverride;
            if (override != null) {
                return override.apply(track, config);
            }
            Queue<ControlledStream> queued = streamQueue.get(track.trackId());
            if (queued != null && !queued.isEmpty()) {
                return queued.poll();
            }
            return streams.computeIfAbsent(track.trackId(), ignored -> new ControlledStream());
        }

        private void emitTrackSubscribed(TrackInfo track, ParticipantInfo participant) {
            for (TrackListener listener : subscribedListeners) {
                listener.onTrack(track, participant);
            }
        }

        private void emitTrackUnsubscribed(TrackInfo track, ParticipantInfo participant) {
            for (TrackListener listener : unsubscribedListeners) {
                listener.onTrack(track, participant);
            }
        }
    }
}
