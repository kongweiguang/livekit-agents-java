/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioStreamConfig;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioStreamPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.ParticipantInfo;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TrackInfo;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TrackListener;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Regression tests for ParticipantAudioInput drain lifecycle and track-change ordering. */
@Timeout(5)
class ParticipantAudioInputTest {
    @Test
    void cancellationDuringBlockedChannelSendExitsDrainCleanlyAndCloseJoins() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("user"));
        ParticipantAudioInput input = new ParticipantAudioInput(
                transport, RoomOptions.defaults());
        java.lang.reflect.Field framesField =
                ParticipantAudioInput.class.getDeclaredField("frames");
        framesField.setAccessible(true);
        @SuppressWarnings("unchecked")
        io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel<AudioFrame>
                channel = (io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel<AudioFrame>)
                        framesField.get(input);
        for (int index = 0; index < 100; index++) {
            assertThat(channel.trySend(monoFrame())).isTrue();
        }
        input.start();
        TrackInfo track = track("mic-1", "user");
        CountDownLatch firstPoll = new CountDownLatch(1);
        AtomicInteger polls = new AtomicInteger();
        java.util.concurrent.atomic.AtomicReference<Thread> drainThread =
                new java.util.concurrent.atomic.AtomicReference<>();
        ControlledStream stream = new ControlledStream();
        stream.poller = () -> {
            drainThread.set(Thread.currentThread());
            polls.incrementAndGet();
            firstPoll.countDown();
            return Optional.of(monoFrame());
        };
        stream.ended = () -> false;
        transport.streams.put("mic-1", stream);
        transport.emitTrackSubscribed(track, participant("user", track));

        assertThat(firstPoll.await(1, TimeUnit.SECONDS)).isTrue();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (drainThread.get().getState() != Thread.State.WAITING
                && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(drainThread.get().getState()).isEqualTo(Thread.State.WAITING);
        input.close();
        assertThat(stream.closed).isTrue();
        assertThat(polls).hasValue(1);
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

    private static AudioFrame monoFrame() {
        return AudioFrame.fromPcm16(new short[] {1, 2, 3}, 48_000, 1);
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
            return streams.computeIfAbsent(track.trackId(), ignored -> new ControlledStream());
        }

        private void emitTrackSubscribed(TrackInfo track, ParticipantInfo participant) {
            for (TrackListener listener : subscribedListeners) {
                listener.onTrack(track, participant);
            }
        }
    }
}
