/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioStreamConfig;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioStreamPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.ParticipantInfo;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TrackInfo;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Links one remote participant and seamlessly moves its audio tracks into one bounded channel. */
public final class ParticipantAudioInput implements AudioInput {
    private static final Logger LOGGER = LoggerFactory.getLogger(ParticipantAudioInput.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(20);
    private static final Duration CLOSE_DRAIN_TIMEOUT = Duration.ofSeconds(2);
    private static final int CHANNEL_CAPACITY = 100;

    private final RoomTransport transport;
    private final RoomOptions options;
    private final AsyncChannel<AudioFrame> frames = new AsyncChannel<>(CHANNEL_CAPACITY);
    private final CancellationToken.Source cancellation = CancellationToken.source();
    private final ReentrantLock stateLock = new ReentrantLock();
    private final ReentrantLock attachLock = new ReentrantLock();
    private final CopyOnWriteArrayList<AutoCloseable> registrations =
            new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Consumer<TrackInfo>> trackListeners =
            new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Consumer<ParticipantInfo>> disconnectListeners =
            new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Consumer<ParticipantInfo>> linkListeners =
            new CopyOnWriteArrayList<>();
    private final List<DrainHandle> drains = new ArrayList<>();

    private volatile boolean started;
    private volatile boolean closed;
    private ParticipantInfo linkedParticipant;
    private TrackInfo currentTrack;
    private AudioStreamPort currentStream;
    private long streamGeneration;

    /** Creates an unstarted input; no native stream is opened until a matching track arrives. */
    public ParticipantAudioInput(RoomTransport transport, RoomOptions options) {
        this.transport = Objects.requireNonNull(transport, "transport");
        this.options = Objects.requireNonNull(options, "options");
    }

    /** Registers room listeners before scanning existing participants to close the discovery race. */
    public void start() {
        if (closed) {
            throw new IllegalStateException("Audio input is closed");
        }
        stateLock.lock();
        try {
            if (started) {
                return;
            }
            started = true;
        } finally {
            stateLock.unlock();
        }
        register(transport.onParticipantConnected(this::onParticipantConnected));
        register(transport.onParticipantDisconnected(this::onParticipantDisconnected));
        register(transport.onTrackSubscribed(this::onTrackSubscribed));
        register(transport.onTrackUnsubscribed(this::onTrackUnsubscribed));
        for (ParticipantInfo participant : transport.remoteParticipants()) {
            if (closed) {
                break;
            }
            onParticipantConnected(participant);
        }
    }

    @Override
    public int sampleRate() {
        return options.inputSampleRate();
    }

    @Override
    public int numChannels() {
        return options.inputChannels();
    }

    @Override
    public AsyncStream<AudioFrame> frames() {
        return frames;
    }

    /** Returns the currently linked participant snapshot, if selection has completed. */
    public Optional<ParticipantInfo> linkedParticipant() {
        stateLock.lock();
        try {
            return Optional.ofNullable(linkedParticipant);
        } finally {
            stateLock.unlock();
        }
    }

    /** Observes track attribution changes, including {@code null} when the last track detaches. */
    public void onTrackChanged(Consumer<TrackInfo> listener) {
        trackListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /** Observes only disconnection of the currently linked participant, not unrelated leaves. */
    public void onParticipantDisconnected(Consumer<ParticipantInfo> listener) {
        disconnectListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /** Observes each newly linked participant for transcript sender attribution. */
    public void onParticipantLinked(Consumer<ParticipantInfo> listener) {
        linkListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /**
     * Stops production and joins every drain thread (bounded) before returning so no poll remains
     * in flight during RTC shutdown.
     */
    @Override
    public void close() {
        boolean alreadyClosed;
        attachLock.lock();
        try {
            AudioStreamPort oldStream;
            stateLock.lock();
            try {
                alreadyClosed = closed;
                oldStream = currentStream;
                if (!alreadyClosed) {
                    closed = true;
                    streamGeneration++;
                    currentStream = null;
                    currentTrack = null;
                    linkedParticipant = null;
                }
            } finally {
                stateLock.unlock();
            }
            if (!alreadyClosed) {
                closeQuietly(oldStream);
                notifyTrackChanged(null);
            }
        } finally {
            attachLock.unlock();
        }
        if (alreadyClosed) {
            awaitDrains();
            return;
        }
        cancellation.cancel();
        for (AutoCloseable registration : registrations) {
            closeQuietly(registration);
        }
        registrations.clear();
        frames.complete();
        awaitDrains();
    }

    private void onParticipantConnected(ParticipantInfo participant) {
        if (closed || !linkIfAccepted(participant)) {
            return;
        }
        attachFirstAvailable(participant);
    }

    private void onTrackSubscribed(TrackInfo track, ParticipantInfo participant) {
        if (closed || !isAcceptedAudio(track)) {
            return;
        }
        linkIfAccepted(participant);
        stateLock.lock();
        try {
            if (linkedParticipant == null
                    || !linkedParticipant.identity().equals(participant.identity())) {
                return;
            }
        } finally {
            stateLock.unlock();
        }
        attach(track);
    }

    private void onTrackUnsubscribed(TrackInfo track, ParticipantInfo participant) {
        AudioStreamPort oldStream;
        attachLock.lock();
        try {
            stateLock.lock();
            try {
                if (closed || currentTrack == null
                        || !currentTrack.trackId().equals(track.trackId())
                        || !currentTrack.participantIdentity().equals(participant.identity())) {
                    return;
                }
                streamGeneration++;
                oldStream = currentStream;
                currentStream = null;
                currentTrack = null;
            } finally {
                stateLock.unlock();
            }
            closeQuietly(oldStream);
            notifyTrackChanged(null);
        } finally {
            attachLock.unlock();
        }
        attachFirstAvailable(participant);
    }

    private void onParticipantDisconnected(ParticipantInfo participant) {
        AudioStreamPort oldStream;
        attachLock.lock();
        try {
            stateLock.lock();
            try {
                if (closed || linkedParticipant == null
                        || !linkedParticipant.identity().equals(participant.identity())) {
                    return;
                }
                streamGeneration++;
                oldStream = currentStream;
                currentStream = null;
                currentTrack = null;
                linkedParticipant = null;
            } finally {
                stateLock.unlock();
            }
            closeQuietly(oldStream);
            notifyTrackChanged(null);
        } finally {
            attachLock.unlock();
        }
        for (Consumer<ParticipantInfo> listener : disconnectListeners) {
            try {
                listener.accept(participant);
            } catch (Throwable failure) {
                LOGGER.warn("Participant disconnect listener failed", failure);
            }
        }
        if (!closed) {
            for (ParticipantInfo candidate : transport.remoteParticipants()) {
                if (!candidate.identity().equals(participant.identity())
                        && linkIfAccepted(candidate)) {
                    attachFirstAvailable(candidate);
                    break;
                }
            }
        }
    }

    /** Links the first acceptable participant, or only the explicitly requested identity. */
    private boolean linkIfAccepted(ParticipantInfo participant) {
        boolean added = false;
        boolean result;
        stateLock.lock();
        try {
            if (closed) {
                result = false;
            } else if (linkedParticipant != null) {
                result = linkedParticipant.identity().equals(participant.identity());
            } else if (!isAccepted(participant)) {
                result = false;
            } else {
                linkedParticipant = participant;
                added = true;
                result = true;
            }
        } finally {
            stateLock.unlock();
        }
        if (added) {
            for (Consumer<ParticipantInfo> listener : linkListeners) {
                try {
                    listener.accept(participant);
                } catch (Throwable failure) {
                    LOGGER.warn("Participant link listener failed", failure);
                }
            }
        }
        return result;
    }

    /** Explicit identity overrides auto-link kind filters so a manually named bot can link. */
    private boolean isAccepted(ParticipantInfo participant) {
        Optional<String> explicit = options.participantIdentity();
        if (explicit.isPresent()) {
            return explicit.get().equals(participant.identity());
        }
        return options.participantKinds().contains(participant.kind());
    }

    private static boolean isAcceptedAudio(TrackInfo track) {
        return track.subscribed()
                && track.kind() == TrackKind.AUDIO
                && (track.source() == TrackSource.MICROPHONE
                        || track.source() == TrackSource.UNKNOWN);
    }

    private void attachFirstAvailable(ParticipantInfo participant) {
        stateLock.lock();
        try {
            if (linkedParticipant == null
                    || !linkedParticipant.identity().equals(participant.identity())) {
                return;
            }
        } finally {
            stateLock.unlock();
        }
        for (TrackInfo track : participant.tracks()) {
            if (isAcceptedAudio(track)
                    && track.participantIdentity().equals(participant.identity())) {
                attach(track);
                return;
            }
        }
    }

    /**
     * Opens and installs a replacement while serializing swaps against unsubscribe and close.
     * Track-change callbacks run while holding attachLock so a stale drain cleanup can never
     * deliver {@code null} after a newer attach notification.
     */
    private void attach(TrackInfo track) {
        attachLock.lock();
        try {
            AudioStreamPort oldStream;
            stateLock.lock();
            try {
                if (closed || linkedParticipant == null
                        || !linkedParticipant.identity().equals(track.participantIdentity())) {
                    return;
                }
                if (currentTrack != null && currentTrack.trackId().equals(track.trackId())) {
                    return;
                }
            } finally {
                stateLock.unlock();
            }
            AudioStreamConfig config = new AudioStreamConfig(
                    options.inputSampleRate(),
                    options.inputChannels(),
                    options.inputFrameSizeMs(),
                    options.noiseCancellation());
            AudioStreamPort newStream;
            try {
                newStream = transport.openAudioStream(track, config);
            } catch (Throwable failure) {
                LOGGER.warn("Failed to open audio track {}", track.trackId(), failure);
                return;
            }
            long generation;
            stateLock.lock();
            try {
                if (closed || linkedParticipant == null
                        || !linkedParticipant.identity().equals(track.participantIdentity())) {
                    closeQuietly(newStream);
                    return;
                }
                oldStream = currentStream;
                currentStream = newStream;
                currentTrack = track;
                generation = ++streamGeneration;
            } finally {
                stateLock.unlock();
            }
            closeQuietly(oldStream);
            notifyTrackChanged(track);
            CompletableFuture<Void> done = new CompletableFuture<>();
            Thread drainThread = Thread.ofVirtual()
                    .name("roomio-audio-input-" + track.participantIdentity()
                            + "-" + track.trackId())
                    .unstarted(() -> {
                        try {
                            drain(newStream, generation);
                        } finally {
                            removeDrain();
                            done.complete(null);
                        }
                    });
            drains.add(new DrainHandle(drainThread, done));
            drainThread.start();
        } finally {
            attachLock.unlock();
        }
    }

    /**
     * Drains one native stream into the shared channel.
     *
     * <p>Red-line invariant: every iteration polls first. Only an empty poll followed by
     * {@code isEnded()==true} terminates EOS processing, so buffered tail phonemes are emitted
     * before the stream is released. A generation check fences frames from a replaced track but
     * does not terminate or replace the shared channel.
     */
    private void drain(AudioStreamPort stream, long generation) {
        try {
            while (!closed) {
                Optional<AudioFrame> polled;
                try {
                    polled = stream.pollFrame(POLL_TIMEOUT);
                } catch (CancellationException stopped) {
                    break;
                } catch (Throwable failure) {
                    if (!closed) {
                        LOGGER.warn("Audio stream polling failed", failure);
                    }
                    break;
                }
                if (polled.isPresent()) {
                    if (!isCurrent(stream, generation)) {
                        continue;
                    }
                    AudioFrame frame = downmixIfRequired(polled.get());
                    try {
                        frames.send(frame, cancellation);
                    } catch (CancellationException cancelled) {
                        if (!closed) {
                            LOGGER.debug("Audio input cancelled during track drain", cancelled);
                        }
                        break;
                    } catch (IllegalStateException stopped) {
                        if (!closed) {
                            LOGGER.debug("Audio input channel stopped during track drain", stopped);
                        }
                        break;
                    }
                    continue;
                }
                if (stream.isEnded()) {
                    break;
                }
            }
        } finally {
            boolean notify = false;
            attachLock.lock();
            try {
                stateLock.lock();
                try {
                    if (currentStream == stream) {
                        currentStream = null;
                        currentTrack = null;
                        streamGeneration++;
                        notify = true;
                    }
                } finally {
                    stateLock.unlock();
                }
                closeQuietly(stream);
                if (notify) {
                    notifyTrackChanged(null);
                }
            } finally {
                attachLock.unlock();
            }
        }
    }

    private boolean isCurrent(AudioStreamPort stream, long generation) {
        stateLock.lock();
        try {
            return !closed && currentStream == stream && streamGeneration == generation;
        } finally {
            stateLock.unlock();
        }
    }

    private AudioFrame downmixIfRequired(AudioFrame frame) {
        if (options.inputChannels() != 1 || frame.numChannels() == 1) {
            return frame;
        }
        return Pcm16Mix.downmixToMono(frame);
    }

    private void notifyTrackChanged(TrackInfo track) {
        for (Consumer<TrackInfo> listener : trackListeners) {
            try {
                listener.accept(track);
            } catch (Throwable failure) {
                LOGGER.warn("Audio track listener failed", failure);
            }
        }
    }

    private void removeDrain() {
        attachLock.lock();
        try {
            Thread current = Thread.currentThread();
            drains.removeIf(handle -> handle.thread == current);
        } finally {
            attachLock.unlock();
        }
    }

    private void awaitDrains() {
        long deadline = System.nanoTime() + CLOSE_DRAIN_TIMEOUT.toNanos();
        List<DrainHandle> snapshot;
        attachLock.lock();
        try {
            snapshot = List.copyOf(drains);
        } finally {
            attachLock.unlock();
        }
        Thread current = Thread.currentThread();
        for (DrainHandle handle : snapshot) {
            if (handle.thread == current) {
                continue;
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                LOGGER.warn("Timed out waiting for audio input drain to stop");
                return;
            }
            try {
                handle.done.get(remaining, TimeUnit.NANOSECONDS);
            } catch (TimeoutException timeout) {
                LOGGER.warn("Timed out waiting for audio input drain to stop");
                return;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (ExecutionException ignored) {
                // Drain failures are logged inside the loop and never block shutdown.
            }
        }
    }

    private void register(AutoCloseable registration) {
        registrations.add(registration);
        if (closed && registrations.remove(registration)) {
            closeQuietly(registration);
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable failure) {
            LOGGER.debug("Failed to close audio input resource", failure);
        }
    }

    private record DrainHandle(Thread thread, CompletableFuture<Void> done) {
    }
}
