/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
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

/**
 * Links one remote participant and seamlessly moves its audio tracks into one bounded channel.
 *
 * <p>Every queued frame is tagged with a monotonic {@code trackEpoch} so hot-swaps or unsubscribes
 * immediately invalidate stale frames on the consumer side, and transient stream poll failures
 * trigger bounded resubscription while reporting errors upstream.
 */
public final class ParticipantAudioInput implements AudioInput {
    private static final Logger LOGGER = LoggerFactory.getLogger(ParticipantAudioInput.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(20);
    private static final Duration CLOSE_DRAIN_TIMEOUT = Duration.ofSeconds(2);
    private static final int CHANNEL_CAPACITY = 100;
    private static final int MAX_STREAM_RECOVERY_ATTEMPTS = 3;

    private final RoomTransport transport;
    private final RoomOptions options;
    private final AsyncChannel<EpochFrame> rawFrames = new AsyncChannel<>(CHANNEL_CAPACITY);
    private final EpochFilteredStream frames = new EpochFilteredStream();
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
    private final CopyOnWriteArrayList<Consumer<Throwable>> errorListeners =
            new CopyOnWriteArrayList<>();
    private final List<DrainHandle> drains = new ArrayList<>();

    private volatile boolean started;
    private volatile boolean closed;
    private volatile long trackEpoch;
    private ParticipantInfo linkedParticipant;
    private TrackInfo currentTrack;
    private AudioStreamPort currentStream;
    private CancellationToken.Source currentStreamCancellation;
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

    /** Observes non-fatal stream poll failures and exhausted resubscription errors. */
    public void onError(Consumer<Throwable> listener) {
        errorListeners.add(Objects.requireNonNull(listener, "listener"));
    }

    /**
     * Stops production and joins every drain thread (bounded) before returning so no poll remains
     * in flight during RTC shutdown.
     */
    @Override
    public void close() {
        boolean alreadyClosed;
        AudioStreamPort oldStream;
        CancellationToken.Source oldCancel;
        attachLock.lock();
        try {
            stateLock.lock();
            try {
                alreadyClosed = closed;
                oldStream = currentStream;
                oldCancel = currentStreamCancellation;
                if (!alreadyClosed) {
                    closed = true;
                    trackEpoch++;
                    streamGeneration++;
                    currentStream = null;
                    currentStreamCancellation = null;
                    currentTrack = null;
                    linkedParticipant = null;
                }
            } finally {
                stateLock.unlock();
            }
            if (!alreadyClosed) {
                notifyTrackChanged(null);
            }
        } finally {
            attachLock.unlock();
        }
        if (!alreadyClosed) {
            if (oldCancel != null) {
                oldCancel.cancel();
            }
            closeQuietly(oldStream);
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
        rawFrames.complete();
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
        CancellationToken.Source oldCancel;
        attachLock.lock();
        try {
            stateLock.lock();
            try {
                if (closed || currentTrack == null
                        || !currentTrack.trackId().equals(track.trackId())
                        || !currentTrack.participantIdentity().equals(participant.identity())) {
                    return;
                }
                trackEpoch++;
                streamGeneration++;
                oldStream = currentStream;
                oldCancel = currentStreamCancellation;
                currentStream = null;
                currentStreamCancellation = null;
                currentTrack = null;
            } finally {
                stateLock.unlock();
            }
            notifyTrackChanged(null);
        } finally {
            attachLock.unlock();
        }
        if (oldCancel != null) {
            oldCancel.cancel();
        }
        closeQuietly(oldStream);
        attachFirstAvailable(participant);
    }

    private void onParticipantDisconnected(ParticipantInfo participant) {
        AudioStreamPort oldStream;
        CancellationToken.Source oldCancel;
        attachLock.lock();
        try {
            stateLock.lock();
            try {
                if (closed || linkedParticipant == null
                        || !linkedParticipant.identity().equals(participant.identity())) {
                    return;
                }
                trackEpoch++;
                streamGeneration++;
                oldStream = currentStream;
                oldCancel = currentStreamCancellation;
                currentStream = null;
                currentStreamCancellation = null;
                currentTrack = null;
                linkedParticipant = null;
            } finally {
                stateLock.unlock();
            }
            notifyTrackChanged(null);
        } finally {
            attachLock.unlock();
        }
        if (oldCancel != null) {
            oldCancel.cancel();
        }
        closeQuietly(oldStream);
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
     * Opens and closes transport streams outside {@code attachLock} and {@code stateLock} so a
     * stalled native transport never blocks track switches or shutdown. State checks and track
     * notifications stay serialized under {@code attachLock} so stale drain cleanups cannot deliver
     * {@code null} after a newer attach.
     */
    private void attach(TrackInfo track) {
        long expectedEpoch;
        stateLock.lock();
        try {
            if (closed || linkedParticipant == null
                    || !linkedParticipant.identity().equals(track.participantIdentity())) {
                return;
            }
            if (currentTrack != null && currentTrack.trackId().equals(track.trackId())) {
                return;
            }
            expectedEpoch = trackEpoch;
        } finally {
            stateLock.unlock();
        }
        AudioStreamConfig config = streamConfig();
        AudioStreamPort newStream;
        try {
            newStream = transport.openAudioStream(track, config);
        } catch (Throwable failure) {
            LOGGER.warn("Failed to open audio track {}", track.trackId(), failure);
            notifyError(Exceptions.unwrap(failure));
            return;
        }
        AudioStreamPort oldStream;
        CancellationToken.Source oldCancel;
        long epoch;
        long generation;
        CancellationToken.Source streamCancel = CancellationToken.source();
        boolean installed = false;
        attachLock.lock();
        try {
            stateLock.lock();
            try {
                if (closed || linkedParticipant == null
                        || !linkedParticipant.identity().equals(track.participantIdentity())
                        || trackEpoch != expectedEpoch
                        || (currentTrack != null
                                && currentTrack.trackId().equals(track.trackId()))) {
                    oldStream = null;
                    oldCancel = null;
                    epoch = 0L;
                    generation = 0L;
                } else {
                    oldStream = currentStream;
                    oldCancel = currentStreamCancellation;
                    currentStream = newStream;
                    currentStreamCancellation = streamCancel;
                    currentTrack = track;
                    epoch = ++trackEpoch;
                    generation = ++streamGeneration;
                    installed = true;
                }
            } finally {
                stateLock.unlock();
            }
            if (installed) {
                notifyTrackChanged(track);
                CompletableFuture<Void> done = new CompletableFuture<>();
                Thread drainThread = Thread.ofVirtual()
                        .name("roomio-audio-input-" + track.participantIdentity()
                                + "-" + track.trackId())
                        .unstarted(() -> {
                            try {
                                drain(newStream, track, epoch, generation, streamCancel);
                            } finally {
                                removeDrain();
                                done.complete(null);
                            }
                        });
                drains.add(new DrainHandle(drainThread, done));
                drainThread.start();
            }
        } finally {
            attachLock.unlock();
        }
        if (!installed) {
            closeQuietly(newStream);
            return;
        }
        if (oldCancel != null) {
            oldCancel.cancel();
        }
        closeQuietly(oldStream);
    }

    private AudioStreamConfig streamConfig() {
        return new AudioStreamConfig(
                options.inputSampleRate(),
                options.inputChannels(),
                options.inputFrameSizeMs(),
                options.noiseCancellation());
    }

    /**
     * Drains one active track into the shared channel, recovering from transient poll faults via
     * bounded resubscription while preserving the red-line EOS tail-drain invariant.
     */
    private void drain(
            AudioStreamPort initialStream,
            TrackInfo track,
            long epoch,
            long initialGeneration,
            CancellationToken.Source streamCancel) {
        AudioStreamPort stream = initialStream;
        long generation = initialGeneration;
        int consecutiveFailures = 0;
        boolean streamClosed = false;
        CancellationToken.Registration parentReg = cancellation.onCancel(streamCancel::cancel);
        try {
            while (!closed && !streamCancel.isCancelled()) {
                Optional<AudioFrame> polled;
                try {
                    polled = stream.pollFrame(POLL_TIMEOUT);
                } catch (CancellationException stopped) {
                    break;
                } catch (Throwable failure) {
                    if (closed || streamCancel.isCancelled() || !isCurrent(stream, epoch, generation)) {
                        break;
                    }
                    Throwable cause = Exceptions.unwrap(failure);
                    LOGGER.warn("Audio stream polling failed for track {}", track.trackId(), cause);
                    notifyError(cause);
                    consecutiveFailures++;
                    if (consecutiveFailures >= MAX_STREAM_RECOVERY_ATTEMPTS) {
                        LOGGER.warn("Exceeded max resubscribe attempts ({}) for track {}",
                                MAX_STREAM_RECOVERY_ATTEMPTS, track.trackId());
                        break;
                    }
                    closeQuietly(stream);
                    streamClosed = true;
                    ReopenedStream reopened = reopenStream(
                            stream, track, epoch, generation, consecutiveFailures, streamCancel);
                    if (reopened == null) {
                        break;
                    }
                    stream = reopened.stream;
                    generation = reopened.generation;
                    consecutiveFailures = reopened.consecutiveFailures;
                    streamClosed = false;
                    continue;
                }
                if (polled.isPresent()) {
                    consecutiveFailures = 0;
                    if (!isCurrent(stream, epoch, generation)) {
                        continue;
                    }
                    AudioFrame frame = downmixIfRequired(polled.get());
                    try {
                        rawFrames.send(new EpochFrame(frame, epoch), streamCancel);
                    } catch (CancellationException cancelled) {
                        if (!closed && !streamCancel.isCancelled()) {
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
            parentReg.close();
            boolean notify = false;
            attachLock.lock();
            try {
                stateLock.lock();
                try {
                    if (currentStream == stream) {
                        currentStream = null;
                        currentStreamCancellation = null;
                        currentTrack = null;
                        streamGeneration++;
                        notify = true;
                    }
                } finally {
                    stateLock.unlock();
                }
                if (notify) {
                    notifyTrackChanged(null);
                }
            } finally {
                attachLock.unlock();
            }
            if (!streamClosed) {
                closeQuietly(stream);
            }
        }
    }

    /**
     * Retries transient {@code openAudioStream()} failures off-lock up to
     * {@link #MAX_STREAM_RECOVERY_ATTEMPTS}, re-verifying track epoch and stream generation before
     * installing a replacement and closing superseded streams outside locks.
     */
    private ReopenedStream reopenStream(
            AudioStreamPort failedStream,
            TrackInfo track,
            long epoch,
            long expectedGeneration,
            int failuresSoFar,
            CancellationToken.Source streamCancel) {
        int attempts = failuresSoFar;
        while (attempts < MAX_STREAM_RECOVERY_ATTEMPTS) {
            if (closed || streamCancel.isCancelled()) {
                return null;
            }
            stateLock.lock();
            try {
                if (!isCurrentTrackLocked(failedStream, track, epoch, expectedGeneration)) {
                    return null;
                }
            } finally {
                stateLock.unlock();
            }
            AudioStreamPort replacement;
            try {
                replacement = transport.openAudioStream(track, streamConfig());
            } catch (Throwable openFailure) {
                Throwable unwrapped = Exceptions.unwrap(openFailure);
                LOGGER.warn("Failed to resubscribe audio track {}", track.trackId(), unwrapped);
                notifyError(unwrapped);
                attempts++;
                if (attempts >= MAX_STREAM_RECOVERY_ATTEMPTS) {
                    LOGGER.warn("Exceeded max resubscribe attempts ({}) for track {}",
                            MAX_STREAM_RECOVERY_ATTEMPTS, track.trackId());
                    return null;
                }
                continue;
            }
            boolean installed = false;
            long newGeneration = 0L;
            stateLock.lock();
            try {
                if (isCurrentTrackLocked(failedStream, track, epoch, expectedGeneration)) {
                    currentStream = replacement;
                    newGeneration = ++streamGeneration;
                    installed = true;
                }
            } finally {
                stateLock.unlock();
            }
            if (!installed) {
                closeQuietly(replacement);
                return null;
            }
            return new ReopenedStream(replacement, newGeneration, attempts);
        }
        return null;
    }

    private boolean isCurrentTrackLocked(
            AudioStreamPort stream, TrackInfo track, long epoch, long expectedGeneration) {
        return !closed
                && currentStream == stream
                && trackEpoch == epoch
                && streamGeneration == expectedGeneration
                && currentTrack != null
                && currentTrack.trackId().equals(track.trackId())
                && linkedParticipant != null
                && linkedParticipant.identity().equals(track.participantIdentity());
    }

    private boolean isCurrent(AudioStreamPort stream, long epoch, long generation) {
        stateLock.lock();
        try {
            return !closed
                    && currentStream == stream
                    && trackEpoch == epoch
                    && streamGeneration == generation;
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

    private void notifyError(Throwable error) {
        for (Consumer<Throwable> listener : errorListeners) {
            try {
                listener.accept(error);
            } catch (Throwable failure) {
                LOGGER.warn("Audio error listener failed", failure);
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

    /** Consumer view that drops buffered frames belonging to superseded track epochs. */
    private final class EpochFilteredStream implements AsyncStream<AudioFrame> {
        @Override
        public Optional<AudioFrame> next() {
            while (true) {
                Optional<EpochFrame> item = rawFrames.next();
                if (item.isEmpty()) {
                    return Optional.empty();
                }
                if (item.get().trackEpoch() == trackEpoch) {
                    return Optional.of(item.get().frame());
                }
            }
        }

        @Override
        public Optional<AudioFrame> poll(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isNegative()) {
                throw new IllegalArgumentException("timeout must not be negative");
            }
            long deadline = System.nanoTime() + timeout.toNanos();
            while (true) {
                long remaining = Math.max(0L, deadline - System.nanoTime());
                Optional<EpochFrame> item = rawFrames.poll(Duration.ofNanos(remaining));
                if (item.isEmpty()) {
                    return Optional.empty();
                }
                if (item.get().trackEpoch() == trackEpoch) {
                    return Optional.of(item.get().frame());
                }
            }
        }

        @Override
        public boolean isEnded() {
            return rawFrames.isEnded();
        }

        @Override
        public void close() {
            rawFrames.close();
        }
    }

    private record EpochFrame(AudioFrame frame, long trackEpoch) {
    }

    private record ReopenedStream(
            AudioStreamPort stream, long generation, int consecutiveFailures) {
    }

    private record DrainHandle(Thread thread, CompletableFuture<Void> done) {
    }
}
