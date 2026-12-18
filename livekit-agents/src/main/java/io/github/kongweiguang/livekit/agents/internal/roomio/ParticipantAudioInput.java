/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.AudioStreamConfig;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.AudioStreamPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.ParticipantInfo;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.RoomTransport;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.TrackInfo;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Links one remote participant and seamlessly moves its audio tracks into one bounded channel. */
public final class ParticipantAudioInput implements AudioInput {
    private static final Logger LOGGER = LoggerFactory.getLogger(ParticipantAudioInput.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(20);
    private static final int CHANNEL_CAPACITY = 100;
    private static final String LEGACY_DEFAULT_IDENTITY = "agent";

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
        synchronized (this) {
            if (started) {
                return;
            }
            started = true;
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
     * Stops production and closes the shared channel exactly once. Track swaps never call this
     * method and therefore never terminate the consumer's frame stream.
     */
    @Override
    public void close() {
        attachLock.lock();
        AudioStreamPort oldStream;
        try {
            stateLock.lock();
            try {
                if (closed) {
                    return;
                }
                closed = true;
                streamGeneration++;
                oldStream = currentStream;
                currentStream = null;
                currentTrack = null;
                linkedParticipant = null;
            } finally {
                stateLock.unlock();
            }
        } finally {
            attachLock.unlock();
        }
        cancellation.cancel();
        for (AutoCloseable registration : registrations) {
            closeQuietly(registration);
        }
        registrations.clear();
        closeQuietly(oldStream);
        notifyTrackChanged(null);
        frames.complete();
    }

    /**
     * Returns the explicit identity, or empty for automatic selection.
     *
     * <p>The frozen Phase 0 public RoomOptions uses non-null {@code "agent"} as its default
     * identity. That sentinel is interpreted as "not specified" here so the public defaults can
     * retain binary compatibility while Direct Room gains the required auto-link behavior.
     */
    static Optional<String> explicitParticipantIdentity(RoomOptions options) {
        String identity = options.participantIdentity();
        if (identity == null || identity.isBlank() || LEGACY_DEFAULT_IDENTITY.equals(identity)) {
            return Optional.empty();
        }
        return Optional.of(identity);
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
        attachLock.lock();
        AudioStreamPort oldStream;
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
        } finally {
            attachLock.unlock();
        }
        closeQuietly(oldStream);
        notifyTrackChanged(null);
        attachFirstAvailable(participant);
    }

    private void onParticipantDisconnected(ParticipantInfo participant) {
        attachLock.lock();
        AudioStreamPort oldStream;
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
        } finally {
            attachLock.unlock();
        }
        closeQuietly(oldStream);
        notifyTrackChanged(null);
        for (Consumer<ParticipantInfo> listener : disconnectListeners) {
            try {
                listener.accept(participant);
            } catch (Throwable failure) {
                LOGGER.warn("Participant disconnect listener failed", failure);
            }
        }
        if (!closed) {
            for (ParticipantInfo candidate : transport.remoteParticipants()) {
                if (!candidate.identity().equals(participant.identity()) && linkIfAccepted(candidate)) {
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

    private boolean isAccepted(ParticipantInfo participant) {
        Optional<String> explicit = explicitParticipantIdentity(options);
        if (explicit.isPresent() && !explicit.get().equals(participant.identity())) {
            return false;
        }
        Set<ParticipantKind> acceptedKinds = acceptedKinds(options);
        return acceptedKinds.contains(participant.kind());
    }

    /** The all-kinds Phase 0 default means the SDK default, which excludes agents and egress. */
    private static Set<ParticipantKind> acceptedKinds(RoomOptions options) {
        Set<ParticipantKind> configured = options.participantKinds();
        if (configured.containsAll(EnumSet.allOf(ParticipantKind.class))) {
            EnumSet<ParticipantKind> defaults = EnumSet.allOf(ParticipantKind.class);
            defaults.remove(ParticipantKind.AGENT);
            defaults.remove(ParticipantKind.EGRESS);
            return defaults;
        }
        return configured;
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

    /** Opens and installs a replacement while serializing swaps against unsubscribe and close. */
    private void attach(TrackInfo track) {
        attachLock.lock();
        AudioStreamPort oldStream;
        AudioStreamPort newStream;
        long generation;
        try {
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
            try {
                newStream = transport.openAudioStream(track, config);
            } catch (Throwable failure) {
                LOGGER.warn("Failed to open audio track {}", track.trackId(), failure);
                return;
            }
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
        } finally {
            attachLock.unlock();
        }
        closeQuietly(oldStream);
        notifyTrackChanged(track);
        Thread.ofVirtual()
                .name("roomio-audio-input-" + track.participantIdentity() + "-" + track.trackId())
                .start(() -> drain(newStream, generation));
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

    /** Averages interleaved channels with truncation toward zero, matching the Python downmix. */
    private AudioFrame downmixIfRequired(AudioFrame frame) {
        if (options.inputChannels() != 1 || frame.numChannels() == 1) {
            return frame;
        }
        short[] interleaved = frame.pcm16();
        int channels = frame.numChannels();
        short[] mono = new short[frame.samplesPerChannel()];
        for (int sample = 0; sample < mono.length; sample++) {
            int sum = 0;
            int offset = sample * channels;
            for (int channel = 0; channel < channels; channel++) {
                sum += interleaved[offset + channel];
            }
            mono[sample] = (short) (sum / channels);
        }
        return AudioFrame.fromPcm16(mono, frame.sampleRate(), 1)
                .withUserData(frame.userData());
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
}
