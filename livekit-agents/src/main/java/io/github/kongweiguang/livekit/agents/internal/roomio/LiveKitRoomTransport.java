/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioSourcePort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioStreamConfig;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioStreamPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.ParticipantInfo;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.PublicationPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.ResamplerPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TextReaderPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TextStreamConfig;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TextStreamHandler;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TextWriterPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TrackInfo;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TrackListener;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrameEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioResampler;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import io.github.kongweiguang.livekit.rtc.audio.AudioStream;
import io.github.kongweiguang.livekit.rtc.audio.NoiseCancellationOptions;
import io.github.kongweiguang.livekit.rtc.data.SendTextOptions;
import io.github.kongweiguang.livekit.rtc.data.StreamTextOptions;
import io.github.kongweiguang.livekit.rtc.data.TextStreamReader;
import io.github.kongweiguang.livekit.rtc.data.TextStreamWriter;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/** Production-only RTC adapter; offline tests never instantiate this class. */
final class LiveKitRoomTransport implements RoomTransport {
    private final Room room;

    LiveKitRoomTransport(Room room) {
        this.room = Objects.requireNonNull(room, "room");
    }

    @Override
    public String localIdentity() {
        try {
            return room.localParticipant().identity();
        } catch (IllegalStateException disconnected) {
            return "";
        }
    }

    @Override
    public boolean isConnected() {
        return room.isConnected();
    }

    @Override
    public Collection<ParticipantInfo> remoteParticipants() {
        List<ParticipantInfo> participants = new ArrayList<>();
        for (RemoteParticipant participant : room.remoteParticipants().values()) {
            participants.add(participantInfo(participant));
        }
        return participants;
    }

    @Override
    public AutoCloseable onParticipantConnected(Consumer<ParticipantInfo> listener) {
        return room.onParticipantConnected(
                participant -> listener.accept(participantInfo(participant)));
    }

    @Override
    public AutoCloseable onParticipantDisconnected(Consumer<ParticipantInfo> listener) {
        return room.onParticipantDisconnected(
                participant -> listener.accept(participantInfo(participant)));
    }

    @Override
    public AutoCloseable onTrackSubscribed(TrackListener listener) {
        return room.onTrackSubscribed((track, publication, participant) ->
                listener.onTrack(
                        trackInfo(publication, participant), participantInfo(participant)));
    }

    @Override
    public AutoCloseable onTrackUnsubscribed(TrackListener listener) {
        return room.onTrackUnsubscribed((track, publication, participant) ->
                listener.onTrack(
                        trackInfo(publication, participant), participantInfo(participant)));
    }

    @Override
    public AutoCloseable onDisconnected(Runnable listener) {
        return room.onDisconnected(reason -> listener.run());
    }

    @Override
    public AudioStreamPort openAudioStream(TrackInfo track, AudioStreamConfig config) {
        RemoteParticipant participant = room.remoteParticipants().get(track.participantIdentity());
        if (participant == null) {
            throw new IllegalStateException("Participant is no longer connected");
        }
        RemoteTrackPublication publication = participant.trackPublications().get(track.trackId());
        RemoteTrack nativeTrack = publication == null ? null : publication.track();
        if (nativeTrack == null) {
            throw new IllegalStateException("Track is no longer subscribed: " + track.trackId());
        }
        AudioStream.Options.Builder builder = AudioStream.Options.builder()
                .sampleRate(config.sampleRate())
                .numChannels(config.numChannels())
                .frameSizeMs(config.frameSizeMs())
                .capacity(100);
        if (config.noiseCancellation()) {
            // The caller loads the selected plugin through RTC AudioFilter before startup.
            builder.noiseCancellation(NoiseCancellationOptions.of("bvc"));
        }
        return new LiveKitAudioStream(AudioStream.fromTrack(nativeTrack, builder.build()));
    }

    @Override
    public AudioSourcePort createAudioSource(int sampleRate, int numChannels, int queueSizeMs) {
        return new LiveKitAudioSource(new AudioSource(sampleRate, numChannels, queueSizeMs));
    }

    @Override
    public CompletableFuture<PublicationPort> publishAudioTrack(
            AudioSourcePort source, String trackName) {
        if (!(source instanceof LiveKitAudioSource liveKitSource)) {
            return CompletableFuture.failedFuture(
                    new IllegalArgumentException("Source belongs to another transport"));
        }
        try {
            LocalAudioTrack track = LocalAudioTrack.createAudioTrack(
                    trackName, liveKitSource.source);
            TrackPublishOptions publishOptions = TrackPublishOptions.builder()
                    .source(TrackSource.MICROPHONE)
                    .build();
            return room.localParticipant().publishTrack(track, publishOptions)
                    .thenApply(publication -> new LiveKitPublication(room, publication));
        } catch (Throwable failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    @Override
    public ResamplerPort createResampler(int inputRate, int outputRate, int numChannels) {
        return new LiveKitResampler(new AudioResampler(inputRate, outputRate, numChannels));
    }

    @Override
    public CompletableFuture<Void> setAttributes(Map<String, String> attributes) {
        return room.localParticipant().setAttributes(attributes);
    }

    @Override
    public CompletableFuture<TextWriterPort> streamText(String topic, TextStreamConfig config) {
        StreamTextOptions options = StreamTextOptions.builder()
                .attributes(config.attributes())
                .senderIdentity(emptyToNull(config.senderIdentity()))
                .build();
        return room.localParticipant().streamText(topic, options)
                .thenApply(LiveKitTextWriter::new);
    }

    @Override
    public CompletableFuture<Void> sendText(
            String text, String topic, TextStreamConfig config) {
        SendTextOptions options = SendTextOptions.builder()
                .attributes(config.attributes())
                .senderIdentity(emptyToNull(config.senderIdentity()))
                .build();
        return room.localParticipant().sendText(text, topic, options)
                .thenApply(ignored -> null);
    }

    @Override
    public void registerTextStreamHandler(String topic, TextStreamHandler handler) {
        room.registerTextStreamHandler(topic,
                (reader, identity) -> handler.onTextStream(
                        new LiveKitTextReader(reader), identity));
    }

    @Override
    public void unregisterTextStreamHandler(String topic) {
        room.unregisterTextStreamHandler(topic);
    }

    private static ParticipantInfo participantInfo(RemoteParticipant participant) {
        List<TrackInfo> tracks = new ArrayList<>();
        for (RemoteTrackPublication publication : participant.trackPublications().values()) {
            tracks.add(trackInfo(publication, participant));
        }
        return new ParticipantInfo(participant.identity(), participant.kind(), tracks);
    }

    private static TrackInfo trackInfo(
            RemoteTrackPublication publication, RemoteParticipant participant) {
        return new TrackInfo(
                publication.sid(),
                participant.identity(),
                publication.kind(),
                publication.source(),
                publication.track() != null);
    }

    private static String emptyToNull(String value) {
        return value == null || value.isBlank() ? null : value;
    }

    private record LiveKitAudioStream(AudioStream stream) implements AudioStreamPort {
        @Override
        public Optional<AudioFrame> pollFrame(Duration timeout) {
            return stream.pollFrame(timeout).map(AudioFrameEvent::frame);
        }

        @Override
        public boolean isEnded() {
            return stream.isEnded();
        }

        @Override
        public void close() {
            stream.close();
        }
    }

    private record LiveKitAudioSource(AudioSource source) implements AudioSourcePort {
        @Override
        public CompletableFuture<Void> captureFrame(AudioFrame frame) {
            return source.captureFrame(frame);
        }

        @Override
        public void clearQueue() {
            source.clearQueue();
        }

        @Override
        public double queuedDurationSeconds() {
            return source.queuedDurationSeconds();
        }

        @Override
        public CompletableFuture<Void> waitForPlayout() {
            return source.waitForPlayout();
        }

        @Override
        public void close() {
            source.close();
        }
    }

    private record LiveKitPublication(Room room, LocalTrackPublication publication)
            implements PublicationPort {
        @Override
        public String trackId() {
            return publication.sid();
        }

        @Override
        public CompletableFuture<Void> waitForSubscription() {
            return publication.waitForSubscription();
        }

        @Override
        public CompletableFuture<Void> unpublish() {
            return room.localParticipant().unpublishTrack(trackId());
        }
    }

    private record LiveKitResampler(AudioResampler resampler) implements ResamplerPort {
        @Override
        public List<AudioFrame> push(AudioFrame frame) {
            return resampler.push(frame);
        }

        @Override
        public List<AudioFrame> flush() {
            return resampler.flush();
        }

        @Override
        public void close() {
            resampler.close();
        }
    }

    private record LiveKitTextWriter(TextStreamWriter writer) implements TextWriterPort {
        @Override
        public CompletableFuture<Void> write(String delta) {
            return writer.write(delta);
        }

        @Override
        public CompletableFuture<Void> closeAsync(
                String reason, Map<String, String> attributes) {
            return writer.closeAsync(reason, attributes);
        }
    }

    private record LiveKitTextReader(TextStreamReader reader) implements TextReaderPort {
        @Override
        public CompletableFuture<String> readAll() {
            return reader.readAll();
        }

        @Override
        public void close() {
            reader.close();
        }
    }
}
