/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;

/**
 * Thin RTC boundary used by every RoomIO component. Default methods keep small fakes focused on
 * the behavior under test; production overrides every operation in LiveKitRoomTransport.
 */
public interface RoomTransport {
    default String localIdentity() {
        return "";
    }

    default boolean isConnected() {
        return true;
    }

    default Collection<ParticipantInfo> remoteParticipants() {
        return List.of();
    }

    default AutoCloseable onParticipantConnected(Consumer<ParticipantInfo> listener) {
        return () -> {
        };
    }

    default AutoCloseable onParticipantDisconnected(Consumer<ParticipantInfo> listener) {
        return () -> {
        };
    }

    default AutoCloseable onTrackSubscribed(TrackListener listener) {
        return () -> {
        };
    }

    default AutoCloseable onTrackUnsubscribed(TrackListener listener) {
        return () -> {
        };
    }

    default AutoCloseable onDisconnected(Runnable listener) {
        return () -> {
        };
    }

    default AudioStreamPort openAudioStream(TrackInfo track, AudioStreamConfig config) {
        throw new UnsupportedOperationException("Audio input is not configured");
    }

    default AudioSourcePort createAudioSource(
            int sampleRate, int numChannels, int queueSizeMs) {
        throw new UnsupportedOperationException("Audio output is not configured");
    }

    default CompletableFuture<PublicationPort> publishAudioTrack(
            AudioSourcePort source, String trackName) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Audio output is not configured"));
    }

    default ResamplerPort createResampler(
            int inputRate, int outputRate, int numChannels) {
        throw new UnsupportedOperationException("Resampling is not configured");
    }

    default CompletableFuture<Void> setAttributes(Map<String, String> attributes) {
        return CompletableFuture.completedFuture(null);
    }

    default CompletableFuture<TextWriterPort> streamText(
            String topic, TextStreamConfig config) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Text streaming is not configured"));
    }

    default CompletableFuture<Void> sendText(
            String text, String topic, TextStreamConfig config) {
        return CompletableFuture.failedFuture(
                new UnsupportedOperationException("Text sending is not configured"));
    }

    default void registerTextStreamHandler(String topic, TextStreamHandler handler) {
    }

    default void unregisterTextStreamHandler(String topic) {
    }

    /** Creates the production adapter without initializing any native resource itself. */
    static RoomTransport liveKit(Room room) {
        return new LiveKitRoomTransport(room);
    }

    /** Immutable remote-participant snapshot used by selection and chat filtering. */
    record ParticipantInfo(
            String identity, ParticipantKind kind, List<TrackInfo> tracks) {
        public ParticipantInfo {
            Objects.requireNonNull(identity, "identity");
            Objects.requireNonNull(kind, "kind");
            tracks = tracks == null ? List.of() : List.copyOf(tracks);
        }

        public ParticipantInfo(String identity, ParticipantKind kind) {
            this(identity, kind, List.of());
        }
    }

    /** Immutable subscribed-track metadata; native handles never cross the offline seam. */
    record TrackInfo(
            String trackId,
            String participantIdentity,
            TrackKind kind,
            TrackSource source,
            boolean subscribed) {
        public TrackInfo {
            Objects.requireNonNull(trackId, "trackId");
            Objects.requireNonNull(participantIdentity, "participantIdentity");
            Objects.requireNonNull(kind, "kind");
            Objects.requireNonNull(source, "source");
        }

        public TrackInfo(
                String trackId,
                String participantIdentity,
                TrackKind kind,
                TrackSource source) {
            this(trackId, participantIdentity, kind, source, true);
        }
    }

    /** Pure-Java audio stream configuration passed to the RTC adapter. */
    record AudioStreamConfig(
            int sampleRate, int numChannels, int frameSizeMs, boolean noiseCancellation) {
        public AudioStreamConfig {
            if (sampleRate <= 0 || numChannels <= 0 || frameSizeMs <= 0) {
                throw new IllegalArgumentException("Audio stream geometry must be positive");
            }
        }
    }

    /** Text stream header options without exposing RTC option types to fake transports. */
    record TextStreamConfig(Map<String, String> attributes, String senderIdentity) {
        public TextStreamConfig {
            attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
        }
    }

    @FunctionalInterface
    interface TrackListener {
        void onTrack(TrackInfo track, ParticipantInfo participant);
    }

    @FunctionalInterface
    interface TextStreamHandler {
        void onTextStream(TextReaderPort reader, String participantIdentity);
    }

    /** Minimal polling seam preserving the RTC EOS drain invariant. */
    interface AudioStreamPort extends AutoCloseable {
        Optional<AudioFrame> pollFrame(Duration timeout);

        boolean isEnded();

        @Override
        void close();
    }

    /** Native-source operations are invoked only by ParticipantAudioOutput's platform owner. */
    interface AudioSourcePort extends AutoCloseable {
        CompletableFuture<Void> captureFrame(AudioFrame frame);

        void clearQueue();

        double queuedDurationSeconds();

        CompletableFuture<Void> waitForPlayout();

        @Override
        void close();
    }

    /** A published local track and its independently cancellable subscription wait. */
    interface PublicationPort {
        String trackId();

        CompletableFuture<Void> waitForSubscription();

        CompletableFuture<Void> unpublish();
    }

    /** Resampler seam; fake transports can provide a pure-Java deterministic implementation. */
    interface ResamplerPort extends AutoCloseable {
        List<AudioFrame> push(AudioFrame frame);

        List<AudioFrame> flush();

        @Override
        void close();
    }

    /** Incremental text writer with final trailer attributes. */
    interface TextWriterPort extends AutoCloseable {
        CompletableFuture<Void> write(String delta);

        CompletableFuture<Void> closeAsync(String reason, Map<String, String> attributes);

        @Override
        default void close() {
            closeAsync("", Map.of());
        }
    }

    /** Incoming whole-text stream used by lk.chat. */
    interface TextReaderPort extends AutoCloseable {
        CompletableFuture<String> readAll();

        @Override
        void close();
    }
}
