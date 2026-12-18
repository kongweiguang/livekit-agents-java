/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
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
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Owns the Direct Room side of one agent session without owning the caller's {@link Room}.
 *
 * <p>All RTC access crosses {@link RoomTransport}. Besides keeping native calls behind one thin
 * adapter, this lets participant selection, hot-swap, wire attributes, chat, and teardown run as
 * deterministic offline tests with no native library loaded. Closing this object removes only its
 * own listeners, handlers, streams, publications, and writers.
 */
public final class RoomIO implements AutoCloseable {
    private final RoomTransport transport;
    private final RoomOptions options;
    private final SessionHooks hooks;
    private final ParticipantAudioInput input;
    private final ParticipantAudioOutput output;
    private final TranscriptPublisher agentTranscription;
    private final TranscriptPublisher userTranscription;
    private final TextOutput agentTextOutput;
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final Set<TextReaderPort> pendingReaders = ConcurrentHashMap.newKeySet();
    private final ReentrantLock stateLock = new ReentrantLock();

    private volatile AutoCloseable disconnectRegistration;
    private volatile CancellationToken.Registration eventRegistration;
    private volatile boolean chatRegistered;
    private CompletableFuture<Void> stateTail = CompletableFuture.completedFuture(null);
    private long stateGeneration;

    /** Creates the production RTC transport and adapts the supplied session's public hooks. */
    public RoomIO(AgentSession session, Room room, RoomOptions options) {
        this(session, room, options, null);
    }

    /** Creates production RoomIO with an explicit session error-reporting callback. */
    public RoomIO(
            AgentSession session,
            Room room,
            RoomOptions options,
            Consumer<Throwable> errorReporter) {
        this(RoomTransport.liveKit(room), options,
                new AgentSessionHooks(session, errorReporter));
    }

    /** Creates an offline-testable RoomIO over an explicit transport and session hook seam. */
    public RoomIO(RoomTransport transport, RoomOptions options, SessionHooks hooks) {
        this.transport = Objects.requireNonNull(transport, "transport");
        this.options = Objects.requireNonNull(options, "options");
        this.hooks = Objects.requireNonNull(hooks, "hooks");
        this.input = new ParticipantAudioInput(transport, options);
        this.output = new ParticipantAudioOutput(transport, options);
        String localIdentity = transport.localIdentity();
        this.agentTranscription = options.transcriptionEnabled()
                ? new TranscriptPublisher(transport, localIdentity, null, true)
                : null;
        this.userTranscription = options.transcriptionEnabled()
                ? new TranscriptPublisher(transport, localIdentity, null, false)
                : null;
        this.agentTextOutput = agentTranscription == null ? null : new TextOutput() {
            @Override
            public CompletableFuture<Void> sendText(String text) {
                return output.trackId().thenCompose(trackId -> {
                    agentTranscription.setTrackId(trackId);
                    return agentTranscription.sendText(text);
                });
            }

            @Override
            public CompletableFuture<Void> sendTranscription(
                    String text, boolean finalTranscript) {
                return output.trackId().thenCompose(trackId -> {
                    agentTranscription.setTrackId(trackId);
                    return agentTranscription.sendTranscription(text, finalTranscript);
                });
            }

            @Override
            public CompletableFuture<Void> startSegment() {
                return output.trackId().thenCompose(trackId -> {
                    agentTranscription.setTrackId(trackId);
                    return agentTranscription.startSegment();
                });
            }

            @Override
            public void close() {
                agentTranscription.close();
            }
        };
        this.input.onTrackChanged(this::onInputTrackChanged);
        this.input.onParticipantLinked(this::onParticipantLinked);
        this.input.onParticipantDisconnected(this::onLinkedParticipantDisconnected);
    }

    /**
     * Starts listeners and asynchronous output publication. Subscription is deliberately not a
     * startup barrier: a room with no subscriber must still allow session startup and close.
     */
    public CompletableFuture<Void> start() {
        if (closed.get()) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("RoomIO is closed"));
        }
        if (!started.compareAndSet(false, true)) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("RoomIO is already started"));
        }
        try {
            input.start();
            disconnectRegistration = transport.onDisconnected(this::onRoomDisconnected);
            eventRegistration = hooks.onEvent(this::onSessionEvent);
            if (options.textInputEnabled()) {
                transport.registerTextStreamHandler(LiveKitWire.TOPIC_CHAT, this::onChatText);
                chatRegistered = true;
            }
            output.start().whenComplete((ignored, failure) -> {
                if (failure != null && !closed.get()) {
                    hooks.reportError(unwrap(failure));
                }
            });
            updateAgentState(hooks.state());
            return CompletableFuture.completedFuture(null);
        } catch (Throwable failure) {
            close();
            return CompletableFuture.failedFuture(failure);
        }
    }

    public ParticipantAudioInput audioInput() {
        return input;
    }

    public ParticipantAudioOutput audioOutput() {
        return output;
    }

    /**
     * Returns agent text output that awaits publication track attribution, or {@code null} when
     * transcription is disabled. It waits for publication, never for a remote subscriber.
     */
    public TextOutput textOutput() {
        return agentTextOutput;
    }

    public Optional<ParticipantInfo> linkedParticipant() {
        return input.linkedParticipant();
    }

    /** Idempotently releases RoomIO-owned resources; the caller's Room is never closed. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        closeQuietly(eventRegistration);
        eventRegistration = null;
        closeQuietly(disconnectRegistration);
        disconnectRegistration = null;
        if (chatRegistered) {
            chatRegistered = false;
            try {
                transport.unregisterTextStreamHandler(LiveKitWire.TOPIC_CHAT);
            } catch (Throwable failure) {
                hooks.reportError(failure);
            }
        }
        for (TextReaderPort reader : pendingReaders) {
            closeQuietly(reader);
        }
        pendingReaders.clear();
        closeQuietly(input);
        closeQuietly(agentTranscription);
        closeQuietly(userTranscription);
        closeQuietly(output);
    }

    /** Maps public session state to the four states understood by LiveKit frontends. */
    static String wireState(AgentState state) {
        return switch (state) {
            case INITIALIZING -> LiveKitWire.AGENT_STATE_INITIALIZING;
            case IDLE, LISTENING -> LiveKitWire.AGENT_STATE_LISTENING;
            case THINKING -> LiveKitWire.AGENT_STATE_THINKING;
            case SPEAKING -> LiveKitWire.AGENT_STATE_SPEAKING;
            case CLOSED -> null;
        };
    }

    private void onSessionEvent(SessionEvent event) {
        if (closed.get()) {
            return;
        }
        if (event instanceof SessionEvent.AgentStateChanged changed) {
            updateAgentState(changed.state());
        } else if (event instanceof SessionEvent.UserInputTranscribed transcribed
                && userTranscription != null) {
            publish(userTranscription.sendTranscription(
                    transcribed.text(), transcribed.finalTranscript()));
        } else if (event instanceof SessionEvent.ConversationItemAdded added
                && added.item() instanceof ChatMessage message
                && message.role() == ChatRole.USER
                && userTranscription != null) {
            // A committed user message is the explicit boundary between speech-to-text segments.
            userTranscription.startSegment();
        }
    }

    /** Serializes attribute writes and isolates disconnect failures from the session event lane. */
    private void updateAgentState(AgentState state) {
        String wireState = wireState(state);
        if (wireState == null || closed.get()) {
            return;
        }
        stateLock.lock();
        try {
            long generation = ++stateGeneration;
            stateTail = stateTail.handle((ignored, previousFailure) -> null)
                    .thenRun(() -> {
                        if (closed.get() || generation != stateGeneration
                                || !transport.isConnected()) {
                            return;
                        }
                        try {
                            transport.setAttributes(Map.of(
                                    LiveKitWire.ATTRIBUTE_AGENT_STATE, wireState))
                                    .whenComplete((ignored, failure) -> {
                                        if (failure != null && !closed.get()
                                                && transport.isConnected()) {
                                            hooks.reportError(unwrap(failure));
                                        }
                                    });
                        } catch (Throwable failure) {
                            if (!closed.get() && transport.isConnected()) {
                                hooks.reportError(failure);
                            }
                        }
                    });
        } finally {
            stateLock.unlock();
        }
    }

    private void onParticipantLinked(ParticipantInfo participant) {
        if (userTranscription != null) {
            userTranscription.setSenderIdentity(participant.identity());
            userTranscription.startSegment();
        }
    }

    private void onInputTrackChanged(TrackInfo track) {
        if (userTranscription != null) {
            userTranscription.setTrackId(track == null ? null : track.trackId());
            if (track != null) {
                userTranscription.setSenderIdentity(track.participantIdentity());
            }
        }
    }

    private void onLinkedParticipantDisconnected(ParticipantInfo participant) {
        if (userTranscription != null) {
            userTranscription.startSegment();
        }
        if (options.closeOnDisconnect() && !closed.get()) {
            hooks.closeSession();
        }
    }

    private void onRoomDisconnected() {
        if (options.closeOnDisconnect() && !closed.get()) {
            hooks.closeSession();
        }
    }

    /** Reads one chat stream off the room callback lane and folds it into the session reply path. */
    private void onChatText(TextReaderPort reader, String participantIdentity) {
        if (closed.get()) {
            closeQuietly(reader);
            return;
        }
        String expected = input.linkedParticipant()
                .map(ParticipantInfo::identity)
                .orElse(options.participantIdentity().orElse(null));
        if (expected != null && !expected.equals(participantIdentity)) {
            closeQuietly(reader);
            return;
        }
        pendingReaders.add(reader);
        try {
            reader.readAll().whenComplete((text, failure) -> {
                pendingReaders.remove(reader);
                closeQuietly(reader);
                if (failure != null) {
                    if (!closed.get()) {
                        hooks.reportError(unwrap(failure));
                    }
                } else if (!closed.get() && text != null && !text.isBlank()) {
                    try {
                        hooks.generateReply(text);
                    } catch (Throwable replyFailure) {
                        hooks.reportError(replyFailure);
                    }
                }
            });
        } catch (Throwable failure) {
            pendingReaders.remove(reader);
            closeQuietly(reader);
            hooks.reportError(failure);
        }
    }

    private void publish(CompletableFuture<Void> future) {
        future.whenComplete((ignored, failure) -> {
            if (failure != null && !closed.get()) {
                hooks.reportError(unwrap(failure));
            }
        });
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof java.util.concurrent.CompletionException
                || current instanceof java.util.concurrent.ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable ignored) {
            // Teardown is best-effort and every owned resource is attempted independently.
        }
    }

    /** Session-facing callbacks kept separate from RTC so offline tests need no real session. */
    public interface SessionHooks {
        CancellationToken.Registration onEvent(Consumer<SessionEvent> listener);

        void generateReply(String text);

        void closeSession();

        AgentState state();

        default void reportError(Throwable failure) {
        }
    }

    /** Immutable remote-participant snapshot used by selection and chat filtering. */
    public record ParticipantInfo(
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
    public record TrackInfo(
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
    public record AudioStreamConfig(
            int sampleRate, int numChannels, int frameSizeMs, boolean noiseCancellation) {
        public AudioStreamConfig {
            if (sampleRate <= 0 || numChannels <= 0 || frameSizeMs <= 0) {
                throw new IllegalArgumentException("Audio stream geometry must be positive");
            }
        }
    }

    /** Text stream header options without exposing RTC option types to fake transports. */
    public record TextStreamConfig(Map<String, String> attributes, String senderIdentity) {
        public TextStreamConfig {
            attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
        }
    }

    @FunctionalInterface
    public interface TrackListener {
        void onTrack(TrackInfo track, ParticipantInfo participant);
    }

    @FunctionalInterface
    public interface TextStreamHandler {
        void onTextStream(TextReaderPort reader, String participantIdentity);
    }

    /** Minimal polling seam preserving the RTC EOS drain invariant. */
    public interface AudioStreamPort extends AutoCloseable {
        Optional<AudioFrame> pollFrame(Duration timeout);

        boolean isEnded();

        @Override
        void close();
    }

    /** Native-source operations are invoked only by ParticipantAudioOutput's platform owner. */
    public interface AudioSourcePort extends AutoCloseable {
        CompletableFuture<Void> captureFrame(AudioFrame frame);

        void clearQueue();

        double queuedDurationSeconds();

        CompletableFuture<Void> waitForPlayout();

        @Override
        void close();
    }

    /** A published local track and its independently cancellable subscription wait. */
    public interface PublicationPort {
        String trackId();

        CompletableFuture<Void> waitForSubscription();

        CompletableFuture<Void> unpublish();
    }

    /** Resampler seam; fake transports can provide a pure-Java deterministic implementation. */
    public interface ResamplerPort extends AutoCloseable {
        List<AudioFrame> push(AudioFrame frame);

        List<AudioFrame> flush();

        @Override
        void close();
    }

    /** Incremental text writer with final trailer attributes. */
    public interface TextWriterPort extends AutoCloseable {
        CompletableFuture<Void> write(String delta);

        CompletableFuture<Void> closeAsync(String reason, Map<String, String> attributes);

        @Override
        default void close() {
            closeAsync("", Map.of());
        }
    }

    /** Incoming whole-text stream used by lk.chat. */
    public interface TextReaderPort extends AutoCloseable {
        CompletableFuture<String> readAll();

        @Override
        void close();
    }

    /**
     * Thin RTC boundary used by every RoomIO component. Default methods keep small fakes focused
     * on the behavior under test; production overrides every operation in LiveKitRoomTransport.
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
    }

    /** Adapts session callbacks without exposing internal types on AgentSession's public API. */
    private static final class AgentSessionHooks implements SessionHooks {
        private final AgentSession session;
        private final Consumer<Throwable> errorReporter;

        private AgentSessionHooks(
                AgentSession session, Consumer<Throwable> errorReporter) {
            this.session = Objects.requireNonNull(session, "session");
            this.errorReporter = errorReporter;
        }

        @Override
        public CancellationToken.Registration onEvent(Consumer<SessionEvent> listener) {
            return session.onEvent(listener);
        }

        @Override
        public void generateReply(String text) {
            session.generateReply(text);
        }

        @Override
        public void closeSession() {
            session.close();
        }

        @Override
        public AgentState state() {
            return session.state();
        }

        @Override
        public void reportError(Throwable failure) {
            if (errorReporter != null) {
                errorReporter.accept(failure);
            }
        }
    }

    /** Production-only RTC adapter; offline tests never instantiate this class. */
    private static final class LiveKitRoomTransport implements RoomTransport {
        private final Room room;

        private LiveKitRoomTransport(Room room) {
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
            return room.onParticipantConnected(participant -> listener.accept(participantInfo(participant)));
        }

        @Override
        public AutoCloseable onParticipantDisconnected(Consumer<ParticipantInfo> listener) {
            return room.onParticipantDisconnected(
                    participant -> listener.accept(participantInfo(participant)));
        }

        @Override
        public AutoCloseable onTrackSubscribed(TrackListener listener) {
            return room.onTrackSubscribed((track, publication, participant) ->
                    listener.onTrack(trackInfo(publication, participant), participantInfo(participant)));
        }

        @Override
        public AutoCloseable onTrackUnsubscribed(TrackListener listener) {
            return room.onTrackUnsubscribed((track, publication, participant) ->
                    listener.onTrack(trackInfo(publication, participant), participantInfo(participant)));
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
        public AudioSourcePort createAudioSource(
                int sampleRate, int numChannels, int queueSizeMs) {
            return new LiveKitAudioSource(
                    new AudioSource(sampleRate, numChannels, queueSizeMs));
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
        public ResamplerPort createResampler(
                int inputRate, int outputRate, int numChannels) {
            return new LiveKitResampler(
                    new AudioResampler(inputRate, outputRate, numChannels));
        }

        @Override
        public CompletableFuture<Void> setAttributes(Map<String, String> attributes) {
            return room.localParticipant().setAttributes(attributes);
        }

        @Override
        public CompletableFuture<TextWriterPort> streamText(
                String topic, TextStreamConfig config) {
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
            return room.localParticipant().sendText(text, topic, options).thenApply(ignored -> null);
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
