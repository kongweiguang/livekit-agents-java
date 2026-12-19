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
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.ParticipantInfo;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TextReaderPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TrackInfo;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import io.github.kongweiguang.livekit.rtc.Room;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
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
    private final TranscriptOutputTail agentOutputTail;
    private final TextOutput agentTextOutput;
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final ReentrantLock readersLock = new ReentrantLock();
    private final Set<TextReaderPort> pendingReaders = new HashSet<>();
    private final ReentrantLock chatLock = new ReentrantLock();
    private final Map<String, ParticipantChatQueue> chatQueues = new HashMap<>();
    private final AtomicLong participantEpoch = new AtomicLong();
    private final ReentrantLock stateLock = new ReentrantLock();
    private volatile AutoCloseable disconnectRegistration;
    private volatile CancellationToken.Registration eventRegistration;
    private volatile boolean chatRegistered;
    private volatile String localIdentity;
    private CompletableFuture<Void> stateTail = CompletableFuture.completedFuture(null);
    private volatile long stateGeneration;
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
        this.localIdentity = nonBlank(transport.localIdentity());
        this.agentTranscription = options.transcriptionEnabled()
                ? new TranscriptPublisher(transport, localIdentity, null, true)
                : null;
        this.userTranscription = options.transcriptionEnabled()
                ? new TranscriptPublisher(transport, localIdentity, null, false)
                : null;
        TextOutput rawAgentTextOutput = agentTranscription == null ? null : new TextOutput() {
            @Override public CompletableFuture<Void> sendText(String text) {
                return withAgentTrack(id -> agentTranscription.sendText(text));
            }
            @Override public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
                return withAgentTrack(id -> agentTranscription.sendTranscription(text, finalTranscript));
            }
            @Override public CompletableFuture<Void> startSegment() {
                return withAgentTrack(id -> agentTranscription.startSegment());
            }
            @Override public CompletableFuture<Void> flush() {
                return withAgentTrack(id -> agentTranscription.flush());
            }
            @Override public void close() { agentTranscription.close(); }
        };
        this.agentOutputTail = rawAgentTextOutput == null
                ? null
                : new TranscriptOutputTail(
                        rawAgentTextOutput,
                        TranscriptOutputTail.DEFAULT_AWAIT_TIMEOUT,
                        hooks::reportError);
        this.agentTextOutput = agentOutputTail == null ? null : new TextOutput() {
            @Override public CompletableFuture<Void> sendText(String text) {
                return agentOutputTail.sendText(text);
            }
            @Override public CompletableFuture<Void> captureText(String text) {
                return agentOutputTail.captureText(text);
            }
            @Override public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
                return agentOutputTail.sendTranscription(text, finalTranscript);
            }
            @Override public CompletableFuture<Void> startSegment() {
                return agentOutputTail.startSegment();
            }
            @Override public CompletableFuture<Void> flush() {
                return agentOutputTail.flush();
            }
            @Override public void close() {
                agentOutputTail.closeAsync();
            }
        };
        this.input.onTrackChanged(this::onInputTrackChanged);
        this.input.onParticipantLinked(this::onParticipantLinked);
        this.input.onParticipantDisconnected(this::onLinkedParticipantDisconnected);
        this.input.onError(hooks::reportError);
    }
    /** Starts listeners and output publication without waiting for a remote subscriber. */
    public CompletableFuture<Void> start() {
        if (closed.get()) return CompletableFuture.failedFuture(new IllegalStateException("RoomIO is closed"));
        if (!started.compareAndSet(false, true)) {
            return CompletableFuture.failedFuture(new IllegalStateException("RoomIO is already started"));
        }
        try {
            refreshLocalIdentity();
            input.start();
            disconnectRegistration = transport.onDisconnected(this::onRoomDisconnected);
            eventRegistration = hooks.onEvent(this::onSessionEvent);
            if (options.textInputEnabled()) {
                transport.registerTextStreamHandler(LiveKitWire.TOPIC_CHAT, this::onChatText);
                chatRegistered = true;
            }
            output.start().whenComplete((ignored, failure) -> {
                if (failure != null && !closed.get()) hooks.reportError(Exceptions.unwrap(failure));
            });
            updateAgentState(hooks.state());
            return CompletableFuture.completedFuture(null);
        } catch (Throwable failure) { close(); return CompletableFuture.failedFuture(failure); }
    }
    /** Awaits publication track attribution, never a remote subscriber; null if disabled. */
    public TextOutput textOutput() { return agentTextOutput; }
    /** Returns whether RoomOptions requests playhead-synchronized agent captions. */
    public boolean syncTranscription() { return options.syncTranscription(); }
    /**
     * Builds a {@link TranscriptSynchronizer} wired to this RoomIO's {@code syncTranscription}
     * setting so unsynchronized captions emit immediately while playhead truncation stays active.
     */
    public TranscriptSynchronizer createTranscriptSynchronizer(Consumer<Throwable> errorReporter) {
        return new TranscriptSynchronizer(
                agentTextOutput,
                TranscriptOutputTail.DEFAULT_AWAIT_TIMEOUT,
                errorReporter != null ? errorReporter : hooks::reportError,
                options.syncTranscription());
    }
    public ParticipantAudioInput audioInput() { return input; }
    public ParticipantAudioOutput audioOutput() { return output; }
    public Optional<ParticipantInfo> linkedParticipant() { return input.linkedParticipant(); }
    private CompletableFuture<Void> withAgentTrack(java.util.function.Function<String, CompletableFuture<Void>> send) {
        refreshLocalIdentity();
        return output.trackId().thenCompose(trackId -> { agentTranscription.setTrackId(trackId); return send.apply(trackId); });
    }
    /** Idempotently releases RoomIO-owned resources; the caller's Room is never closed. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        participantEpoch.incrementAndGet();
        closeQuietly(eventRegistration); eventRegistration = null;
        closeQuietly(disconnectRegistration); disconnectRegistration = null;
        if (chatRegistered) {
            chatRegistered = false;
            try { transport.unregisterTextStreamHandler(LiveKitWire.TOPIC_CHAT); }
            catch (Throwable failure) { hooks.reportError(failure); }
        }
        List<TextReaderPort> readers;
        readersLock.lock();
        try { readers = new ArrayList<>(pendingReaders); pendingReaders.clear(); }
        finally { readersLock.unlock(); }
        for (TextReaderPort reader : readers) closeQuietly(reader);
        chatLock.lock();
        try { chatQueues.clear(); }
        finally { chatLock.unlock(); }
        closeQuietly(input); closeQuietly(agentTranscription);
        closeQuietly(userTranscription); closeQuietly(output);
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
        if (closed.get()) return;
        if (event instanceof SessionEvent.AgentStateChanged changed) updateAgentState(changed.state());
        else if (event instanceof SessionEvent.UserInputTranscribed transcribed && userTranscription != null) {
            refreshLocalIdentity();
            publish(userTranscription.sendTranscription(transcribed.text(), transcribed.finalTranscript()));
        } else if (event instanceof SessionEvent.ConversationItemAdded added
                && added.item() instanceof ChatMessage message && message.role() == ChatRole.USER
                && userTranscription != null) {
            // A committed user message is the explicit boundary between speech-to-text segments.
            userTranscription.startSegment();
        }
    }
    /** Serializes attribute writes and awaits each RPC before starting the next state update. */
    private void updateAgentState(AgentState state) {
        String wireState = wireState(state);
        if (wireState == null || closed.get()) return;
        stateLock.lock();
        try {
            long generation = ++stateGeneration;
            stateTail = stateTail.handle((ignored, previousFailure) -> null).thenCompose(ignored -> {
                if (closed.get() || generation != stateGeneration || !transport.isConnected()) {
                    return CompletableFuture.completedFuture(null);
                }
                try {
                    CompletableFuture<Void> sent = transport.setAttributes(Map.of(LiveKitWire.ATTRIBUTE_AGENT_STATE, wireState));
                    if (sent == null) return CompletableFuture.completedFuture(null);
                    return sent.handle((ignoredResult, failure) -> {
                        if (failure != null && !closed.get() && transport.isConnected()) hooks.reportError(Exceptions.unwrap(failure));
                        return null;
                    });
                } catch (Throwable failure) {
                    if (!closed.get() && transport.isConnected()) hooks.reportError(failure);
                    return CompletableFuture.completedFuture(null);
                }
            });
        } finally { stateLock.unlock(); }
    }
    private void onParticipantLinked(ParticipantInfo participant) {
        participantEpoch.incrementAndGet();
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
        participantEpoch.incrementAndGet();
        if (userTranscription != null) {
            userTranscription.startSegment();
            userTranscription.setTrackId(null);
            userTranscription.setSenderIdentity(null);
        }
        closeSessionAsync();
    }
    private void onRoomDisconnected() {
        closeSessionAsync();
    }
    private void closeSessionAsync() {
        if (!options.closeOnDisconnect() || closed.get()) {
            return;
        }
        Thread.ofVirtual().name("roomio-close-session").start(() -> {
            try {
                hooks.closeSession();
            } catch (Throwable failure) {
                hooks.reportError(failure);
            }
        });
    }
    /**
     * Reads one chat stream off the room callback lane, assigns a per-participant monotonic
     * sequence, and serializes session submission after re-verifying participant epoch.
     */
    private void onChatText(TextReaderPort reader, String participantIdentity) {
        long expectedEpoch = participantEpoch.get();
        if (closed.get() || !isAllowedChatSender(participantIdentity)) {
            closeQuietly(reader);
            return;
        }
        boolean accepted;
        readersLock.lock();
        try {
            accepted = !closed.get();
            if (accepted) {
                pendingReaders.add(reader);
            }
        } finally {
            readersLock.unlock();
        }
        if (!accepted) {
            closeQuietly(reader);
            return;
        }
        ParticipantChatQueue queue;
        ChatEntry entry;
        chatLock.lock();
        try {
            queue = chatQueues.computeIfAbsent(participantIdentity, ignored -> new ParticipantChatQueue());
            long seq = queue.nextSequence++;
            entry = new ChatEntry(seq, expectedEpoch, participantIdentity);
            queue.entries.put(seq, entry);
        } finally {
            chatLock.unlock();
        }
        try {
            CompletableFuture<String> read = Objects.requireNonNull(
                    reader.readAll(), "chat readAll future");
            read.whenComplete((text, failure) -> {
                readersLock.lock();
                try {
                    pendingReaders.remove(reader);
                } finally {
                    readersLock.unlock();
                }
                closeQuietly(reader);
                boolean startDrain = false;
                chatLock.lock();
                try {
                    entry.completed = true;
                    entry.text = text;
                    entry.failure = failure;
                    if (!closed.get() && !queue.dispatching) {
                        ChatEntry head = queue.entries.get(queue.nextExpectedSeq);
                        if (head != null && head.completed) {
                            queue.dispatching = true;
                            startDrain = true;
                        }
                    }
                } finally {
                    chatLock.unlock();
                }
                if (startDrain) {
                    Thread.ofVirtual()
                            .name("roomio-chat-reply-" + participantIdentity)
                            .start(() -> drainParticipantChat(queue));
                }
            });
        } catch (Throwable failure) {
            readersLock.lock();
            try { pendingReaders.remove(reader); } finally { readersLock.unlock(); }
            closeQuietly(reader);
            boolean startDrain = false;
            chatLock.lock();
            try {
                entry.completed = true;
                entry.failure = failure;
                if (!closed.get() && !queue.dispatching) {
                    ChatEntry head = queue.entries.get(queue.nextExpectedSeq);
                    if (head != null && head.completed) {
                        queue.dispatching = true;
                        startDrain = true;
                    }
                }
            } finally {
                chatLock.unlock();
            }
            if (startDrain) {
                Thread.ofVirtual()
                        .name("roomio-chat-reply-" + participantIdentity)
                        .start(() -> drainParticipantChat(queue));
            }
        }
    }

    private void drainParticipantChat(ParticipantChatQueue queue) {
        while (true) {
            ChatEntry entry;
            chatLock.lock();
            try {
                if (closed.get()) {
                    queue.dispatching = false;
                    return;
                }
                entry = queue.entries.get(queue.nextExpectedSeq);
                if (entry == null || !entry.completed) {
                    queue.dispatching = false;
                    return;
                }
                queue.entries.remove(queue.nextExpectedSeq);
                queue.nextExpectedSeq++;
            } finally {
                chatLock.unlock();
            }
            if (closed.get()) {
                return;
            }
            boolean stillValid = participantEpoch.get() == entry.epoch
                    && isAllowedChatSender(entry.participantIdentity);
            if (entry.failure != null) {
                if (stillValid) {
                    hooks.reportError(Exceptions.unwrap(entry.failure));
                }
            } else if (stillValid && entry.text != null && !entry.text.isBlank()) {
                try {
                    hooks.generateReply(entry.text);
                } catch (Throwable replyFailure) {
                    hooks.reportError(replyFailure);
                }
            }
        }
    }

    private static final class ParticipantChatQueue {
        private final TreeMap<Long, ChatEntry> entries = new TreeMap<>();
        private long nextSequence;
        private long nextExpectedSeq;
        private boolean dispatching;
    }

    private static final class ChatEntry {
        private final long sequence;
        private final long epoch;
        private final String participantIdentity;
        private boolean completed;
        private String text;
        private Throwable failure;

        private ChatEntry(long sequence, long epoch, String participantIdentity) {
            this.sequence = sequence;
            this.epoch = epoch;
            this.participantIdentity = participantIdentity;
        }
    }
    /** Explicit identity overrides kind filtering; otherwise kind and linked identity apply. */
    private boolean isAllowedChatSender(String participantIdentity) {
        if (participantIdentity == null || participantIdentity.isBlank()) return false;
        Optional<String> explicit = options.participantIdentity();
        if (explicit.isPresent()) return explicit.get().equals(participantIdentity);
        Optional<ParticipantInfo> linked = input.linkedParticipant();
        if (linked.isPresent()) {
            return linked.get().identity().equals(participantIdentity)
                    && options.participantKinds().contains(linked.get().kind());
        }
        for (ParticipantInfo candidate : transport.remoteParticipants()) {
            if (candidate.identity().equals(participantIdentity)) {
                return options.participantKinds().contains(candidate.kind());
            }
        }
        return false;
    }
    private void publish(CompletableFuture<Void> future) {
        future.whenComplete((ignored, failure) -> {
            if (failure != null && !closed.get()) hooks.reportError(Exceptions.unwrap(failure));
        });
    }
    /** Refreshes attribution when the room identity becomes available after construction. */
    private void refreshLocalIdentity() {
        if (localIdentity != null) return;
        String current = nonBlank(transport.localIdentity());
        if (current == null) return;
        localIdentity = current;
        if (agentTranscription != null) agentTranscription.setSenderIdentity(current);
        if (userTranscription != null && input.linkedParticipant().isEmpty()) {
            userTranscription.setSenderIdentity(current);
        }
    }
    private static String nonBlank(String value) { return value == null || value.isBlank() ? null : value; }
    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) return;
        try { closeable.close(); } catch (Throwable ignored) { /* teardown is best-effort */ }
    }
    /** Session-facing callbacks kept separate from RTC so offline tests need no real session. */
    public interface SessionHooks {
        CancellationToken.Registration onEvent(Consumer<SessionEvent> listener);
        void generateReply(String text);
        void closeSession();
        AgentState state();
        default void reportError(Throwable failure) { }
    }
    /** Adapts session callbacks without exposing internal types on AgentSession's public API. */
    private static final class AgentSessionHooks implements SessionHooks {
        private final AgentSession session;
        private final Consumer<Throwable> errorReporter;
        private AgentSessionHooks(AgentSession session, Consumer<Throwable> errorReporter) {
            this.session = Objects.requireNonNull(session, "session");
            this.errorReporter = errorReporter;
        }
        @Override public CancellationToken.Registration onEvent(Consumer<SessionEvent> listener) { return session.onEvent(listener); }
        @Override public void generateReply(String text) { session.generateReply(text); }
        @Override public void closeSession() { session.close(); }
        @Override public AgentState state() { return session.state(); }
        @Override public void reportError(Throwable failure) { if (errorReporter != null) errorReporter.accept(failure); }
    }
}
