/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TextStreamConfig;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TextWriterPort;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/** Serializes LiveKit transcription publication and fences late writes at segment boundaries. */
public final class TranscriptPublisher implements TextOutput {
    private final RoomTransport transport;
    private final boolean deltaStreaming;
    private final ReentrantLock lock = new ReentrantLock();
    private final Set<CompletableFuture<Void>> pending = ConcurrentHashMap.newKeySet();
    private final Map<TextWriterPort, Segment> openWriters = new ConcurrentHashMap<>();

    private String nextSenderIdentity;
    private String nextTrackId;
    private Segment currentSegment;
    private CompletableFuture<Void> tail = CompletableFuture.completedFuture(null);
    private volatile boolean closed;

    /** Creates a publisher using either incremental deltas or whole-text snapshots. */
    public TranscriptPublisher(
            RoomTransport transport,
            String senderIdentity,
            String trackId,
            boolean deltaStreaming) {
        this.transport = Objects.requireNonNull(transport, "transport");
        this.nextSenderIdentity = senderIdentity;
        this.nextTrackId = trackId;
        this.deltaStreaming = deltaStreaming;
    }

    /** Creates a publisher whose sender identity defaults to the local participant. */
    public TranscriptPublisher(RoomTransport transport, boolean deltaStreaming) {
        this(transport, null, null, deltaStreaming);
    }

    /**
     * Publishes one complete assistant message. Each call is a new segment, which also makes the
     * TextOutput bridge emit a final lk.transcription rather than an unrelated chat packet.
     */
    @Override
    public CompletableFuture<Void> sendText(String text) {
        Objects.requireNonNull(text, "text");
        lock.lock();
        try {
            if (closed) {
                return closedFuture();
            }
            if (text.isEmpty()) {
                return CompletableFuture.completedFuture(null);
            }
            finalizeCurrentLocked();
            currentSegment = null;
            return acceptLocked(text, true);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Publishes mode-appropriate text: a delta in streaming mode, a whole snapshot in fallback
     * mode. A new final transcription automatically rotates a finalized segment, while late
     * non-final fragments stay suppressed until the next explicit segment.
     */
    @Override
    public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
        Objects.requireNonNull(text, "text");
        lock.lock();
        try {
            if (closed) {
                return closedFuture();
            }
            if (currentSegment != null && currentSegment.finalized) {
                if (!finalTranscript || text.isEmpty()) {
                    return CompletableFuture.completedFuture(null);
                }
                currentSegment = null;
            }
            if (text.isEmpty()
                    && (currentSegment == null || !currentSegment.acceptedText)) {
                if (finalTranscript && currentSegment != null) {
                    currentSegment.finalized = true;
                }
                return CompletableFuture.completedFuture(null);
            }
            return acceptLocked(text, finalTranscript);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Closes the current segment if necessary and opens a fresh attribution boundary for the next
     * user turn or replacement track. Until this method is called, post-final interim data is late.
     */
    @Override
    public CompletableFuture<Void> startSegment() {
        lock.lock();
        try {
            if (closed) {
                return closedFuture();
            }
            CompletableFuture<Void> boundary = finalizeCurrentLocked();
            currentSegment = null;
            return boundary;
        } finally {
            lock.unlock();
        }
    }

    /** Changes attribution only for the next segment; an open segment keeps its original track. */
    public void setTrackId(String trackId) {
        lock.lock();
        try {
            nextTrackId = trackId;
        } finally {
            lock.unlock();
        }
    }

    /** Changes the attributed sender only for the next segment. */
    public void setSenderIdentity(String senderIdentity) {
        lock.lock();
        try {
            nextSenderIdentity = senderIdentity;
        } finally {
            lock.unlock();
        }
    }

    public Optional<String> currentSegmentId() {
        lock.lock();
        try {
            return currentSegment == null
                    ? Optional.empty()
                    : Optional.of(currentSegment.id);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Releases every open writer without waiting for a stalled native future. Pending callers are
     * cancelled immediately; already accepted native writes retain their own serialized close.
     */
    @Override
    public void close() {
        Map<TextWriterPort, Segment> writers;
        lock.lock();
        try {
            if (closed) {
                return;
            }
            closed = true;
            if (currentSegment != null) {
                currentSegment.finalized = true;
            }
            writers = Map.copyOf(openWriters);
        } finally {
            lock.unlock();
        }
        for (CompletableFuture<Void> future : pending) {
            future.completeExceptionally(new CancellationException("Transcript publisher closed"));
        }
        pending.clear();
        for (Map.Entry<TextWriterPort, Segment> entry : writers.entrySet()) {
            try {
                entry.getKey().closeAsync("", attributes(entry.getValue(), true));
            } catch (Throwable ignored) {
                // Close is best-effort and must not prevent the remaining writers from closing.
            }
        }
        openWriters.clear();
    }

    /** Captures segment state and appends one native operation to the serial publication chain. */
    private CompletableFuture<Void> acceptLocked(String text, boolean finalTranscript) {
        Segment segment = currentSegment;
        if (segment == null) {
            segment = new Segment(
                    "SG_" + UUID.randomUUID().toString().replace("-", ""),
                    nextSenderIdentity,
                    nextTrackId);
            currentSegment = segment;
        }
        if (!text.isEmpty()) {
            segment.acceptedText = true;
            if (!deltaStreaming) {
                segment.latestText = text;
            }
        }
        String payload = text.isEmpty() ? segment.latestText : text;
        Segment acceptedSegment = segment;
        String acceptedPayload = payload;
        CompletableFuture<Void> result;
        if (deltaStreaming) {
            if (finalTranscript) {
                String delta = text;
                result = enqueueLocked(() -> {
                    CompletableFuture<Void> write = delta.isEmpty()
                            ? CompletableFuture.completedFuture(null)
                            : writeDelta(acceptedSegment, delta);
                    return write.handle((ignored, writeFailure) -> writeFailure)
                            .thenCompose(writeFailure -> closeDelta(acceptedSegment)
                                    .handle((ignored, closeFailure) -> closeFailure)
                                    .thenCompose(closeFailure -> {
                                        Throwable failure = writeFailure != null
                                                ? writeFailure : closeFailure;
                                        return failure == null
                                                ? CompletableFuture.completedFuture(null)
                                                : CompletableFuture.failedFuture(
                                                        Exceptions.unwrap(failure));
                                    }));
                });
            } else if (!text.isEmpty()) {
                result = enqueueLocked(() -> writeDelta(acceptedSegment, text));
            } else {
                result = CompletableFuture.completedFuture(null);
            }
        } else {
            result = enqueueLocked(() -> transport.sendText(
                    acceptedPayload,
                    LiveKitWire.TOPIC_TRANSCRIPTION,
                    new TextStreamConfig(
                            attributes(acceptedSegment, finalTranscript),
                            acceptedSegment.senderIdentity)));
        }
        if (finalTranscript) {
            acceptedSegment.finalized = true;
        }
        return result;
    }

    /** Queues a final packet for the current segment without clearing its late-write fence. */
    private CompletableFuture<Void> finalizeCurrentLocked() {
        Segment segment = currentSegment;
        if (segment == null || segment.finalized) {
            return CompletableFuture.completedFuture(null);
        }
        segment.finalized = true;
        if (!segment.acceptedText) {
            return CompletableFuture.completedFuture(null);
        }
        if (deltaStreaming) {
            return enqueueLocked(() -> closeDelta(segment));
        }
        return enqueueLocked(() -> transport.sendText(
                segment.latestText,
                LiveKitWire.TOPIC_TRANSCRIPTION,
                new TextStreamConfig(attributes(segment, true), segment.senderIdentity)));
    }

    /** Opens a writer lazily, then writes only the delta accepted for this exact segment. */
    private CompletableFuture<Void> writeDelta(Segment segment, String delta) {
        TextWriterPort existing = segment.writer;
        if (existing != null) {
            try {
                return existing.write(delta);
            } catch (Throwable failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }
        try {
            return transport.streamText(
                    LiveKitWire.TOPIC_TRANSCRIPTION,
                    new TextStreamConfig(attributes(segment, false), segment.senderIdentity))
                    .thenCompose(opened -> {
                        boolean closeNow;
                        lock.lock();
                        try {
                            closeNow = closed;
                            if (!closeNow) {
                                segment.writer = opened;
                                openWriters.put(opened, segment);
                            }
                        } finally {
                            lock.unlock();
                        }
                        if (closeNow) {
                            return closeWriterQuietly(opened, segment);
                        }
                        try {
                            return opened.write(delta);
                        } catch (Throwable failure) {
                            return CompletableFuture.failedFuture(failure);
                        }
                    });
        } catch (Throwable failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    /** Closes a writer that raced with publisher close without leaving it in openWriters. */
    private CompletableFuture<Void> closeWriterQuietly(TextWriterPort writer, Segment segment) {
        try {
            return writer.closeAsync("", attributes(segment, true));
        } catch (Throwable failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    /** Closes with final trailer attributes, not merely a final-looking header on an earlier chunk. */
    private CompletableFuture<Void> closeDelta(Segment segment) {
        TextWriterPort writer = segment.writer;
        if (writer == null) {
            return CompletableFuture.completedFuture(null);
        }
        try {
            return writer.closeAsync("", attributes(segment, true))
                    .whenComplete((ignored, failure) -> openWriters.remove(writer));
        } catch (Throwable failure) {
            openWriters.remove(writer);
            return CompletableFuture.failedFuture(failure);
        }
    }

    /** Chains independent caller futures so close can release callers even if native I/O stalls. */
    private CompletableFuture<Void> enqueueLocked(
            java.util.function.Supplier<CompletableFuture<Void>> operation) {
        CompletableFuture<Void> caller = new CompletableFuture<>();
        pending.add(caller);
        tail = tail.handle((ignored, previousFailure) -> null).thenCompose(ignored -> {
            if (closed) {
                return CompletableFuture.failedFuture(
                        new CancellationException("Transcript publisher closed"));
            }
            try {
                return operation.get();
            } catch (Throwable failure) {
                return CompletableFuture.failedFuture(failure);
            }
        });
        tail.whenComplete((ignored, failure) -> {
            pending.remove(caller);
            if (failure == null) {
                caller.complete(null);
            } else {
                caller.completeExceptionally(Exceptions.unwrap(failure));
            }
        });
        return caller;
    }

    /** Builds stable header/trailer metadata; null optional values are omitted from the wire map. */
    private static Map<String, String> attributes(Segment segment, boolean finalTranscript) {
        Map<String, String> attributes = new LinkedHashMap<>();
        attributes.put(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_SEGMENT_ID, segment.id);
        attributes.put(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL,
                Boolean.toString(finalTranscript));
        if (segment.trackId != null && !segment.trackId.isBlank()) {
            attributes.put(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_TRACK_ID, segment.trackId);
        }
        return Map.copyOf(attributes);
    }

    private static CompletableFuture<Void> closedFuture() {
        return CompletableFuture.failedFuture(
                new CancellationException("Transcript publisher closed"));
    }

    /** Mutable only inside the serial publication chain except for the synchronous final fence. */
    private static final class Segment {
        private final String id;
        private final String senderIdentity;
        private final String trackId;
        private volatile TextWriterPort writer;
        private boolean acceptedText;
        private boolean finalized;
        private String latestText = "";

        private Segment(String id, String senderIdentity, String trackId) {
            this.id = id;
            this.senderIdentity = senderIdentity;
            this.trackId = trackId;
        }
    }
}
