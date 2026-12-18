/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;

/** Immediate ordered captions with explicit segment and flush boundaries for Phase 4B tests. */
final class RecordingTextOutput implements TextOutput {
    private final ReentrantLock lock = new ReentrantLock();
    private final List<Caption> events = new CopyOnWriteArrayList<>();
    private final List<String> finalizedSegments = new CopyOnWriteArrayList<>();
    private final AtomicInteger flushCount = new AtomicInteger();
    private final StringBuilder current = new StringBuilder();

    @Override
    public CompletableFuture<Void> sendText(String text) {
        return sendTranscription(text, true);
    }

    @Override
    public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
        lock.lock();
        try {
            events.add(new Caption(text, finalTranscript));
            current.append(text);
            if (finalTranscript) {
                finalizedSegments.add(current.toString());
                current.setLength(0);
            }
            return CompletableFuture.completedFuture(null);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public CompletableFuture<Void> startSegment() {
        lock.lock();
        try {
            current.setLength(0);
            return CompletableFuture.completedFuture(null);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public CompletableFuture<Void> flush() {
        flushCount.incrementAndGet();
        return sendTranscription("", true);
    }

    @Override
    public void close() {
    }

    List<Caption> events() {
        return List.copyOf(events);
    }

    List<String> finalizedSegments() {
        return List.copyOf(finalizedSegments);
    }

    String emittedText() {
        StringBuilder result = new StringBuilder();
        events.forEach(event -> result.append(event.text()));
        return result.toString();
    }

    AtomicInteger flushCount() {
        return flushCount;
    }

    record Caption(String text, boolean finalTranscript) {
    }
}
