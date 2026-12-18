/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

import java.util.concurrent.CompletableFuture;

/** Ordered room-text output for chat messages and interim/final transcription snapshots. */
public interface TextOutput extends AutoCloseable {

    CompletableFuture<Void> sendText(String text);

    /** Captures one complete text message; streaming callers use sendTranscription for deltas. */
    default CompletableFuture<Void> captureText(String text) {
        return sendText(text);
    }

    CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript);

    /** Rotates the current transcription segment without emitting an empty assistant message. */
    default CompletableFuture<Void> startSegment() {
        return CompletableFuture.completedFuture(null);
    }

    /** Flushes buffered text and marks the current streaming transcription final. */
    default CompletableFuture<Void> flush() {
        return sendTranscription("", true);
    }

    /** Closes underlying streams and wakes pending sends; safe to call repeatedly. */
    @Override
    void close();
}
