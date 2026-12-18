/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

import java.util.concurrent.CompletableFuture;

/** Ordered room-text output for chat messages and interim/final transcription snapshots. */
public interface TextOutput extends AutoCloseable {

    CompletableFuture<Void> sendText(String text);

    CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript);

    /** Closes underlying streams and wakes pending sends; safe to call repeatedly. */
    @Override
    void close();
}
