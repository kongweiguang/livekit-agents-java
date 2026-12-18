/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicReference;

/** Ordered asynchronous caption writes and their terminal-flush completion boundary. */
final class TranscriptOutputTail {
    private final TextOutput textOutput;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private volatile CompletableFuture<Void> tail = CompletableFuture.completedFuture(null);
    private volatile long generation;

    TranscriptOutputTail(TextOutput textOutput) {
        this.textOutput = textOutput;
    }

    /** Clears a previous segment's failure while preserving ordering behind pending writes. */
    void reset() {
        generation++;
        failure.set(null);
        tail = tail.handle((ignored, thrown) -> null);
    }

    /** Called after the synchronizer lock is released; later writes chain in dispatch order. */
    void send(String text, boolean finalTranscript) {
        if (textOutput == null) {
            return;
        }
        long sendGeneration = generation;
        CompletableFuture<Void> next = tail.handle((ignored, previousFailure) -> null)
                .thenCompose(ignored -> {
                    try {
                        if (finalTranscript) {
                            if (!text.isEmpty()) {
                                return textOutput.sendTranscription(text, false)
                                        .thenCompose(written -> textOutput.flush());
                            }
                            return textOutput.flush();
                        }
                        return textOutput.sendTranscription(text, false);
                    } catch (Throwable thrown) {
                        return CompletableFuture.failedFuture(thrown);
                    }
                });
        tail = next.whenComplete((ignored, thrown) -> {
            if (thrown != null && sendGeneration == generation) {
                failure.compareAndSet(null, thrown);
            }
        });
    }

    /** Waits for all accepted writes and fails history commit if any caption operation failed. */
    void await() {
        try {
            tail.join();
        } catch (CompletionException ignored) {
            // The cause is recorded in failure and reported below with a stable exception type.
        }
        Throwable thrown = failure.get();
        if (thrown != null) {
            throw new IllegalStateException("Text output failed", thrown);
        }
    }
}
