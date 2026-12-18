/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

/** Ordered asynchronous caption writes and their terminal-flush completion boundary. */
final class TranscriptOutputTail {
    private final TextOutput textOutput;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private volatile CompletableFuture<Void> tail = CompletableFuture.completedFuture(null);

    TranscriptOutputTail(TextOutput textOutput) {
        this.textOutput = textOutput;
    }

    /** Called with the synchronizer lock held; later writes chain behind earlier async results. */
    void send(String text, boolean finalTranscript) {
        if (textOutput == null) {
            return;
        }
        CompletableFuture<Void> next = tail.handle((ignored, previousFailure) -> {
            if (previousFailure != null) {
                failure.compareAndSet(null, previousFailure);
            }
            return null;
        }).thenCompose(ignored -> {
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
            if (thrown != null) {
                failure.compareAndSet(null, thrown);
            }
        });
    }

    /** Waits for all accepted writes and fails history commit if any caption operation failed. */
    void await() {
        tail.join();
        Throwable thrown = failure.get();
        if (thrown != null) {
            throw new IllegalStateException("Text output failed", thrown);
        }
    }
}
