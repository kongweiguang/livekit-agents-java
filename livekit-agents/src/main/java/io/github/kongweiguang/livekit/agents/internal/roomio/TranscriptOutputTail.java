/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Ordered asynchronous caption writes and a bounded, non-fatal terminal-flush boundary.
 *
 * <p>Caption transport failures or timeouts are captured and reported as non-fatal errors so they
 * never abort or discard authoritative {@code PlaybackResult} history commits.
 */
final class TranscriptOutputTail {
    private static final Logger LOGGER = LoggerFactory.getLogger(TranscriptOutputTail.class);
    static final Duration DEFAULT_AWAIT_TIMEOUT = Duration.ofSeconds(5);

    private final TextOutput textOutput;
    private final Duration awaitTimeout;
    private final Consumer<Throwable> errorCallback;
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final AtomicBoolean errorReported = new AtomicBoolean();
    private volatile CompletableFuture<Void> tail = CompletableFuture.completedFuture(null);
    private volatile long generation;

    TranscriptOutputTail(TextOutput textOutput) {
        this(textOutput, DEFAULT_AWAIT_TIMEOUT, null);
    }

    TranscriptOutputTail(
            TextOutput textOutput, Duration awaitTimeout, Consumer<Throwable> errorCallback) {
        this.textOutput = textOutput;
        this.awaitTimeout = Objects.requireNonNull(awaitTimeout, "awaitTimeout");
        if (awaitTimeout.isNegative()) {
            throw new IllegalArgumentException("awaitTimeout must not be negative");
        }
        this.errorCallback = errorCallback;
    }

    /** Clears a previous segment's failure while preserving ordering behind pending writes. */
    void reset() {
        generation++;
        failure.set(null);
        errorReported.set(false);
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
                Throwable unwrapped = Exceptions.unwrap(thrown);
                failure.compareAndSet(null, unwrapped);
                reportErrorOnce(unwrapped);
            }
        });
    }

    /**
     * Waits up to {@link #awaitTimeout} for accepted caption writes and isolates any transport
     * failure or timeout without throwing.
     */
    void await() {
        long awaitGeneration = generation;
        try {
            tail.get(awaitTimeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException timeout) {
            if (awaitGeneration == generation) {
                TimeoutException boundedTimeout = new TimeoutException(
                        "Timed out waiting for caption output after " + awaitTimeout);
                failure.compareAndSet(null, boundedTimeout);
                reportErrorOnce(boundedTimeout);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            if (awaitGeneration == generation) {
                failure.compareAndSet(null, interrupted);
                reportErrorOnce(interrupted);
            }
        } catch (ExecutionException | CancellationException failed) {
            if (awaitGeneration == generation) {
                Throwable cause = Exceptions.unwrap(failed);
                failure.compareAndSet(null, cause);
                reportErrorOnce(cause);
            }
        }
    }

    /** Returns the first non-fatal caption error recorded for the current segment, if any. */
    Optional<Throwable> lastError() {
        return Optional.ofNullable(failure.get());
    }

    private void reportErrorOnce(Throwable cause) {
        if (!errorReported.compareAndSet(false, true)) {
            return;
        }
        if (errorCallback != null) {
            try {
                errorCallback.accept(cause);
            } catch (Throwable callbackFailure) {
                LOGGER.warn("Transcript output error callback failed", callbackFailure);
            }
        } else {
            LOGGER.warn("Non-fatal transcript output error", cause);
        }
    }
}
