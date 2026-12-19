/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Ordered asynchronous caption I/O worker with bounded per-operation timeouts and full failure
 * isolation.
 *
 * <p>All external {@link TextOutput} calls ({@code startSegment}, {@code captureText},
 * {@code sendTranscription}, {@code flush}, {@code close}) execute on a dedicated virtual-thread
 * FIFO drain outside caller and playhead locks. Both synchronous hangs/exceptions and incomplete
 * returned futures are bounded by {@link #awaitTimeout} and reported as non-fatal errors so they
 * never block playback or abort authoritative {@code PlaybackResult} history commits.
 */
public final class TranscriptOutputTail {
    private static final Logger LOGGER = LoggerFactory.getLogger(TranscriptOutputTail.class);
    public static final Duration DEFAULT_AWAIT_TIMEOUT = Duration.ofSeconds(5);

    private final TextOutput textOutput;
    private final Duration awaitTimeout;
    private final Consumer<Throwable> errorCallback;
    private final ReentrantLock queueLock = new ReentrantLock();
    private final ArrayDeque<QueuedOp> queue = new ArrayDeque<>();
    private final AtomicReference<Throwable> failure = new AtomicReference<>();
    private final AtomicBoolean errorReported = new AtomicBoolean();
    private final AtomicReference<Runnable> activeCanceller = new AtomicReference<>();
    private boolean draining;
    private volatile CompletableFuture<Void> tail = CompletableFuture.completedFuture(null);
    private volatile long generation;

    public TranscriptOutputTail(TextOutput textOutput) {
        this(textOutput, DEFAULT_AWAIT_TIMEOUT, null);
    }

    public TranscriptOutputTail(
            TextOutput textOutput, Duration awaitTimeout, Consumer<Throwable> errorCallback) {
        this.textOutput = textOutput;
        this.awaitTimeout = Objects.requireNonNull(awaitTimeout, "awaitTimeout");
        if (awaitTimeout.isNegative()) {
            throw new IllegalArgumentException("awaitTimeout must not be negative");
        }
        this.errorCallback = errorCallback;
    }

    /**
     * Clears a previous segment's failure, drops superseded queued writes, and cancels any
     * superseded in-flight caption operation so a blocked previous run never stalls the next one.
     */
    public void reset() {
        Runnable canceller;
        queueLock.lock();
        try {
            generation++;
            failure.set(null);
            errorReported.set(false);
            while (!queue.isEmpty()) {
                QueuedOp stale = queue.pollFirst();
                stale.done().cancel(false);
            }
            tail = CompletableFuture.completedFuture(null);
            canceller = activeCanceller.getAndSet(null);
        } finally {
            queueLock.unlock();
        }
        if (canceller != null) {
            canceller.run();
        }
    }

    /** Rotates the external caption segment asynchronously with bounded timeout and isolation. */
    public CompletableFuture<Void> startSegment() {
        if (textOutput == null) {
            return CompletableFuture.completedFuture(null);
        }
        return enqueue("startSegment", textOutput::startSegment);
    }

    /** Captures a complete text message asynchronously with bounded timeout and isolation. */
    public CompletableFuture<Void> captureText(String text) {
        Objects.requireNonNull(text, "text");
        if (textOutput == null) {
            return CompletableFuture.completedFuture(null);
        }
        return enqueue("captureText", () -> textOutput.captureText(text));
    }

    /** Publishes one complete text message asynchronously with bounded timeout and isolation. */
    public CompletableFuture<Void> sendText(String text) {
        Objects.requireNonNull(text, "text");
        if (textOutput == null) {
            return CompletableFuture.completedFuture(null);
        }
        return enqueue("sendText", () -> textOutput.sendText(text));
    }

    /** Sends one transcription delta asynchronously with bounded timeout and isolation. */
    public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
        Objects.requireNonNull(text, "text");
        if (textOutput == null) {
            return CompletableFuture.completedFuture(null);
        }
        return enqueue(
                "sendTranscription", () -> textOutput.sendTranscription(text, finalTranscript));
    }

    /** Flushes the external caption segment asynchronously with bounded timeout and isolation. */
    public CompletableFuture<Void> flush() {
        if (textOutput == null) {
            return CompletableFuture.completedFuture(null);
        }
        return enqueue("flush", textOutput::flush);
    }

    /** Closes the external caption output asynchronously with bounded timeout and isolation. */
    public CompletableFuture<Void> closeAsync() {
        if (textOutput == null) {
            return CompletableFuture.completedFuture(null);
        }
        return enqueue("close", () -> {
            textOutput.close();
            return CompletableFuture.completedFuture(null);
        });
    }

    /** Dispatches one ordered caption delta/final write without ever touching {@link TextOutput} on the caller thread. */
    void send(String text, boolean finalTranscript) {
        if (textOutput == null) {
            return;
        }
        if (finalTranscript) {
            if (!text.isEmpty()) {
                enqueue("sendTranscription+flush", () -> textOutput.sendTranscription(text, false)
                        .thenCompose(written -> textOutput.flush()));
            } else {
                enqueue("flush", textOutput::flush);
            }
        } else {
            enqueue("sendTranscription", () -> textOutput.sendTranscription(text, false));
        }
    }

    /**
     * Waits up to {@link #awaitTimeout} for accepted caption writes and isolates any transport
     * failure or timeout without throwing.
     */
    public void await() {
        long awaitGeneration = generation;
        CompletableFuture<Void> snapshot = tail;
        try {
            snapshot.get(awaitTimeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException timeout) {
            if (awaitGeneration == generation) {
                TimeoutException boundedTimeout = new TimeoutException(
                        "Timed out waiting for caption output after " + awaitTimeout);
                recordError(awaitGeneration, boundedTimeout);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            recordError(awaitGeneration, interrupted);
        } catch (ExecutionException | CancellationException failed) {
            recordError(awaitGeneration, Exceptions.unwrap(failed));
        }
    }

    /** Returns the first non-fatal caption error recorded for the current segment, if any. */
    Optional<Throwable> lastError() {
        return Optional.ofNullable(failure.get());
    }

    private CompletableFuture<Void> enqueue(
            String opName, Supplier<CompletableFuture<Void>> action) {
        CompletableFuture<Void> done = new CompletableFuture<>();
        queueLock.lock();
        try {
            QueuedOp op = new QueuedOp(opName, generation, action, done);
            queue.addLast(op);
            tail = done;
            scheduleDrainLocked();
        } finally {
            queueLock.unlock();
        }
        return done;
    }

    private void scheduleDrainLocked() {
        if (draining) {
            return;
        }
        // P1-L: Drop obsolete queued operations from superseded generations immediately so an
        // interrupted segment's delayed delta/flush never enters a subsequent speech segment.
        while (!queue.isEmpty()) {
            QueuedOp next = queue.pollFirst();
            if (next.generation() != generation) {
                next.done().cancel(false);
                continue;
            }
            draining = true;
            dispatchOp(next);
            return;
        }
    }

    private void dispatchOp(QueuedOp op) {
        AtomicBoolean settled = new AtomicBoolean();
        AtomicReference<CompletableFuture<?>> nativeFuture = new AtomicReference<>();
        AtomicReference<Thread> workerRef = new AtomicReference<>();
        long timeoutNanos = awaitTimeout.toNanos();

        Runnable advance = () -> {
            queueLock.lock();
            try {
                draining = false;
                scheduleDrainLocked();
            } finally {
                queueLock.unlock();
            }
        };

        Runnable cancelOp = () -> {
            if (!settled.compareAndSet(false, true)) {
                return;
            }
            CompletableFuture<?> inFlight = nativeFuture.get();
            if (inFlight != null) {
                inFlight.cancel(false);
            }
            Thread worker = workerRef.get();
            if (worker != null) {
                worker.interrupt();
            }
            op.done.cancel(false);
            advance.run();
        };
        activeCanceller.set(cancelOp);

        CompletableFuture.delayedExecutor(timeoutNanos, TimeUnit.NANOSECONDS).execute(() -> {
            if (!settled.compareAndSet(false, true)) {
                return;
            }
            activeCanceller.compareAndSet(cancelOp, null);
            CompletableFuture<?> inFlight = nativeFuture.get();
            if (inFlight != null) {
                inFlight.cancel(false);
            }
            Thread worker = workerRef.get();
            if (worker != null) {
                worker.interrupt();
            }
            TimeoutException timeout = new TimeoutException(
                    "Timed out executing caption operation '" + op.name + "' after "
                            + awaitTimeout);
            recordError(op.generation, timeout);
            op.done.completeExceptionally(timeout);
            advance.run();
        });

        Thread.ofVirtual().name("transcript-output-worker").start(() -> {
            workerRef.set(Thread.currentThread());
            if (settled.get()) {
                activeCanceller.compareAndSet(cancelOp, null);
                return;
            }
            CompletableFuture<Void> returned;
            try {
                returned = op.action.get();
                if (returned == null) {
                    returned = CompletableFuture.completedFuture(null);
                }
            } catch (Throwable thrown) {
                if (settled.compareAndSet(false, true)) {
                    activeCanceller.compareAndSet(cancelOp, null);
                    Throwable cause = Exceptions.unwrap(thrown);
                    recordError(op.generation, cause);
                    op.done.completeExceptionally(cause);
                    advance.run();
                }
                return;
            }
            nativeFuture.set(returned);
            if (settled.get()) {
                activeCanceller.compareAndSet(cancelOp, null);
                returned.cancel(false);
                return;
            }
            returned.whenComplete((ignored, thrown) -> {
                if (!settled.compareAndSet(false, true)) {
                    return;
                }
                activeCanceller.compareAndSet(cancelOp, null);
                if (thrown != null) {
                    Throwable cause = Exceptions.unwrap(thrown);
                    recordError(op.generation, cause);
                    op.done.completeExceptionally(cause);
                } else {
                    op.done.complete(null);
                }
                advance.run();
            });
        });
    }

    private void recordError(long opGeneration, Throwable cause) {
        if (opGeneration != generation) {
            return;
        }
        failure.compareAndSet(null, cause);
        reportErrorOnce(cause);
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

    private record QueuedOp(
            String name,
            long generation,
            Supplier<CompletableFuture<Void>> action,
            CompletableFuture<Void> done) {
    }
}
