/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/** Serializes strong-clear installation and fences callers that arrive before owner execution. */
final class AudioReplacementGate {
    private final Object lock;
    private CompletableFuture<Void> gate = CompletableFuture.completedFuture(null);

    AudioReplacementGate(Object lock) {
        this.lock = Objects.requireNonNull(lock, "lock");
    }

    /** Runs one strong operation and gates later callers on its result, failing closed on error. */
    <T> CompletableFuture<T> strong(Supplier<CompletableFuture<T>> action) {
        synchronized (lock) {
            if (isPending(gate)) {
                return gate.thenCompose(ignored -> strong(action));
            }
            CompletableFuture<T> result;
            try {
                result = Objects.requireNonNull(action.get(), "action result");
            } catch (Throwable failure) {
                result = CompletableFuture.failedFuture(failure);
            }
            gate = result.thenApply(ignored -> null);
            return result;
        }
    }

    /** Runs an operation immediately when no strong barrier is pending, otherwise chains it. */
    <T> CompletableFuture<T> await(Supplier<CompletableFuture<T>> action) {
        synchronized (lock) {
            if (isPending(gate)) {
                return gate.thenCompose(ignored -> await(action));
            }
            try {
                return Objects.requireNonNull(action.get(), "action result");
            } catch (Throwable failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }
    }

    void close(CancellationException cause) {
        CompletableFuture<Void> previous;
        synchronized (lock) {
            previous = gate;
            gate = CompletableFuture.failedFuture(cause);
        }
        previous.completeExceptionally(cause);
    }

    private static boolean isPending(CompletableFuture<Void> future) {
        return !future.isDone() || future.isCompletedExceptionally();
    }
}
