/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.concurrent;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/**
 * Shared exception and future bridging for internal workers.
 *
 * <p>Runtime boundaries repeatedly translate asynchronous completion wrappers back into the
 * caller's original runtime failure. Centralizing that policy keeps cancellation and checked
 * failure behavior identical across the engine, scheduler, close coordinator, and adapters.
 */
public final class Exceptions {
    private Exceptions() {
    }

    /** Unwraps completion/execution wrappers while preserving the first meaningful cause. */
    public static Throwable unwrap(Throwable failure) {
        Objects.requireNonNull(failure, "failure");
        Throwable current = failure;
        while ((current instanceof CompletionException
                || current instanceof ExecutionException)
                && current.getCause() != null
                && current.getCause() != current) {
            current = current.getCause();
        }
        return current;
    }

    /** Converts a failure into a runtime exception, rethrowing Errors unchanged. */
    public static RuntimeException propagate(Throwable failure) {
        Throwable cause = unwrap(failure);
        if (cause instanceof RuntimeException runtime) {
            return runtime;
        }
        if (cause instanceof Error error) {
            throw error;
        }
        return new IllegalStateException(cause);
    }

    /** Waits for a future while preserving the original runtime failure type. */
    public static <T> T join(CompletableFuture<T> future) {
        Objects.requireNonNull(future, "future");
        try {
            return future.join();
        } catch (CompletionException failure) {
            throw propagate(failure.getCause() == null ? failure : failure.getCause());
        }
    }
}
