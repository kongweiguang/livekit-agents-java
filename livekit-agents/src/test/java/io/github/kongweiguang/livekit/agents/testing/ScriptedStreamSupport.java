/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** Shared cancellation, late-callback, and scheduling behavior for scripted provider streams. */
final class ScriptedStreamSupport<E> {
    private final FakeClock clock;
    private final CancellationToken cancellationToken;
    private final ScriptedAsyncStream<E> stream;
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicInteger lateCallbacks = new AtomicInteger();
    private final CancellationToken.Registration registration;

    ScriptedStreamSupport(FakeClock clock, int capacity, CancellationToken cancellationToken) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.cancellationToken = Objects.requireNonNull(cancellationToken, "cancellationToken");
        this.stream = new ScriptedAsyncStream<>(capacity);
        this.registration = cancellationToken.onCancel(this::cancel);
    }

    boolean emit(E event) {
        if (inactive()) {
            lateCallbacks.incrementAndGet();
            return false;
        }
        try {
            stream.emit(event);
            return true;
        } catch (CancellationException | CompletionException e) {
            if (inactive()) {
                lateCallbacks.incrementAndGet();
                return false;
            }
            throw e;
        }
    }

    FakeClock.ScheduledTask scheduleEmit(Duration delay, E event) {
        return clock.schedule(delay, () -> emit(event));
    }

    void fail(Throwable cause) {
        if (inactive()) {
            lateCallbacks.incrementAndGet();
            return;
        }
        stream.fail(cause);
    }

    FakeClock.ScheduledTask scheduleFailure(Duration delay, Throwable cause) {
        return clock.schedule(delay, () -> fail(cause));
    }

    void complete() {
        if (inactive()) {
            lateCallbacks.incrementAndGet();
            return;
        }
        stream.complete();
    }

    void cancel() {
        if (cancelled.compareAndSet(false, true)) {
            stream.close();
        }
    }

    void close() {
        if (closed.compareAndSet(false, true)) {
            registration.close();
            stream.close();
        }
    }

    boolean inactive() {
        return cancelled.get() || closed.get() || cancellationToken.isCancelled();
    }

    ScriptedAsyncStream<E> stream() {
        return stream;
    }

    boolean isCancelled() {
        return cancelled.get() || cancellationToken.isCancelled();
    }

    boolean isClosed() {
        return closed.get();
    }

    int lateCallbackCount() {
        return lateCallbacks.get();
    }

    void awaitBlockedProducer() {
        stream.awaitBlockedProducer();
    }
}
