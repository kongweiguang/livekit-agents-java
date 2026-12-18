/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;

/** Bounded test stream with observable backpressure and terminal wakeup guarantees. */
public final class ScriptedAsyncStream<T> implements AsyncStream<T> {
    private final Object lock = new Object();
    private final ArrayDeque<T> queue = new ArrayDeque<>();
    private final int capacity;
    private boolean completed;
    private boolean closed;
    private Throwable failure;
    private int waitingProducers;
    private int waitingConsumers;

    public ScriptedAsyncStream() {
        this(16);
    }

    public ScriptedAsyncStream(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive");
        }
        this.capacity = capacity;
    }

    /** Adds an item, blocking while full until space or a terminal state opens the producer. */
    public void emit(T item) {
        Objects.requireNonNull(item, "item");
        synchronized (lock) {
            while (queue.size() >= capacity && !terminatedLocked()) {
                waitingProducers++;
                lock.notifyAll();
                try {
                    lock.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new CancellationException("Producer interrupted");
                } finally {
                    waitingProducers--;
                }
            }
            throwIfTerminalForProducerLocked();
            queue.addLast(item);
            lock.notifyAll();
        }
    }

    /** Marks normal EOS without discarding accepted items. */
    public void complete() {
        synchronized (lock) {
            if (!closed && failure == null) {
                completed = true;
            }
            lock.notifyAll();
        }
    }

    /** Marks failure and wakes all producers/consumers; accepted items drain before the error. */
    public void fail(Throwable cause) {
        Objects.requireNonNull(cause, "cause");
        synchronized (lock) {
            if (!closed) {
                if (failure == null) {
                    failure = cause;
                } else if (failure != cause) {
                    failure.addSuppressed(cause);
                }
            }
            lock.notifyAll();
        }
    }

    /** Aborts the stream, discards queued items, and wakes every waiter. */
    @Override
    public void close() {
        synchronized (lock) {
            closed = true;
            queue.clear();
            lock.notifyAll();
        }
    }

    @Override
    public Optional<T> next() {
        synchronized (lock) {
            while (queue.isEmpty() && !terminatedLocked()) {
                waitingConsumers++;
                lock.notifyAll();
                try {
                    lock.wait();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new CancellationException("Consumer interrupted");
                } finally {
                    waitingConsumers--;
                }
            }
            return drainLocked();
        }
    }

    @Override
    public Optional<T> poll(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        long remaining = timeout.toNanos();
        synchronized (lock) {
            while (queue.isEmpty() && !terminatedLocked()) {
                if (remaining <= 0) {
                    return Optional.empty();
                }
                long started = System.nanoTime();
                waitingConsumers++;
                lock.notifyAll();
                try {
                    TimeUnit.NANOSECONDS.timedWait(lock, remaining);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new CancellationException("Consumer interrupted");
                } finally {
                    waitingConsumers--;
                    remaining -= System.nanoTime() - started;
                }
            }
            return drainLocked();
        }
    }

    /** True only after a terminal state and after all accepted items have drained. */
    @Override
    public boolean isEnded() {
        synchronized (lock) {
            return queue.isEmpty() && terminatedLocked();
        }
    }

    public int pendingCount() {
        synchronized (lock) {
            return queue.size();
        }
    }

    public int waitingProducerCount() {
        synchronized (lock) {
            return waitingProducers;
        }
    }

    public int waitingConsumerCount() {
        synchronized (lock) {
            return waitingConsumers;
        }
    }

    /** Waits until a producer is actually blocked by capacity, without polling or sleeping. */
    public void awaitBlockedProducer() {
        awaitBlockedProducer(Duration.ofSeconds(5));
    }

    public void awaitBlockedProducer(Duration timeout) {
        long remaining = timeout.toNanos();
        synchronized (lock) {
            while (waitingProducers == 0 && !terminatedLocked()) {
                if (remaining <= 0) {
                    break;
                }
                long started = System.nanoTime();
                try {
                    TimeUnit.NANOSECONDS.timedWait(lock, remaining);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new CancellationException("Wait interrupted");
                } finally {
                    remaining -= System.nanoTime() - started;
                }
            }
            if (waitingProducers == 0) {
                throw new AssertionError("Producer did not block within " + timeout);
            }
        }
    }

    /** Waits until a consumer is actually blocked waiting for an item or terminal state. */
    public void awaitBlockedConsumer() {
        awaitBlockedConsumer(Duration.ofSeconds(5));
    }

    public void awaitBlockedConsumer(Duration timeout) {
        long remaining = timeout.toNanos();
        synchronized (lock) {
            while (waitingConsumers == 0 && !terminatedLocked()) {
                if (remaining <= 0) {
                    break;
                }
                long started = System.nanoTime();
                try {
                    TimeUnit.NANOSECONDS.timedWait(lock, remaining);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new CancellationException("Wait interrupted");
                } finally {
                    remaining -= System.nanoTime() - started;
                }
            }
            if (waitingConsumers == 0) {
                throw new AssertionError("Consumer did not block within " + timeout);
            }
        }
    }

    private Optional<T> drainLocked() {
        if (!queue.isEmpty()) {
            T item = queue.removeFirst();
            lock.notifyAll();
            return Optional.of(item);
        }
        if (failure != null) {
            if (failure instanceof RuntimeException exception) {
                throw exception;
            }
            if (failure instanceof Error error) {
                throw error;
            }
            throw new CompletionException(failure);
        }
        return Optional.empty();
    }

    private boolean terminatedLocked() {
        return completed || closed || failure != null;
    }

    private void throwIfTerminalForProducerLocked() {
        if (closed) {
            throw new CancellationException("Stream closed");
        }
        if (failure != null) {
            if (failure instanceof RuntimeException exception) {
                throw exception;
            }
            throw new CompletionException(failure);
        }
        if (completed) {
            throw new IllegalStateException("Stream already completed");
        }
    }
}
