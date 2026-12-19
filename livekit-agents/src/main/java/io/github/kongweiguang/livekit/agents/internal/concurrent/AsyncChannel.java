/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.concurrent;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Bounded multi-producer, single-consumer FIFO channel with explicit terminal semantics.
 *
 * <p>{@link #complete()} and {@link #fail(Throwable)} preserve buffered items; {@link #close()}
 * drops them. All waits use {@link ReentrantLock} conditions so cancellation and closure wake
 * blocked virtual threads without monitor pinning.
 */
public final class AsyncChannel<T> implements AsyncStream.Channel<T> {
    private enum Terminal {
        COMPLETED,
        FAILED,
        ABORTED
    }

    private final int capacity;
    private final ArrayDeque<T> queue;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private final Condition notFull = lock.newCondition();

    private Terminal terminal;
    private Throwable failure;

    /** Creates a channel with a small default bound suitable for streaming adapters. */
    public AsyncChannel() {
        this(64);
    }

    /** Creates a channel with a strictly positive buffer bound. */
    public AsyncChannel(int capacity) {
        if (capacity <= 0) {
            throw new IllegalArgumentException("capacity must be positive");
        }
        this.capacity = capacity;
        this.queue = new ArrayDeque<>(capacity);
    }

    /**
     * Adds an item, waiting while full and abandoning the wait immediately on cancellation or any
     * terminal transition.
     *
     * <p>The fast path stays completely lock-local and avoids allocating a cancellation
     * registration for every accepted token, which matters on per-frame audio/token hot paths.
     * A registration is created only when the producer must actually block; if a woken producer
     * exits without filling available space it wakes peers so multi-producer waiters cannot be
     * stranded by cancellation or interruption.
     */
    @Override
    public void send(T item, CancellationToken token) {
        Objects.requireNonNull(item, "item");
        Objects.requireNonNull(token, "token");
        lock.lock();
        try {
            while (true) {
                token.throwIfCancelled();
                throwIfProducerEnded();
                if (queue.size() < capacity) {
                    queue.addLast(item);
                    notEmpty.signal();
                    return;
                }
                CancellationToken.Registration registration = token.onCancel(this::signalAll);
                try {
                    while (true) {
                        token.throwIfCancelled();
                        throwIfProducerEnded();
                        if (queue.size() < capacity) {
                            queue.addLast(item);
                            notEmpty.signal();
                            return;
                        }
                        try {
                            notFull.await();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new CancellationException("Interrupted while sending to channel");
                        }
                    }
                } finally {
                    registration.close();
                    if (queue.size() < capacity) {
                        notFull.signalAll();
                    }
                }
            }
        } finally {
            lock.unlock();
        }
    }

    /** Adds an item only when space remains and the channel is still open. */
    @Override
    public boolean trySend(T item) {
        Objects.requireNonNull(item, "item");
        lock.lock();
        try {
            if (terminal != null || queue.size() >= capacity) {
                return false;
            }
            queue.addLast(item);
            notEmpty.signal();
            return true;
        } finally {
            lock.unlock();
        }
    }

    /** Marks clean EOS without discarding accepted items or requiring buffer space. */
    @Override
    public void complete() {
        lock.lock();
        try {
            if (terminal == null) {
                terminal = Terminal.COMPLETED;
                signalAllLocked();
            }
        } finally {
            lock.unlock();
        }
    }

    /** Marks terminal failure without discarding items accepted before the failure. */
    @Override
    public void fail(Throwable cause) {
        Objects.requireNonNull(cause, "cause");
        lock.lock();
        try {
            if (terminal == null) {
                terminal = Terminal.FAILED;
                failure = cause;
                signalAllLocked();
            }
        } finally {
            lock.unlock();
        }
    }

    /** Immediately drops buffered items and wakes every producer and consumer. */
    public void abort() {
        lock.lock();
        try {
            terminal = Terminal.ABORTED;
            failure = null;
            queue.clear();
            signalAllLocked();
        } finally {
            lock.unlock();
        }
    }

    /** Waits for the next item or a terminal state. */
    @Override
    public Optional<T> next() {
        lock.lock();
        try {
            while (queue.isEmpty() && terminal == null) {
                notEmpty.await();
            }
            return drainOrTerminal();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Interrupted while receiving from channel");
        } finally {
            lock.unlock();
        }
    }

    /** Waits up to the supplied duration; empty means timeout or clean EOS. */
    @Override
    public Optional<T> poll(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        long remaining = toNanosSaturated(timeout);
        lock.lock();
        try {
            while (queue.isEmpty() && terminal == null) {
                if (remaining <= 0) {
                    return Optional.empty();
                }
                remaining = notEmpty.awaitNanos(remaining);
            }
            return drainOrTerminal();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Interrupted while polling channel");
        } finally {
            lock.unlock();
        }
    }

    /** Returns the current number of buffered items waiting to be consumed. */
    public int size() {
        lock.lock();
        try {
            return queue.size();
        } finally {
            lock.unlock();
        }
    }

    /** Returns true only after a terminal state is observed and all preservable items are drained. */
    @Override
    public boolean isEnded() {
        lock.lock();
        try {
            return terminal != null && queue.isEmpty();
        } finally {
            lock.unlock();
        }
    }

    /** Consumer closure is an immediate abort, including removal of buffered items. */
    @Override
    public void close() {
        abort();
    }

    /** Removes one buffered item before exposing clean EOS, failure, or abortion. */
    private Optional<T> drainOrTerminal() {
        if (!queue.isEmpty()) {
            T item = queue.removeFirst();
            if (queue.size() < capacity) {
                /* Wake every producer so a cancelled winner cannot strand the next waiter. */
                notFull.signalAll();
            }
            return Optional.of(item);
        }
        if (terminal == Terminal.FAILED) {
            throw new CompletionException("Channel failed", failure);
        }
        if (terminal == Terminal.ABORTED) {
            throw new CancellationException("Channel was aborted");
        }
        return Optional.empty();
    }

    /** Producers cannot add to any terminal channel, including one with drainable items. */
    private void throwIfProducerEnded() {
        if (terminal == Terminal.ABORTED) {
            throw new CancellationException("Channel was aborted");
        }
        if (terminal == Terminal.FAILED) {
            throw new IllegalStateException("Channel failed", failure);
        }
        if (terminal == Terminal.COMPLETED) {
            throw new IllegalStateException("Channel is complete");
        }
    }

    /** Cancellation callbacks only signal conditions; they never run channel code under a wait. */
    private void signalAll() {
        lock.lock();
        try {
            signalAllLocked();
        } finally {
            lock.unlock();
        }
    }

    /** Wakes both sides because either side may be waiting for a state change. */
    private void signalAllLocked() {
        notEmpty.signalAll();
        notFull.signalAll();
    }

    /** Converts arbitrarily large durations to a safe nanosecond wait bound. */
    private static long toNanosSaturated(Duration timeout) {
        try {
            return timeout.toNanos();
        } catch (ArithmeticException tooLarge) {
            return Long.MAX_VALUE;
        }
    }
}
