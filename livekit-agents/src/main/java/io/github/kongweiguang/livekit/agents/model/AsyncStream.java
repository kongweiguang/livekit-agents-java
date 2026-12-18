/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.model;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import java.time.Duration;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Single-consumer asynchronous stream with explicit end-of-stream and ownership.
 *
 * <p>{@link #next()} waits for an item or terminal state; {@link #poll(Duration)} bounds that
 * wait. Empty means no item is currently available or the stream has ended, as distinguished by
 * {@link #isEnded()}. Implementations must wake blocked consumers and producers on {@link #close()}
 * and must drain already accepted items before reporting a completed stream as ended.
 */
public interface AsyncStream<T> extends AutoCloseable, Iterable<T> {

    Optional<T> next();

    Optional<T> poll(Duration timeout);

    boolean isEnded();

    @Override
    void close();

    /**
     * Push-based bounded channel that implements this stream contract.
     *
     * <p>This is the primary bridge for external agent frameworks: producers push tokens or
     * events from any thread while the runtime consumes the same object as an {@link AsyncStream}.
     * Bounded capacity preserves backpressure and lets {@link #send(Object, CancellationToken)}
     * wake promptly on cancellation without polling.
     */
    interface Channel<T> extends AsyncStream<T> {
        /** Appends an item, waiting while full and honoring the supplied cancellation token. */
        void send(T item, CancellationToken token);

        /** Appends an item only when capacity remains and the channel has not terminated. */
        boolean trySend(T item);

        /** Signals clean end-of-stream after all previously accepted items are drained. */
        void complete();

        /** Signals terminal failure after all previously accepted items are drained. */
        void fail(Throwable error);

        /** Immediately aborts the channel, dropping buffered items and waking all waiters. */
        @Override
        void close();
    }

    /** Returns an in-memory stream over an immutable copy of {@code items}. */
    static <T> AsyncStream<T> of(List<? extends T> items) {
        Objects.requireNonNull(items, "items");
        return new ListAsyncStream<>(List.copyOf(items));
    }

    static <T> AsyncStream<T> empty() {
        return new ListAsyncStream<>(List.of());
    }

    /**
     * Creates a bounded multi-producer, single-consumer channel backed by lock/condition waits.
     *
     * <p>Capacity is validated eagerly so misconfiguration fails at construction rather than on a
     * producer thread. The channel uses {@link java.util.concurrent.locks.ReentrantLock} rather
     * than monitors so blocking waits on virtual threads do not pin carrier threads.
     */
    static <T> Channel<T> channel(int capacity) {
        return new AsyncChannel<>(capacity);
    }

    /** Consumes this single-consumer stream; calling iterator more than once is not supported. */
    @Override
    default Iterator<T> iterator() {
        return new Iterator<>() {
            private Optional<T> next = Optional.empty();
            private boolean fetched;
            private boolean finished;

            private void fetch() {
                if (fetched || finished) {
                    return;
                }
                next = AsyncStream.this.next();
                fetched = true;
                if (next.isEmpty()) {
                    finished = true;
                }
            }

            @Override
            public boolean hasNext() {
                fetch();
                return next.isPresent();
            }

            @Override
            public T next() {
                fetch();
                if (next.isEmpty()) {
                    throw new NoSuchElementException("Stream has ended");
                }
                T value = next.get();
                next = Optional.empty();
                fetched = false;
                return value;
            }
        };
    }
}

/** Immediate in-memory implementation; blocking operations never wait because no producer exists. */
final class ListAsyncStream<T> implements AsyncStream<T> {
    private final List<T> items;
    private final ReentrantLock lock = new ReentrantLock();
    private int index;
    private boolean closed;

    ListAsyncStream(List<T> items) {
        this.items = items;
    }

    @Override
    public Optional<T> next() {
        lock.lock();
        try {
            if (closed || index >= items.size()) {
                return Optional.empty();
            }
            return Optional.of(items.get(index++));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Optional<T> poll(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        return next();
    }

    @Override
    public boolean isEnded() {
        lock.lock();
        try {
            return closed || index >= items.size();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() {
        lock.lock();
        try {
            closed = true;
        } finally {
            lock.unlock();
        }
    }
}
