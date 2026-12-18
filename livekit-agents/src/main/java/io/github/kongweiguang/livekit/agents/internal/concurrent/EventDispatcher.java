/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.concurrent;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Serial, off-loop delivery lane for session events.
 *
 * <p>A slow listener can delay later notifications but never the session loop. Listener failures
 * are isolated per callback, and removing a registration affects only that listener.
 */
public final class EventDispatcher implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(EventDispatcher.class);

    private final ExecutorService executor;
    private final CopyOnWriteArrayList<ListenerRegistration> listeners =
            new CopyOnWriteArrayList<>();
    private final AtomicBoolean closed = new AtomicBoolean();

    /** Creates a serial virtual-thread delivery lane. */
    public EventDispatcher(String name) {
        Objects.requireNonNull(name, "name");
        this.executor = Executors.newSingleThreadExecutor(
                runnable -> Thread.ofVirtual().name(name).unstarted(runnable));
    }

    /** Registers a listener, or rejects registration after dispatcher closure has begun. */
    public CancellationToken.Registration onEvent(Consumer<SessionEvent> listener) {
        Objects.requireNonNull(listener, "listener");
        if (closed.get()) {
            throw new IllegalStateException("Event dispatcher is closed");
        }
        ListenerRegistration registration = new ListenerRegistration(listener);
        listeners.add(registration);
        if (closed.get() && listeners.remove(registration)) {
            throw new IllegalStateException("Event dispatcher is closed");
        }
        return registration;
    }

    /** Enqueues one event for the listener snapshot present at emission time. */
    public void emit(SessionEvent event) {
        Objects.requireNonNull(event, "event");
        if (closed.get()) {
            return;
        }
        List<ListenerRegistration> snapshot = List.copyOf(listeners);
        if (snapshot.isEmpty()) {
            return;
        }
        try {
            executor.execute(() -> deliver(event, snapshot));
        } catch (RejectedExecutionException rejected) {
            if (!closed.get()) {
                LOGGER.warn("Event delivery rejected while dispatcher is active", rejected);
            }
        }
    }

    /** Stops new emissions while allowing already queued events to finish. */
    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            listeners.clear();
            executor.shutdown();
        }
    }

    /**
     * Waits for already accepted events to finish delivery.
     *
     * <p>Close coordination uses this barrier so a terminal event reaches listeners before the
     * session's public {@code closed()} future completes. The timeout bounds a slow or blocked
     * listener without delaying shutdown indefinitely.
     */
    public boolean awaitTermination(Duration timeout) {
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative()) {
            throw new IllegalArgumentException("timeout must not be negative");
        }
        try {
            return executor.awaitTermination(timeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    /** Runs every claimed callback even when earlier listeners fail. */
    private void deliver(SessionEvent event, List<ListenerRegistration> snapshot) {
        for (ListenerRegistration registration : snapshot) {
            try {
                registration.listener.accept(event);
            } catch (Throwable failure) {
                LOGGER.warn("Session event listener failed; continuing delivery", failure);
            }
        }
    }

    /** Removal is idempotent and does not disturb any other registration. */
    private final class ListenerRegistration implements CancellationToken.Registration {
        private final Consumer<SessionEvent> listener;

        private ListenerRegistration(Consumer<SessionEvent> listener) {
            this.listener = listener;
        }

        @Override
        public void close() {
            listeners.remove(this);
        }
    }
}
