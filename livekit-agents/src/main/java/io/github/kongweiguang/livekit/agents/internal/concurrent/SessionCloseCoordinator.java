/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.concurrent;

import io.github.kongweiguang.livekit.agents.SessionEvent;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Idempotent session-close owner with bounded task drainage and self-wait avoidance.
 *
 * <p>The owner callback performs loop-confined state transitions. This coordinator handles only
 * cross-thread close coordination, resource cleanup, and the single terminal future/event pair.
 */
public final class SessionCloseCoordinator {
    private static final Logger LOGGER = LoggerFactory.getLogger(SessionCloseCoordinator.class);

    private final String sessionName;
    private final SessionLoop loop;
    private final EventDispatcher events;
    private final TaskGroup tasks;
    private final Duration closeTimeout;
    private final Owner owner;
    private final AtomicBoolean closeStarted = new AtomicBoolean();
    private final CompletableFuture<Void> closedFuture = new CompletableFuture<>();

    /** Binds close coordination to one session's loop, tasks, events, timeout, and resource owner. */
    public SessionCloseCoordinator(
            String sessionName,
            SessionLoop loop,
            EventDispatcher events,
            TaskGroup tasks,
            Duration closeTimeout,
            Owner owner) {
        this.sessionName = Objects.requireNonNull(sessionName, "sessionName");
        this.loop = Objects.requireNonNull(loop, "loop");
        this.events = Objects.requireNonNull(events, "events");
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.closeTimeout = Objects.requireNonNull(closeTimeout, "closeTimeout");
        this.owner = Objects.requireNonNull(owner, "owner");
        if (closeTimeout.isNegative() || closeTimeout.isZero()) {
            throw new IllegalArgumentException("closeTimeout must be positive");
        }
    }

    /** Returns whether the atomic close transition has started. */
    public boolean isClosing() {
        return closeStarted.get();
    }

    /** Returns the single future completed after cleanup and terminal-event delivery. */
    public CompletableFuture<Void> closed() {
        return closedFuture;
    }

    /**
     * Runs cleanup once; callers on the loop or an owned task delegate to a close coordinator thread.
     * Concurrent external callers wait on the same future instead of repeating resource cleanup.
     */
    public void close() {
        if (!closeStarted.compareAndSet(false, true)) {
            if (!loop.isOnLoop() && !tasks.isOnTaskThread()) {
                closedFuture.join();
            }
            return;
        }
        owner.markClosing();

        if (loop.isOnLoop()) {
            loop.execute(owner::closeOnLoop);
            startCloseCoordinator();
            return;
        }
        try {
            Exceptions.join(loop.submit(() -> {
                owner.closeOnLoop();
                return null;
            }));
        } catch (Throwable failure) {
            owner.reportError(failure);
        }
        if (tasks.isOnTaskThread()) {
            startCloseCoordinator();
        } else {
            finishClose();
        }
    }

    /** Drains tasks and resources outside the loop and always resolves the terminal future/event. */
    private void finishClose() {
        try {
            try {
                Exceptions.join(loop.submit(() -> null));
            } catch (IllegalStateException closedLoop) {
                // The loop is already closed; remaining resource cleanup still proceeds.
            }
            try {
                tasks.closeAndAwait(closeTimeout);
            } catch (Throwable failure) {
                owner.reportError(failure);
            }
            for (Resource resource : owner.resources()) {
                closeIo(resource);
            }
        } catch (Throwable failure) {
            owner.reportError(failure);
        } finally {
            try {
                loop.close();
                if (!loop.awaitTermination(closeTimeout)) {
                    LOGGER.warn("{} loop outlived close timeout {}", sessionName, closeTimeout);
                }
            } catch (Throwable failure) {
                owner.reportError(failure);
            } finally {
                /*
                 * Deliver SessionClosed and drain the dispatcher before publishing closedFuture:
                 * callers that tear down listener-owned resources after awaiting closed() must not
                 * race the final event delivery.
                 */
                try {
                    events.emit(new SessionEvent.SessionClosed());
                } finally {
                    events.close();
                    if (!events.awaitTermination(closeTimeout)) {
                        LOGGER.warn("{} event dispatcher outlived close timeout {}",
                                sessionName, closeTimeout);
                    }
                    closedFuture.complete(null);
                }
            }
        }
    }

    /** Avoids self-wait when close originates on the loop or one of its owned tasks. */
    private void startCloseCoordinator() {
        Thread.ofVirtual().name(sessionName + "-close").start(this::finishClose);
    }

    /** Closes one resource independently so a failure cannot skip subsequent resources. */
    private void closeIo(Resource resource) {
        if (resource.resource() == null) {
            return;
        }
        try {
            resource.resource().close();
        } catch (Throwable failure) {
            LOGGER.warn("Failed to close {} for {}", resource.name(), sessionName, failure);
            owner.reportError(failure);
        }
    }

    /** Session callbacks and named resources required by the close coordinator. */
    public interface Owner {
        /** Sets the immediate generation fence before loop cleanup begins. */
        void markClosing();

        /** Performs loop-confined scheduler, engine, and state cleanup. */
        void closeOnLoop();

        /** Returns a fresh snapshot of nullable resources after owned tasks have drained. */
        List<Resource> resources();

        /** Publishes cleanup failures without interrupting the remaining close sequence. */
        void reportError(Throwable failure);
    }

    /** Named nullable resource; the record itself is non-null even when the resource is absent. */
    public record Resource(String name, AutoCloseable resource) {
        /** Retains a stable logging name while allowing headless null I/O. */
        public Resource {
            Objects.requireNonNull(name, "name");
        }
    }
}
