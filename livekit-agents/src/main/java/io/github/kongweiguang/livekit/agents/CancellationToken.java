/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Cooperative cancellation with explicit resource-abort hooks.
 *
 * <p>Implementations must be thread-safe. Closing a registration prevents a future callback when
 * cancellation has not already claimed it; listener failures never prevent other listeners from
 * running. A token does not interrupt threads by itself.
 */
public interface CancellationToken {

    boolean isCancelled();

    /** Throws {@link CancellationException} when cancellation has been requested. */
    default void throwIfCancelled() {
        if (isCancelled()) {
            throw new CancellationException("Operation cancelled");
        }
    }

    /**
     * Registers a resource-abort callback, running it immediately if already cancelled.
     *
     * <p>The returned registration closes without throwing and may be closed repeatedly.
     */
    Registration onCancel(Runnable listener);

    /** Returns a shared token that can never be cancelled. */
    static CancellationToken none() {
        return Source.NONE;
    }

    /** Creates an independent cancellation source and token. */
    static Source source() {
        return new Source();
    }

    /** A closeable callback registration with no checked exception. */
    interface Registration extends AutoCloseable {
        @Override
        void close();
    }

    /**
     * Mutable cancellation controller whose token view is safe to share with providers.
     *
     * <p>The source implements {@link CancellationToken} directly for concise try-with-resources
     * call sites; {@link #token()} makes the intended ownership direction explicit.
     */
    final class Source implements CancellationToken {
        private static final Logger LOGGER = LoggerFactory.getLogger(CancellationToken.class);
        private static final Registration NO_OP_REGISTRATION = () -> { };
        private static final CancellationToken NONE = new CancellationToken() {
            @Override
            public boolean isCancelled() {
                return false;
            }

            @Override
            public Registration onCancel(Runnable listener) {
                Objects.requireNonNull(listener, "listener");
                return NO_OP_REGISTRATION;
            }
        };

        private final ReentrantLock lock = new ReentrantLock();
        private final List<ListenerRegistration> listeners = new ArrayList<>();
        private boolean cancelled;

        public Source() {
        }

        /** Returns this source as a token, documenting that control remains with the caller. */
        public CancellationToken token() {
            return this;
        }

        /** Idempotently cancels the token and runs all claimed callbacks outside the state lock. */
        public void cancel() {
            List<Runnable> callbacks = new ArrayList<>();
            lock.lock();
            try {
                if (cancelled) {
                    return;
                }
                cancelled = true;
                for (ListenerRegistration registration : listeners) {
                    callbacks.add(registration.listener);
                    registration.listener = null;
                }
                listeners.clear();
            } finally {
                lock.unlock();
            }
            for (Runnable callback : callbacks) {
                runIsolated(callback);
            }
        }

        @Override
        public boolean isCancelled() {
            lock.lock();
            try {
                return cancelled;
            } finally {
                lock.unlock();
            }
        }

        @Override
        public Registration onCancel(Runnable listener) {
            Objects.requireNonNull(listener, "listener");
            lock.lock();
            try {
                if (!cancelled) {
                    ListenerRegistration registration = new ListenerRegistration(this, listener);
                    listeners.add(registration);
                    return registration;
                }
            } finally {
                lock.unlock();
            }
            runIsolated(listener);
            return NO_OP_REGISTRATION;
        }

        private static void runIsolated(Runnable callback) {
            try {
                callback.run();
            } catch (Throwable failure) {
                if (failure instanceof Error error && !(failure instanceof AssertionError)) {
                    throw error;
                }
                LOGGER.warn("Cancellation listener failed; continuing remaining listeners", failure);
            }
        }

        private static final class ListenerRegistration implements Registration {
            private final Source owner;
            private Runnable listener;

            private ListenerRegistration(Source owner, Runnable listener) {
                this.owner = owner;
                this.listener = listener;
            }

            @Override
            public void close() {
                owner.lock.lock();
                try {
                    if (listener != null) {
                        owner.listeners.remove(this);
                        listener = null;
                    }
                } finally {
                    owner.lock.unlock();
                }
            }
        }
    }
}
