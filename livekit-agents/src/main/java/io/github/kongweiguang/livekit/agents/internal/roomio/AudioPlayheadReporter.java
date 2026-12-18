/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import java.time.Duration;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Thread-safe monotonic playhead snapshots and non-blocking listener registration. */
final class AudioPlayheadReporter {
    private static final Logger LOGGER = LoggerFactory.getLogger(AudioPlayheadReporter.class);

    private final Set<Consumer<Duration>> listeners = ConcurrentHashMap.newKeySet();
    private volatile long playedSamples;
    private volatile Duration playedDuration = Duration.ZERO;
    private volatile boolean closed;

    Duration playedDuration() {
        return playedDuration;
    }

    long playedSamples() {
        return playedSamples;
    }

    AutoCloseable onPlayhead(Consumer<Duration> listener) {
        Objects.requireNonNull(listener, "listener");
        if (closed) {
            return () -> { };
        }
        listeners.add(listener);
        return () -> listeners.remove(listener);
    }

    /** Updates the estimate without ever rewinding the current generation's cursor. */
    void update(long submitted, long failed, double queuedSeconds, int sampleRate) {
        long queuedSamples = Math.max(0, Math.round(queuedSeconds * sampleRate));
        long played = Math.max(0, submitted - failed - queuedSamples);
        snapshot(played, sampleRate);
    }

    /** Captures a cursor before a clear and returns the monotonic sample position retained. */
    long snapshot(long played, int sampleRate) {
        if (played > playedSamples) {
            playedSamples = played;
            playedDuration = durationOfSamples(playedSamples, sampleRate);
        }
        return playedSamples;
    }

    void reset() {
        playedSamples = 0;
        playedDuration = Duration.ZERO;
    }

    void publish() {
        for (Consumer<Duration> listener : listeners) {
            publish(listener);
        }
    }

    void publish(Consumer<Duration> listener) {
        if (closed || !listeners.contains(listener)) {
            return;
        }
        try {
            listener.accept(playedDuration);
        } catch (Throwable failure) {
            LOGGER.warn("Audio playhead listener failed", failure);
        }
    }

    void close() {
        closed = true;
        listeners.clear();
    }

    private static Duration durationOfSamples(long samples, int sampleRate) {
        return Duration.ofNanos(Math.round(samples * 1_000_000_000.0 / sampleRate));
    }
}
