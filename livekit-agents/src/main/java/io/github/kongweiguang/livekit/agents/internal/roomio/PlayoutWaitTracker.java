/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.internal.roomio.AudioOutputTypes.PlayoutWait;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/** Generation-scoped playout waiters and the owner-confined cleared-cursor queue. */
final class PlayoutWaitTracker {
    private final Set<PlayoutWait> waiters = ConcurrentHashMap.newKeySet();
    private final List<ClearedPlayout> cleared = new ArrayList<>();

    PlayoutWait create(long generation, CompletableFuture<Void> barrier) {
        PlayoutWait waiter = new PlayoutWait(generation, barrier);
        waiters.add(waiter);
        return waiter;
    }

    Set<PlayoutWait> snapshot() {
        return Set.copyOf(waiters);
    }

    /** Snapshots every old waiter before its generation's native queue is cleared. */
    void deferCleared(long oldGeneration, long submittedSamples, long playedSamples) {
        for (PlayoutWait waiter : snapshot()) {
            if (waiter.requestedGeneration <= oldGeneration) {
                waiter.clearPending = true;
                waiter.targetSamples = Math.max(waiter.targetSamples, submittedSamples);
                cleared.add(new ClearedPlayout(
                        waiter, Math.min(waiter.targetSamples, playedSamples)));
            }
        }
    }

    void complete(PlayoutWait waiter, PlaybackFinishedEvent event) {
        if (waiter.done.compareAndSet(false, true)) {
            waiters.remove(waiter);
            waiter.future.complete(event);
        }
    }

    void completeExceptionally(PlayoutWait waiter, Throwable failure) {
        if (waiter.done.compareAndSet(false, true)) {
            waiters.remove(waiter);
            waiter.future.completeExceptionally(failure);
        }
    }

    /** Completes deferred waiters only after the owner's required clear/reconciliation step. */
    void completeCleared(Throwable failure, Function<Long, Duration> durationFactory) {
        List<ClearedPlayout> pending = List.copyOf(cleared);
        cleared.clear();
        for (ClearedPlayout clearedWaiter : pending) {
            if (failure == null) {
                long played = clearedWaiter.playedSamples;
                complete(clearedWaiter.waiter, new PlaybackFinishedEvent(
                        played, durationFactory.apply(played), true));
            } else {
                completeExceptionally(clearedWaiter.waiter, failure);
            }
        }
    }

    void failAll(Throwable failure) {
        for (PlayoutWait waiter : snapshot()) {
            completeExceptionally(waiter, failure);
        }
        waiters.clear();
        cleared.clear();
    }

    void clearCleared() {
        cleared.clear();
    }

    private static final class ClearedPlayout {
        private final PlayoutWait waiter;
        private final long playedSamples;

        private ClearedPlayout(PlayoutWait waiter, long playedSamples) {
            this.waiter = waiter;
            this.playedSamples = playedSamples;
        }
    }
}
