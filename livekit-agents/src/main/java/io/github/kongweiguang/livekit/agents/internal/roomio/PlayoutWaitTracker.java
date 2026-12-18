/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;

/** Owner-confined playout waiters and the deferred cleared-cursor queue. */
final class PlayoutWaitTracker {
    private final List<PlayoutWait> waiters = new ArrayList<>();
    private final List<ClearedPlayout> cleared = new ArrayList<>();

    /** Registers a waiter; callers must be on the single audio owner thread. */
    PlayoutWait create(long generation, CompletableFuture<PlaybackFinishedEvent> future) {
        PlayoutWait waiter = new PlayoutWait(generation, future);
        waiters.add(waiter);
        return waiter;
    }

    /** Snapshots every old waiter before its generation's native queue is cleared. */
    void deferCleared(long oldGeneration, long submittedSamples, long playedSamples) {
        for (PlayoutWait waiter : List.copyOf(waiters)) {
            if (waiter.requestedGeneration <= oldGeneration) {
                waiter.clearPending = true;
                waiter.targetSamples = Math.max(waiter.targetSamples, submittedSamples);
                cleared.add(new ClearedPlayout(
                        waiter, Math.min(waiter.targetSamples, playedSamples)));
            }
        }
    }

    void complete(PlayoutWait waiter, PlaybackFinishedEvent event) {
        if (!waiter.done) {
            waiter.done = true;
            waiters.remove(waiter);
            waiter.future.complete(event);
        }
    }

    void completeExceptionally(PlayoutWait waiter, Throwable failure) {
        if (!waiter.done) {
            waiter.done = true;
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
        for (PlayoutWait waiter : List.copyOf(waiters)) {
            completeExceptionally(waiter, failure);
        }
        waiters.clear();
        cleared.clear();
    }

    /** One generation-scoped playout waiter mutated only by the output owner. */
    static final class PlayoutWait {
        final long requestedGeneration;
        final CompletableFuture<PlaybackFinishedEvent> future;
        boolean done;
        boolean clearPending;
        long targetSamples;

        PlayoutWait(long requestedGeneration, CompletableFuture<PlaybackFinishedEvent> future) {
            this.requestedGeneration = requestedGeneration;
            this.future = future;
        }
    }

    private record ClearedPlayout(PlayoutWait waiter, long playedSamples) {
    }
}
