/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import io.github.kongweiguang.livekit.agents.testing.FakeAudioTypes.ClearBarrier;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioTypes.Generation;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeoutException;

/** Barrier settlement algorithm for {@link FakeAudioOutput}; callers hold the fake's lock. */
final class FakeAudioBarrier {
    private FakeAudioBarrier() {
    }

    /** Host operations are invoked only while the fake output's monitor is held. */
    interface Host {
        boolean hasInFlight(Generation generation);

        void secondaryClear();

        void removeBarrier(ClearBarrier barrier);
    }

    static List<Runnable> settle(Host host, ClearBarrier barrier) {
        List<Runnable> completions = new ArrayList<>();
        if (barrier.done || host.hasInFlight(barrier.oldGeneration)) {
            return completions;
        }
        barrier.done = true;
        host.removeBarrier(barrier);
        if (barrier.timeoutTask != null) {
            barrier.timeoutTask.cancel();
        }
        if (barrier.hadInFlight) {
            host.secondaryClear();
        }
        if (barrier.timedOut) {
            TimeoutException failure = new TimeoutException("Audio clear barrier timed out");
            completions.add(() -> barrier.future.completeExceptionally(failure));
            completions.add(() -> barrier.gate.completeExceptionally(failure));
        } else {
            PlaybackFinishedEvent event = new PlaybackFinishedEvent(
                    barrier.playedSamples, barrier.playoutDuration, true);
            completions.add(() -> barrier.future.complete(event));
            completions.add(() -> barrier.gate.complete(null));
        }
        return completions;
    }

    static List<Runnable> timeout(Host host, ClearBarrier barrier) {
        List<Runnable> completions = new ArrayList<>();
        if (barrier.done) {
            return completions;
        }
        barrier.done = true;
        barrier.timedOut = true;
        host.removeBarrier(barrier);
        if (barrier.hadInFlight) {
            /* The failed gate remains closed, so late old audio can never mix with replacement. */
            host.secondaryClear();
        }
        TimeoutException failure = new TimeoutException("Audio clear barrier timed out");
        completions.add(() -> barrier.future.completeExceptionally(failure));
        completions.add(() -> barrier.gate.completeExceptionally(failure));
        return completions;
    }
}
