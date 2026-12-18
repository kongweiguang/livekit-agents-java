/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/** Internal mutable records for the controllable audio-output fake. */
final class FakeAudioTypes {
    private FakeAudioTypes() {
    }

    static final class Generation {
        final List<Capture> captures = new ArrayList<>();
        long playedSamples;
        Duration playoutDuration = Duration.ZERO;
        boolean interrupted;
        CompletableFuture<Void> gate;
    }

    static final class Capture {
        final Generation owner;
        final AudioFrame frame;
        final CompletableFuture<Void> future = new CompletableFuture<>();
        volatile FakeClock.ScheduledTask task;
        boolean cleared;
        boolean done;
        Throwable failure;

        Capture(Generation owner, AudioFrame frame) {
            this.owner = owner;
            this.frame = frame;
        }
    }

    static final class PlayoutWaiter {
        final Generation owner;
        final List<Capture> targets;
        final CompletableFuture<PlaybackFinishedEvent> future = new CompletableFuture<>();

        PlayoutWaiter(Generation owner, List<Capture> targets) {
            this.owner = owner;
            this.targets = List.copyOf(targets);
        }
    }

    static final class ClearBarrier {
        final Generation oldGeneration;
        final long playedSamples;
        final Duration playoutDuration;
        final boolean hadInFlight;
        final CompletableFuture<PlaybackFinishedEvent> future = new CompletableFuture<>();
        final CompletableFuture<Void> gate = new CompletableFuture<>();
        volatile FakeClock.ScheduledTask timeoutTask;
        boolean done;
        boolean timedOut;

        ClearBarrier(
                Generation oldGeneration,
                long playedSamples,
                Duration playoutDuration,
                boolean hadInFlight) {
            this.oldGeneration = oldGeneration;
            this.playedSamples = playedSamples;
            this.playoutDuration = playoutDuration;
            this.hadInFlight = hadInFlight;
        }
    }
}
