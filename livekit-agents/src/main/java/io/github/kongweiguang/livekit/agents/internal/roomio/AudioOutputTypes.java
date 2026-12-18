/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

/** Small mutable records shared by the native output owner and its playout tracker. */
final class AudioOutputTypes {
    private AudioOutputTypes() {
    }

    /** Atomic generation/barrier pair captured by callers and replaced by clear/close. */
    record GenerationRequest(long generation, CompletableFuture<Void> barrier) {
    }

    /** One caller frame/flush and all native submissions produced from it. */
    static final class CaptureCommand {
        final AudioFrame frame;
        final boolean flush;
        final long requestedGeneration;
        final CompletableFuture<Void> barrier;
        final CompletableFuture<Void> future = new CompletableFuture<>();
        final AtomicBoolean done = new AtomicBoolean();
        int remaining;
        Throwable failure;

        CaptureCommand(
                AudioFrame frame,
                boolean flush,
                long requestedGeneration,
                CompletableFuture<Void> barrier) {
            this.frame = frame;
            this.flush = flush;
            this.requestedGeneration = requestedGeneration;
            this.barrier = barrier;
        }
    }

    /** Identity-based in-flight native submission used for second-clear reconciliation. */
    static final class NativeCapture {
        final CaptureCommand capture;
        final long generation;
        final long samples;

        NativeCapture(CaptureCommand capture, long generation, long samples) {
            this.capture = capture;
            this.generation = generation;
            this.samples = samples;
        }
    }

    /** Mutable state for one generation-scoped playout waiter. */
    static final class PlayoutWait {
        final long requestedGeneration;
        final CompletableFuture<Void> barrier;
        final CompletableFuture<PlaybackFinishedEvent> future = new CompletableFuture<>();
        final AtomicBoolean done = new AtomicBoolean();
        volatile boolean clearPending;
        long targetSamples;

        PlayoutWait(long requestedGeneration, CompletableFuture<Void> barrier) {
            this.requestedGeneration = requestedGeneration;
            this.barrier = barrier;
        }
    }
}
