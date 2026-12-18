/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * One scheduled speech with an idempotent interruption contract.
 *
 * <p>Higher numeric priorities preempt lower ones. Implementations guarantee exactly one terminal
 * transition: {@link #awaitDone()} always completes, and {@link #awaitPlayout()} completes after
 * the output barrier even when speech is interrupted.
 */
public interface SpeechHandle {
    String id();

    int priority();

    boolean allowInterruptions();

    /** True while accepted by the scheduler and not yet in a terminal state. */
    boolean isScheduled();

    boolean isInterrupted();

    boolean isDone();

    Optional<Throwable> error();

    /** Returns true only for the call that changes this speech to interrupted. */
    boolean interrupt();

    CompletableFuture<Void> awaitDone();

    CompletableFuture<Void> awaitPlayout();
}
