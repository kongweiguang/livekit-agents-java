/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.SpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionCloseCoordinator;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.EventDispatcher;
import io.github.kongweiguang.livekit.agents.internal.engine.SessionRuntimeState;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechScheduler;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/** Loop-side speech acceptance and automatic-reply fencing for one session. */
public final class SessionReplyScheduler {
    private final SessionLoop loop;
    private final SpeechScheduler speechScheduler;
    private final SessionRuntimeState runtimeState;
    private final EventDispatcher events;
    private final SessionCloseCoordinator closeCoordinator;

    public SessionReplyScheduler(
            SessionLoop loop,
            SpeechScheduler speechScheduler,
            SessionRuntimeState runtimeState,
            EventDispatcher events,
            SessionCloseCoordinator closeCoordinator) {
        this.loop = Objects.requireNonNull(loop, "loop");
        this.speechScheduler = Objects.requireNonNull(speechScheduler, "speechScheduler");
        this.runtimeState = Objects.requireNonNull(runtimeState, "runtimeState");
        this.events = Objects.requireNonNull(events, "events");
        this.closeCoordinator = Objects.requireNonNull(closeCoordinator, "closeCoordinator");
    }

    /** Accepts public speech with the same lifecycle and activity checks as the session facade. */
    public SpeechHandle schedule(
            String text,
            int priority,
            boolean allowInterruptions,
            Long expectedActivityGeneration,
            boolean generateReply) {
        return join(loop.submit(() -> {
            ensureOpen();
            ensureStarted();
            if (runtimeState.handoffInProgress()) {
                throw new IllegalStateException("Agent handoff is in progress");
            }
            if (expectedActivityGeneration != null
                    && expectedActivityGeneration.longValue() != runtimeState.activityGeneration()) {
                throw new IllegalStateException("Agent changed before the reply could start");
            }
            DefaultSpeechHandle handle = speechScheduler.schedule(new SpeechRequest(
                    text,
                    priority,
                    allowInterruptions,
                    runtimeState.activityGeneration(),
                    generateReply,
                    runtimeState.agent(),
                    runtimeState.chatContext()));
            events.emit(new SessionEvent.SpeechCreated(handle));
            return handle;
        }));
    }

    /** Drops stale automatic replies silently when close or handoff wins the race. */
    public void scheduleAutomatic(CommittedTurn turn) {
        join(loop.submit(() -> {
            if (closeCoordinator.isClosing()
                    || !runtimeState.started()
                    || runtimeState.handoffInProgress()
                    || runtimeState.activityGeneration() != turn.activityGeneration()) {
                return null;
            }
            DefaultSpeechHandle handle = speechScheduler.schedule(new SpeechRequest(
                    turn.message().content(),
                    0,
                    true,
                    turn.activityGeneration(),
                    true,
                    turn.agent(),
                    turn.chatContext()));
            events.emit(new SessionEvent.SpeechCreated(handle));
            return handle;
        }));
    }

    private void ensureOpen() {
        if (closeCoordinator.isClosing()) {
            throw new IllegalStateException("Session is closed");
        }
    }

    private void ensureStarted() {
        if (!runtimeState.started()) {
            throw new IllegalStateException("Session is not started");
        }
    }

    private static <T> T join(CompletableFuture<T> future) {
        try {
            return future.join();
        } catch (CompletionException failure) {
            return propagate(failure.getCause());
        }
    }

    private static <T> T propagate(Throwable failure) {
        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (failure instanceof Error error) {
            throw error;
        }
        throw new IllegalStateException(failure);
    }
}
