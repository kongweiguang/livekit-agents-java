/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.SpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.concurrent.EventDispatcher;
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionCloseCoordinator;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.engine.SessionRuntimeState;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechScheduler;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import java.util.Objects;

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
        return Exceptions.join(loop.submit(() -> {
            ensureScheduleAllowed(expectedActivityGeneration);
            DefaultSpeechHandle handle = speechScheduler.schedule(new SpeechRequest(
                    text,
                    priority,
                    allowInterruptions,
                    runtimeState.activityGeneration(),
                    generateReply,
                    runtimeState.agent(),
                    null));
            events.emit(new SessionEvent.SpeechCreated(handle));
            return handle;
        }));
    }

    /** Accepts externally streamed text under the same generation and status fences as say(). */
    public SpeechHandle schedule(
            AsyncStream<String> textStream,
            int priority,
            boolean allowInterruptions,
            Long expectedActivityGeneration) {
        Objects.requireNonNull(textStream, "textStream");
        return Exceptions.join(loop.submit(() -> {
            ensureScheduleAllowed(expectedActivityGeneration);
            DefaultSpeechHandle handle = speechScheduler.schedule(new SpeechRequest(
                    textStream,
                    priority,
                    allowInterruptions,
                    runtimeState.activityGeneration(),
                    runtimeState.agent(),
                    null));
            events.emit(new SessionEvent.SpeechCreated(handle));
            return handle;
        }));
    }

    /** Drops stale automatic replies silently when close or handoff wins the race. */
    public void scheduleAutomatic(CommittedTurn turn) {
        scheduleAutomatic(turn, (PreemptiveGeneration.SpeculativeMatch) null);
    }

    /**
     * Drops stale automatic replies silently when close or handoff wins the race, closing any
     * attached speculative LLM stream so rejected turns never leak resources.
     */
    public void scheduleAutomatic(CommittedTurn turn, AsyncStream<LlmChunk> speculativeLlmStream) {
        boolean scheduled = Exceptions.join(loop.submit(() -> {
            if (closeCoordinator.isClosing()
                    || !runtimeState.started()
                    || runtimeState.handoffInProgress()
                    || runtimeState.activityGeneration() != turn.activityGeneration()) {
                return false;
            }
            DefaultSpeechHandle handle = speechScheduler.schedule(new SpeechRequest(
                    turn.message().content(),
                    null,
                    0,
                    true,
                    turn.activityGeneration(),
                    true,
                    turn.agent(),
                    null,
                    speculativeLlmStream));
            events.emit(new SessionEvent.SpeechCreated(handle));
            return true;
        }));
        if (!scheduled && speculativeLlmStream != null) {
            closeQuietly(speculativeLlmStream);
        }
    }

    /**
     * Schedules an automatic reply carrying an immutable {@link PreemptiveGeneration.SpeculativeMatch}
     * so {@code SpeechRun} can revalidate immediately before consuming the speculative stream (P1-11).
     */
    public void scheduleAutomatic(
            CommittedTurn turn, PreemptiveGeneration.SpeculativeMatch speculativeMatch) {
        boolean scheduled = Exceptions.join(loop.submit(() -> {
            if (closeCoordinator.isClosing()
                    || !runtimeState.started()
                    || runtimeState.handoffInProgress()
                    || runtimeState.activityGeneration() != turn.activityGeneration()) {
                return false;
            }
            DefaultSpeechHandle handle = speechScheduler.schedule(new SpeechRequest(
                    turn.message().content(),
                    null,
                    0,
                    true,
                    turn.activityGeneration(),
                    true,
                    turn.agent(),
                    null,
                    null,
                    speculativeMatch));
            events.emit(new SessionEvent.SpeechCreated(handle));
            return true;
        }));
        if (!scheduled && speculativeMatch != null) {
            closeQuietly(speculativeMatch.stream());
        }
    }

    private static void closeQuietly(AutoCloseable closeable) {
        try {
            closeable.close();
        } catch (Throwable ignored) {
            // Speculative teardown is best-effort.
        }
    }

    private void ensureScheduleAllowed(Long expectedActivityGeneration) {
        ensureOpen();
        ensureStarted();
        if (runtimeState.handoffInProgress()) {
            throw new IllegalStateException("Agent handoff is in progress");
        }
        if (expectedActivityGeneration != null
                && expectedActivityGeneration.longValue() != runtimeState.activityGeneration()) {
            throw new IllegalStateException("Agent changed before the reply could start");
        }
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
}
