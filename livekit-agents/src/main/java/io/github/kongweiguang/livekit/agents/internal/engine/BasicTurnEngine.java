/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.engine;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

/**
 * Deterministic text-only engine for provider-free and manual sessions.
 *
 * <p>Speech execution blocks only on owned virtual threads. State and immutable history mutations
 * return to the session loop and are accepted only for the original activity/speech generations.
 * Audio and provider streaming remain behind the pipeline engine seam.
 */
public final class BasicTurnEngine implements TurnEngine {
    private Context context;
    private volatile TextOutput textOutput;
    private volatile boolean closed;
    private Agent agent;
    private long activityGeneration;
    private String pendingUserInput;

    /** Captures loop-owned services and nullable output without opening provider streams. */
    @Override
    public void start(
            Context context,
            Agent agent,
            AudioInput audioInput,
            AudioOutput audioOutput,
            TextOutput textOutput) {
        this.context = Objects.requireNonNull(context, "context");
        this.agent = Objects.requireNonNull(agent, "agent");
        this.textOutput = textOutput;
        this.activityGeneration = context.activityGeneration();
        this.pendingUserInput = null;
        this.closed = false;
    }

    /**
     * Emits SPEAKING, sends text when an output exists, commits assistant history, then emits
     * LISTENING. Every result is rechecked on the loop so interruption and handoff win cleanly.
     */
    @Override
    public void executeSpeech(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken) {
        Objects.requireNonNull(handle, "handle");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        if (handle.isDone()) {
            return;
        }
        if (closed) {
            handle.interrupt();
            return;
        }
        cancellationToken.throwIfCancelled();
        if (!markSpeaking(handle, request, cancellationToken)) {
            handle.interrupt();
            return;
        }

        try {
            sendText(handle, request, cancellationToken);
            commitAssistant(handle, request, cancellationToken);
        } finally {
            markListening(request, handle);
        }
    }

    /** Cancellation is carried by the child token; the scheduler owns output barriers. */
    @Override
    public void interruptActiveSpeech(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken) {
        // The scheduler cancels the execution token before invoking this off-loop callback.
    }

    /** Replaces pending input with the latest final transcript and marks the user as speaking. */
    @Override
    public void onUserTextInput(String text) {
        Objects.requireNonNull(text, "text");
        ensureLoopAndOpen();
        pendingUserInput = text;
        context.transitionUserState(UserState.SPEAKING);
        context.events().emit(new SessionEvent.UserInputTranscribed(text, true));
    }

    /** Appends one immutable user snapshot and clears only the uncommitted input buffer. */
    @Override
    public CommittedTurn commitUserTurn() {
        ensureLoopAndOpen();
        if (pendingUserInput == null) {
            return null;
        }
        ChatMessage message = ChatMessage.user(pendingUserInput);
        long committedGeneration = activityGeneration;
        if (!context.commitUserMessage(message, committedGeneration)) {
            return null;
        }
        pendingUserInput = null;
        context.transitionUserState(UserState.LISTENING);
        return new CommittedTurn(agent, message, context.chatContext(), committedGeneration);
    }

    /** Clears pending input so a later generateReply cannot accidentally reuse stale text. */
    @Override
    public void clearUserTurn() {
        ensureLoopAndOpen();
        pendingUserInput = null;
        context.transitionUserState(UserState.LISTENING);
    }

    /** Swaps loop-owned agent metadata and isolates pending input from the previous activity. */
    @Override
    public void onAgentChanged(Agent agent, long activityGeneration) {
        ensureLoopAndOpen();
        this.agent = Objects.requireNonNull(agent, "agent");
        if (activityGeneration < 0) {
            throw new IllegalArgumentException("activityGeneration must not be negative");
        }
        this.activityGeneration = activityGeneration;
        this.pendingUserInput = null;
    }

    /** Prevents new work while allowing already running tasks to observe their cancellation token. */
    @Override
    public void close() {
        closed = true;
        pendingUserInput = null;
        textOutput = null;
    }

    /** Publishes SPEAKING only if cancellation, interruption, and generation checks all pass. */
    private boolean markSpeaking(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken) {
        try {
            return context.loop().submit(() -> {
                if (handle.isDone()
                        || cancellationToken.isCancelled()
                        || !context.isCurrent(
                                request.activityGeneration(), handle.generation())) {
                    return false;
                }
                context.transitionAgentState(
                        AgentState.SPEAKING, request.activityGeneration(), handle.generation());
                return true;
            }).join();
        } catch (IllegalStateException closedLoop) {
            return false;
        }
    }

    /** Sends outside the loop and races the output future against cooperative cancellation. */
    private void sendText(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken) {
        TextOutput output = textOutput;
        if (output == null || handle.isDone()) {
            return;
        }
        CompletableFuture<Void> send = new CompletableFuture<>();
        CancellationToken.Registration registration = cancellationToken.onCancel(
                () -> send.completeExceptionally(new CancellationException("Speech interrupted")));
        try {
            cancellationToken.throwIfCancelled();
            if (handle.isDone()) {
                return;
            }
            CompletableFuture<Void> outputFuture = output.sendText(request.text());
            outputFuture.whenComplete((ignored, failure) -> {
                if (failure == null) {
                    send.complete(null);
                } else {
                    send.completeExceptionally(failure);
                }
            });
            send.join();
        } catch (CompletionException failure) {
            if (!cancellationToken.isCancelled() && !handle.isInterrupted()) {
                throw failure;
            }
        } finally {
            registration.close();
        }
    }

    /** Commits a full assistant message only after output succeeds and all fences still match. */
    private void commitAssistant(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken) {
        if (handle.isDone() || cancellationToken.isCancelled()) {
            return;
        }
        try {
            boolean committed = context.loop().submit(() -> {
                if (cancellationToken.isCancelled() || handle.isDone()) {
                    return false;
                }
                return context.commitAssistantMessage(
                        handle, request, ChatMessage.assistant(request.text()));
            }).join();
            if (!committed) {
                handle.interrupt();
            }
        } catch (IllegalStateException closedLoop) {
            // A stale result is interrupted rather than being reported as successfully completed.
            handle.interrupt();
        }
    }

    /** Returns to LISTENING only for the same generations, never over a newer agent or speech. */
    private void markListening(SpeechRequest request, DefaultSpeechHandle handle) {
        try {
            context.loop().submit(() -> {
                if (context.isCurrent(request.activityGeneration(), handle.generation())) {
                    context.transitionAgentState(
                            AgentState.LISTENING, request.activityGeneration(), handle.generation());
                }
                return null;
            }).join();
        } catch (IllegalStateException closedLoop) {
            // The session is already terminal, so there is no state left to transition.
        }
    }

    /** Internal callbacks are loop-confined; execution callbacks intentionally do not use this check. */
    private void ensureLoopAndOpen() {
        if (closed) {
            throw new IllegalStateException("Turn engine is closed");
        }
        if (context == null || !context.loop().isOnLoop()) {
            throw new IllegalStateException("Turn engine callback must run on the session loop");
        }
    }
}
