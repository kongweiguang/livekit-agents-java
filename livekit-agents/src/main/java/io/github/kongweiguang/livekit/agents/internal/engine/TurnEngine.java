/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.engine;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallOutputItem;
import io.github.kongweiguang.livekit.agents.internal.concurrent.EventDispatcher;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Internal seam between session control and deterministic Phase 1 or streaming Phase 3 engines.
 *
 * <p>All callbacks except {@link #executeSpeech} and {@link #interruptActiveSpeech} run on the
 * session loop. Those two execution callbacks run on owned virtual threads and must fence every
 * result back onto the loop with activity and speech generations.
 */
public interface TurnEngine extends AutoCloseable {

    /** Starts an engine without performing blocking I/O on the session loop. */
    void start(
            Context context,
            Agent agent,
            AudioInput audioInput,
            AudioOutput audioOutput,
            TextOutput textOutput);

    /** Executes one authorized speech on an owned virtual thread. */
    void executeSpeech(
            DefaultSpeechHandle handle, SpeechRequest request, CancellationToken cancellationToken);

    /** Runs output-specific interruption work off-loop after the handle has been interrupted. */
    void interruptActiveSpeech(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken);

    /** Records the latest final user text and publishes the corresponding input notification. */
    void onUserTextInput(String text);

    /** Commits the pending user message, returning null when no input is pending. */
    CommittedTurn commitUserTurn();

    /** Drops uncommitted input without mutating immutable history snapshots. */
    void clearUserTurn();

    /** Fences input and cancels pending semantic work at handoff start. */
    default void onHandoffStarted() {
    }

    /** Changes the agent generation and drops input belonging to the previous activity. */
    void onAgentChanged(Agent agent, long activityGeneration);

    /** Stops accepting engine work; idempotent and non-blocking. */
    @Override
    void close();

    /** Session services exposed to engines without widening the public facade. */
    interface Context {
        /** Returns the serial owner used for generation-checked result delivery. */
        SessionLoop loop();

        /** Returns the off-loop event delivery lane. */
        EventDispatcher events();

        /** Returns the current agent snapshot. */
        Agent agent();

        /** Returns the current immutable history snapshot. */
        ChatContext chatContext();

        /** Returns the loop-owned activity generation. */
        long activityGeneration();

        /** Tests both generations on the session loop. */
        boolean isCurrent(long activityGeneration, long speechGeneration);

        /** Publishes an agent state only when both supplied generations remain current. */
        void transitionAgentState(
                AgentState state, long activityGeneration, long speechGeneration);

        /** Publishes remote-user state on the session loop. */
        void transitionUserState(UserState state);

        /** Appends a user message only when the activity generation remains current. */
        boolean commitUserMessage(ChatMessage message, long activityGeneration);

        /** Appends assistant history only for a live handle and matching generations. */
        boolean commitAssistantMessage(
                DefaultSpeechHandle handle, SpeechRequest request, ChatMessage message);

        /** Appends the exact non-empty prefix after an interruption barrier, if still current. */
        default boolean commitInterruptedAssistantMessage(
                DefaultSpeechHandle handle, SpeechRequest request, ChatMessage message) {
            return false;
        }

        /** Appends a tool-step preamble and function calls atomically, returning the new snapshot. */
        default ChatContext commitToolRequest(
                DefaultSpeechHandle handle,
                SpeechRequest request,
                String assistantPreamble,
                List<FunctionCallItem> calls) {
            return null;
        }

        /** Appends ordered tool outputs and emits their execution event, returning the new snapshot. */
        default ChatContext commitToolOutputs(
                DefaultSpeechHandle handle,
                SpeechRequest request,
                List<FunctionCallOutputItem> outputs,
                List<SessionEvent.FunctionToolExecution> executions) {
            return null;
        }

        /** Interrupts active speech and returns its barrier/prefix-commit completion. */
        default CompletableFuture<Void> interruptCurrentSpeech() {
            return CompletableFuture.completedFuture(null);
        }
    }

    /** Immutable user-turn data captured for an off-loop agent hook. */
    record CommittedTurn(
            Agent agent,
            ChatMessage message,
            ChatContext chatContext,
            long activityGeneration) {
        /** Keeps hook snapshots self-contained and immutable. */
        public CommittedTurn {
            Objects.requireNonNull(agent, "agent");
            Objects.requireNonNull(message, "message");
            Objects.requireNonNull(chatContext, "chatContext");
            if (activityGeneration < 0) {
                throw new IllegalArgumentException("activityGeneration must not be negative");
            }
        }
    }
}
