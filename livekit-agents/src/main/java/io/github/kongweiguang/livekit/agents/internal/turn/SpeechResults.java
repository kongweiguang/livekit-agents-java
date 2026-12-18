/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallOutputItem;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import java.util.List;
import java.util.Objects;

/** Returns worker results to the session loop with activity/speech generation fencing. */
public final class SpeechResults {
    private final TurnEngine.Context context;

    public SpeechResults(TurnEngine.Context context) {
        this.context = Objects.requireNonNull(context, "context");
    }

    /** Publishes a worker state only while its handle, token, and both generations remain current. */
    public boolean transition(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            CancellationToken cancellationToken,
            AgentState state) {
        try {
            return context.loop().submit(() -> {
                if (handle.isDone()
                        || cancellationToken.isCancelled()
                        || !context.isCurrent(request.activityGeneration(), handle.generation())) {
                    return false;
                }
                context.transitionAgentState(
                        state, request.activityGeneration(), handle.generation());
                return true;
            }).join();
        } catch (IllegalStateException closedLoop) {
            return false;
        }
    }

    /** Commits one assistant message or interrupts the handle when its generation is stale. */
    public void commitAssistant(
            DefaultSpeechHandle handle, SpeechRequest request, String assistantText) {
        try {
            boolean committed = context.loop().submit(() -> {
                DefaultSpeechHandle.State state = handle.state();
                if (state != DefaultSpeechHandle.State.RUNNING
                        && state != DefaultSpeechHandle.State.COMPLETED) {
                    return false;
                }
                return context.commitAssistantMessage(
                        handle, request, ChatMessage.assistant(assistantText));
            }).join();
            if (!committed) {
                handle.interrupt();
            }
        } catch (IllegalStateException closedLoop) {
            handle.interrupt();
        }
    }

    /** Commits only the synchronizer's non-empty interrupted prefix with both generation fences. */
    public void commitInterruptedAssistant(
            DefaultSpeechHandle handle, SpeechRequest request, String committedText) {
        if (committedText.isEmpty()) {
            return;
        }
        try {
            context.loop().submit(() -> {
                if (!handle.isInterrupted()) {
                    return false;
                }
                return context.commitInterruptedAssistantMessage(
                        handle, request, ChatMessage.assistant(committedText));
            }).join();
        } catch (IllegalStateException closedLoop) {
            // Session close wins; no late history mutation is permitted.
        }
    }

    /** Commits a tool-step request batch on the loop or returns null when fenced out. */
    public ChatContext commitToolRequest(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            String assistantPreamble,
            List<FunctionCallItem> calls) {
        try {
            return context.loop().submit(() -> context.commitToolRequest(
                    handle, request, assistantPreamble, calls)).join();
        } catch (IllegalStateException closedLoop) {
            return null;
        }
    }

    /** Commits tool outputs and their execution event on the loop or returns null when fenced. */
    public ChatContext commitToolOutputs(
            DefaultSpeechHandle handle,
            SpeechRequest request,
            List<FunctionCallOutputItem> outputs,
            List<SessionEvent.FunctionToolExecution> executions) {
        try {
            return context.loop().submit(() -> context.commitToolOutputs(
                    handle, request, outputs, executions)).join();
        } catch (IllegalStateException closedLoop) {
            return null;
        }
    }

    /** Restores LISTENING only when no newer activity or speech owns the generation. */
    public void markListening(DefaultSpeechHandle handle, SpeechRequest request) {
        try {
            context.loop().submit(() -> {
                if (context.isCurrent(request.activityGeneration(), handle.generation())) {
                    context.transitionAgentState(
                            AgentState.LISTENING,
                            request.activityGeneration(),
                            handle.generation());
                }
                return null;
            }).join();
        } catch (IllegalStateException ignored) {
            // The session is already terminal.
        }
    }
}
