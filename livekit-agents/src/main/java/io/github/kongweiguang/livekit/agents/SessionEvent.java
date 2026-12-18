/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.tools.ToolResult;
import java.util.List;
import java.util.Objects;

/** Immutable session notification consumed with an exhaustive sealed {@code switch}. */
public sealed interface SessionEvent permits SessionEvent.AgentStateChanged,
        SessionEvent.UserStateChanged, SessionEvent.UserInputTranscribed,
        SessionEvent.ConversationItemAdded, SessionEvent.SpeechCreated,
        SessionEvent.FunctionToolsExecuted, SessionEvent.ErrorOccurred, SessionEvent.SessionClosed {

    record AgentStateChanged(AgentState state) implements SessionEvent {
        public AgentStateChanged {
            Objects.requireNonNull(state, "state");
        }
    }

    record UserStateChanged(UserState state) implements SessionEvent {
        public UserStateChanged {
            Objects.requireNonNull(state, "state");
        }
    }

    record UserInputTranscribed(String text, boolean finalTranscript, String language)
            implements SessionEvent {
        public UserInputTranscribed {
            Objects.requireNonNull(text, "text");
            language = language == null || language.isBlank() ? "auto" : language;
        }

        /** Retains the Phase 0/1 source contract with automatic language detection. */
        public UserInputTranscribed(String text, boolean finalTranscript) {
            this(text, finalTranscript, "auto");
        }
    }

    record ConversationItemAdded(ChatItem item) implements SessionEvent {
        public ConversationItemAdded {
            Objects.requireNonNull(item, "item");
        }
    }

    record SpeechCreated(SpeechHandle speech) implements SessionEvent {
        public SpeechCreated {
            Objects.requireNonNull(speech, "speech");
        }
    }

    record FunctionToolsExecuted(List<FunctionToolExecution> executions) implements SessionEvent {
        public FunctionToolsExecuted {
            Objects.requireNonNull(executions, "executions");
            executions = List.copyOf(executions);
        }
    }

    record FunctionToolExecution(String callId, String toolName, ToolResult result) {
        public FunctionToolExecution {
            Objects.requireNonNull(callId, "callId");
            Objects.requireNonNull(toolName, "toolName");
            Objects.requireNonNull(result, "result");
            if (callId.isBlank() || toolName.isBlank()) {
                throw new IllegalArgumentException("callId and toolName must not be blank");
            }
        }
    }

    record ErrorOccurred(Throwable error) implements SessionEvent {
        public ErrorOccurred {
            Objects.requireNonNull(error, "error");
        }
    }

    record SessionClosed() implements SessionEvent {
    }
}
