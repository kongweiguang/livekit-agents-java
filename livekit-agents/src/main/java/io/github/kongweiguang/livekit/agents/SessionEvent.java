/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import java.util.Objects;

/** Immutable session notification consumed with an exhaustive sealed {@code switch}. */
public sealed interface SessionEvent permits SessionEvent.AgentStateChanged,
        SessionEvent.UserStateChanged, SessionEvent.UserInputTranscribed,
        SessionEvent.ConversationItemAdded, SessionEvent.SpeechCreated,
        SessionEvent.ErrorOccurred, SessionEvent.SessionClosed {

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

        /** Retains the source contract with automatic language detection. */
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

    record ErrorOccurred(Throwable error) implements SessionEvent {
        public ErrorOccurred {
            Objects.requireNonNull(error, "error");
        }
    }

    record SessionClosed() implements SessionEvent {
    }
}
