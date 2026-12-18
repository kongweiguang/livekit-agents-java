/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import java.time.Duration;
import java.util.Objects;
import java.util.OptionalDouble;

/** Immutable session notification consumed with an exhaustive sealed {@code switch}. */
public sealed interface SessionEvent permits SessionEvent.AgentStateChanged,
        SessionEvent.UserStateChanged, SessionEvent.UserInputTranscribed,
        SessionEvent.ConversationItemAdded, SessionEvent.SpeechCreated,
        SessionEvent.EotPredicted, SessionEvent.EotPredictionSkipped,
        SessionEvent.FalseInterruptionDetected, SessionEvent.FalseInterruptionResumed,
        SessionEvent.BackchannelDetected, SessionEvent.ErrorOccurred, SessionEvent.SessionClosed {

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

    record EotPredicted(
            double probability, double threshold, Duration inferenceDuration, String model)
            implements SessionEvent {
        public EotPredicted {
            if (!Double.isFinite(probability) || probability < 0.0 || probability > 1.0) {
                throw new IllegalArgumentException("probability must be between 0.0 and 1.0");
            }
            if (!Double.isFinite(threshold) || threshold < 0.0 || threshold > 1.0) {
                throw new IllegalArgumentException("threshold must be between 0.0 and 1.0");
            }
            Objects.requireNonNull(inferenceDuration, "inferenceDuration");
            Objects.requireNonNull(model, "model");
        }
    }

    record EotPredictionSkipped(String reason, String language) implements SessionEvent {
        public EotPredictionSkipped {
            Objects.requireNonNull(reason, "reason");
            language = language == null ? "" : language;
        }
    }

    record FalseInterruptionDetected(long speechGeneration) implements SessionEvent {
    }

    record FalseInterruptionResumed(long speechGeneration) implements SessionEvent {
    }

    record BackchannelDetected(String text, OptionalDouble probability) implements SessionEvent {
        public BackchannelDetected {
            text = text == null ? "" : text;
            Objects.requireNonNull(probability, "probability");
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
