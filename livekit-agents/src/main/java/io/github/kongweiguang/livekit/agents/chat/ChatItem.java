/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.chat;

import java.util.Objects;

/**
 * Immutable conversation entry.
 *
 * <p>The sealed hierarchy keeps provider adapters exhaustive while allowing the runtime to add
 * history entries without exposing provider-specific chat types.
 */
public sealed interface ChatItem permits
        ChatItem.ChatMessage,
        ChatItem.AgentHandoffItem {

    /** A system, developer, user, or assistant text message. */
    record ChatMessage(ChatRole role, String content) implements ChatItem {
        public ChatMessage {
            Objects.requireNonNull(role, "role");
            Objects.requireNonNull(content, "content");
        }

        public static ChatMessage system(String content) {
            return new ChatMessage(ChatRole.SYSTEM, content);
        }

        public static ChatMessage developer(String content) {
            return new ChatMessage(ChatRole.DEVELOPER, content);
        }

        public static ChatMessage user(String content) {
            return new ChatMessage(ChatRole.USER, content);
        }

        public static ChatMessage assistant(String content) {
            return new ChatMessage(ChatRole.ASSISTANT, content);
        }
    }

    /** A history marker recording an agent handoff and its user-visible explanation. */
    record AgentHandoffItem(String fromAgentId, String toAgentId, String message)
            implements ChatItem {
        public AgentHandoffItem {
            requireText(fromAgentId, "fromAgentId");
            requireText(toAgentId, "toAgentId");
            Objects.requireNonNull(message, "message");
        }

        /** Creates a marker without an optional user-visible explanation. */
        public AgentHandoffItem(String fromAgentId, String toAgentId) {
            this(fromAgentId, toAgentId, "");
        }
    }

    private static void requireText(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }
}
