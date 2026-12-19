/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import java.util.Objects;

/**
 * Immutable snapshot capturing the exact business inputs under which a speculative LLM reply was
 * initiated.
 *
 * <p>A pre-generated stream may only be reused on formal turn commit when every consistency field
 * ({@code activityGeneration}, {@code agentId}, {@code transcript}, and pre-commit {@code
 * chatContext} items) matches identically.
 */
public record ReplySnapshot(
        long turnId,
        long activityGeneration,
        String agentId,
        String transcript,
        ChatContext chatContext) {

    public ReplySnapshot {
        if (turnId < 0) {
            throw new IllegalArgumentException("turnId must not be negative");
        }
        if (activityGeneration < 0) {
            throw new IllegalArgumentException("activityGeneration must not be negative");
        }
        Objects.requireNonNull(agentId, "agentId");
        Objects.requireNonNull(transcript, "transcript");
        Objects.requireNonNull(chatContext, "chatContext");
    }

    /**
     * Checks whether this snapshot matches the formal commit state before reusing its speculative
     * LLM stream. {@link ChatContext} does not override {@code equals}, so item sequences are
     * compared directly.
     */
    public boolean matches(
            long activityGeneration,
            String agentId,
            String transcript,
            ChatContext chatContext) {
        Objects.requireNonNull(agentId, "agentId");
        Objects.requireNonNull(transcript, "transcript");
        Objects.requireNonNull(chatContext, "chatContext");
        return this.activityGeneration == activityGeneration
                && this.agentId.equals(agentId)
                && this.transcript.equals(transcript)
                && this.chatContext.items().equals(chatContext.items());
    }
}
