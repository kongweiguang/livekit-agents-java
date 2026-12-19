/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import java.util.List;
import java.util.Objects;

/**
 * Immutable snapshot capturing the exact business inputs under which a speculative LLM reply was
 * initiated.
 *
 * <p>Fixes P1-11: a pre-generated stream may only be reused on commit/execution when EVERY field
 * ({@code turnId}, {@code speechRevision}, {@code transcriptRevision}, {@code activityGeneration},
 * {@code agentId}, {@code instructions}, {@code transcript}, and immutable {@code
 * chatContextItems}) matches identically.
 */
public record ReplySnapshot(
        long turnId,
        long speechRevision,
        long transcriptRevision,
        long activityGeneration,
        String agentId,
        String instructions,
        String transcript,
        List<ChatItem> chatContextItems) {

    public ReplySnapshot {
        if (turnId < 0) {
            throw new IllegalArgumentException("turnId must not be negative");
        }
        if (speechRevision < 0) {
            throw new IllegalArgumentException("speechRevision must not be negative");
        }
        if (transcriptRevision < 0) {
            throw new IllegalArgumentException("transcriptRevision must not be negative");
        }
        if (activityGeneration < 0) {
            throw new IllegalArgumentException("activityGeneration must not be negative");
        }
        Objects.requireNonNull(agentId, "agentId");
        Objects.requireNonNull(instructions, "instructions");
        Objects.requireNonNull(transcript, "transcript");
        chatContextItems = List.copyOf(Objects.requireNonNull(chatContextItems, "chatContextItems"));
    }

    /** Convenience factory capturing an immutable item snapshot from a {@link ChatContext}. */
    public static ReplySnapshot of(
            long turnId,
            long speechRevision,
            long transcriptRevision,
            long activityGeneration,
            String agentId,
            String instructions,
            String transcript,
            ChatContext chatContext) {
        Objects.requireNonNull(chatContext, "chatContext");
        return new ReplySnapshot(
                turnId,
                speechRevision,
                transcriptRevision,
                activityGeneration,
                agentId,
                instructions,
                transcript,
                chatContext.items());
    }

    /** Returns a copy of the pre-commit context represented by these immutable items. */
    public ChatContext chatContext() {
        return new ChatContext(chatContextItems);
    }

    /**
     * Checks whether this snapshot matches the formal commit/execution state across every business
     * input: turn/revision identity, activity generation, agent identity and instructions,
     * transcript text, and immutable history item sequence.
     */
    public boolean matches(
            long turnId,
            long speechRevision,
            long transcriptRevision,
            long activityGeneration,
            String agentId,
            String instructions,
            String transcript,
            List<ChatItem> chatContextItems) {
        Objects.requireNonNull(agentId, "agentId");
        Objects.requireNonNull(instructions, "instructions");
        Objects.requireNonNull(transcript, "transcript");
        Objects.requireNonNull(chatContextItems, "chatContextItems");
        return this.turnId == turnId
                && this.speechRevision == speechRevision
                && this.transcriptRevision == transcriptRevision
                && this.activityGeneration == activityGeneration
                && this.agentId.equals(agentId)
                && this.instructions.equals(instructions)
                && this.transcript.equals(transcript)
                && this.chatContextItems.equals(chatContextItems);
    }

    /** Convenience overload accepting {@link ChatContext} directly. */
    public boolean matches(
            long turnId,
            long speechRevision,
            long transcriptRevision,
            long activityGeneration,
            String agentId,
            String instructions,
            String transcript,
            ChatContext chatContext) {
        Objects.requireNonNull(chatContext, "chatContext");
        return matches(
                turnId,
                speechRevision,
                transcriptRevision,
                activityGeneration,
                agentId,
                instructions,
                transcript,
                chatContext.items());
    }

    /** Verifies this snapshot against another snapshot capturing execution-time state. */
    public boolean matches(ReplySnapshot other) {
        Objects.requireNonNull(other, "other");
        return matches(
                other.turnId,
                other.speechRevision,
                other.transcriptRevision,
                other.activityGeneration,
                other.agentId,
                other.instructions,
                other.transcript,
                other.chatContextItems);
    }

    /**
     * Checks whether a candidate matches this snapshot's underlying LLM generation inputs without
     * requiring identical {@code transcriptRevision}, so a final confirming an identical preflight
     * can retain the in-flight stream instead of issuing a duplicate call.
     */
    public boolean matchesGeneration(
            long turnId,
            long speechRevision,
            long activityGeneration,
            String agentId,
            String instructions,
            String transcript,
            List<ChatItem> chatContextItems) {
        Objects.requireNonNull(agentId, "agentId");
        Objects.requireNonNull(instructions, "instructions");
        Objects.requireNonNull(transcript, "transcript");
        Objects.requireNonNull(chatContextItems, "chatContextItems");
        return this.turnId == turnId
                && this.speechRevision == speechRevision
                && this.activityGeneration == activityGeneration
                && this.agentId.equals(agentId)
                && this.instructions.equals(instructions)
                && this.transcript.equals(transcript)
                && this.chatContextItems.equals(chatContextItems);
    }
}
