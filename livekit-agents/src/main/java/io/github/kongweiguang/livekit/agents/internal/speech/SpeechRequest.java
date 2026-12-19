/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.speech;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.internal.turn.PreemptiveGeneration;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Speech command captured under one agent activity generation with atomic single-owner resource
 * transfer for attached {@link AsyncStream} and speculative LLM streams (P0-08, P1-11).
 *
 * <p>Metadata fields remain immutable; attached external streams are held in one-shot atomic slots
 * so whichever path acts first — execution via {@code claim*()} or rejection/cancellation via
 * {@link #disposeUnclaimedResources()} — owns closing the resource exactly once.
 */
public final class SpeechRequest {
    private final String text;
    private final AsyncStream<String> textStream;
    private final int priority;
    private final boolean allowInterruptions;
    private final long activityGeneration;
    private final boolean generateReply;
    private final Agent agent;
    private final ChatContext chatContext;
    private final AsyncStream<LlmChunk> speculativeLlmStream;
    private final PreemptiveGeneration.SpeculativeMatch speculativeMatch;

    private final AtomicReference<AsyncStream<String>> unclaimedTextStream;
    private final AtomicReference<AsyncStream<LlmChunk>> unclaimedSpeculativeStream;
    private final AtomicReference<PreemptiveGeneration.SpeculativeMatch> unclaimedSpeculativeMatch;

    /** Creates a speech command carrying an optional validated speculative match (P1-11). */
    public SpeechRequest(
            String text,
            AsyncStream<String> textStream,
            int priority,
            boolean allowInterruptions,
            long activityGeneration,
            boolean generateReply,
            Agent agent,
            ChatContext chatContext,
            AsyncStream<LlmChunk> speculativeLlmStream,
            PreemptiveGeneration.SpeculativeMatch speculativeMatch) {
        if (text == null && textStream == null) {
            throw new NullPointerException("text");
        }
        if (activityGeneration < 0) {
            throw new IllegalArgumentException("activityGeneration must not be negative");
        }
        if (agent == null && chatContext != null) {
            throw new IllegalArgumentException("a custom chatContext requires an agent snapshot");
        }
        this.text = text == null ? "" : text;
        this.textStream = textStream;
        this.priority = priority;
        this.allowInterruptions = allowInterruptions;
        this.activityGeneration = activityGeneration;
        this.generateReply = generateReply;
        this.agent = agent;
        this.chatContext = chatContext;
        this.speculativeMatch = speculativeMatch;
        this.speculativeLlmStream = speculativeMatch != null
                ? speculativeMatch.stream()
                : speculativeLlmStream;
        this.unclaimedTextStream = new AtomicReference<>(this.textStream);
        this.unclaimedSpeculativeMatch = new AtomicReference<>(this.speculativeMatch);
        this.unclaimedSpeculativeStream = new AtomicReference<>(
                this.speculativeMatch != null ? null : this.speculativeLlmStream);
    }

    /** Creates a 9-argument speech command with a raw speculative LLM stream. */
    public SpeechRequest(
            String text,
            AsyncStream<String> textStream,
            int priority,
            boolean allowInterruptions,
            long activityGeneration,
            boolean generateReply,
            Agent agent,
            ChatContext chatContext,
            AsyncStream<LlmChunk> speculativeLlmStream) {
        this(text, textStream, priority, allowInterruptions, activityGeneration,
                generateReply, agent, chatContext, speculativeLlmStream, null);
    }

    /** Creates an 8-argument speech command without a pre-generated speculative LLM stream. */
    public SpeechRequest(
            String text,
            AsyncStream<String> textStream,
            int priority,
            boolean allowInterruptions,
            long activityGeneration,
            boolean generateReply,
            Agent agent,
            ChatContext chatContext) {
        this(text, textStream, priority, allowInterruptions, activityGeneration,
                generateReply, agent, chatContext, null, null);
    }

    /** Creates direct text speech with no captured provider snapshot. */
    public SpeechRequest(
            String text, int priority, boolean allowInterruptions, long activityGeneration) {
        this(text, null, priority, allowInterruptions, activityGeneration,
                false, null, null, null, null);
    }

    /**
     * Creates text speech with captured agent state for reply generation. A {@code null}
     * chatContext asks the engine to resolve fresh session history at execution time; a non-null
     * value is treated as an explicit custom override.
     */
    public SpeechRequest(
            String text,
            int priority,
            boolean allowInterruptions,
            long activityGeneration,
            boolean generateReply,
            Agent agent,
            ChatContext chatContext) {
        this(text, null, priority, allowInterruptions, activityGeneration,
                generateReply, agent, chatContext, null, null);
    }

    /**
     * Creates streamed direct speech with captured agent state for transcript synchronization. A
     * {@code null} chatContext resolves fresh session history at execution time.
     */
    public SpeechRequest(
            AsyncStream<String> textStream,
            int priority,
            boolean allowInterruptions,
            long activityGeneration,
            Agent agent,
            ChatContext chatContext) {
        this(null, Objects.requireNonNull(textStream, "textStream"), priority,
                allowInterruptions, activityGeneration, false, agent, chatContext, null, null);
    }

    /** Creates a request outside an agent activity, useful for isolated scheduler tests. */
    public SpeechRequest(String text, int priority, boolean allowInterruptions) {
        this(text, null, priority, allowInterruptions, 0, false, null, null, null, null);
    }

    public String text() {
        return text;
    }

    public AsyncStream<String> textStream() {
        return textStream;
    }

    public int priority() {
        return priority;
    }

    public boolean allowInterruptions() {
        return allowInterruptions;
    }

    public long activityGeneration() {
        return activityGeneration;
    }

    public boolean generateReply() {
        return generateReply;
    }

    public Agent agent() {
        return agent;
    }

    public ChatContext chatContext() {
        return chatContext;
    }

    public AsyncStream<LlmChunk> speculativeLlmStream() {
        return speculativeLlmStream;
    }

    public PreemptiveGeneration.SpeculativeMatch speculativeMatch() {
        return speculativeMatch;
    }

    /** Transfers ownership of the attached text stream once to the executing speech run. */
    public AsyncStream<String> claimTextStream() {
        return unclaimedTextStream.getAndSet(null);
    }

    /** Transfers ownership of the attached speculative match once to the executing speech run. */
    public PreemptiveGeneration.SpeculativeMatch claimSpeculativeMatch() {
        return unclaimedSpeculativeMatch.getAndSet(null);
    }

    /** Transfers ownership of a raw speculative stream once to the executing speech run. */
    public AsyncStream<LlmChunk> claimSpeculativeLlmStream() {
        return unclaimedSpeculativeStream.getAndSet(null);
    }

    /**
     * Idempotently closes any attached streams that have not been transferred to an executing
     * speech run. Safe to call multiple times or concurrently with ownership transfer.
     */
    public void disposeUnclaimedResources() {
        closeQuietly(unclaimedTextStream.getAndSet(null));
        PreemptiveGeneration.SpeculativeMatch match = unclaimedSpeculativeMatch.getAndSet(null);
        if (match != null) {
            closeQuietly(match.stream());
        }
        closeQuietly(unclaimedSpeculativeStream.getAndSet(null));
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable ignored) {
            // Stream teardown is best-effort during rejection/cancellation.
        }
    }
}
