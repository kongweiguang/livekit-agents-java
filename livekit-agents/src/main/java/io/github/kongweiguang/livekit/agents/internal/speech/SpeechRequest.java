/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.speech;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import java.util.Objects;

/** Immutable speech command captured under one agent activity generation. */
public record SpeechRequest(
        String text,
        AsyncStream<String> textStream,
        int priority,
        boolean allowInterruptions,
        long activityGeneration,
        boolean generateReply,
        Agent agent,
        ChatContext chatContext,
        AsyncStream<LlmChunk> speculativeLlmStream) {

    /** Rejects invalid empty commands and negative generations before scheduler acceptance. */
    public SpeechRequest {
        if (text == null && textStream == null) {
            throw new NullPointerException("text");
        }
        if (text == null) {
            text = "";
        }
        if (activityGeneration < 0) {
            throw new IllegalArgumentException("activityGeneration must not be negative");
        }
        if (agent == null && chatContext != null) {
            throw new IllegalArgumentException("a custom chatContext requires an agent snapshot");
        }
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
                generateReply, agent, chatContext, null);
    }

    /** Creates direct text speech with no captured provider snapshot. */
    public SpeechRequest(
            String text, int priority, boolean allowInterruptions, long activityGeneration) {
        this(text, null, priority, allowInterruptions, activityGeneration, false, null, null, null);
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
                generateReply, agent, chatContext, null);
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
                allowInterruptions, activityGeneration, false, agent, chatContext, null);
    }

    /** Creates a request outside an agent activity, useful for isolated scheduler tests. */
    public SpeechRequest(String text, int priority, boolean allowInterruptions) {
        this(text, null, priority, allowInterruptions, 0, false, null, null, null);
    }
}
