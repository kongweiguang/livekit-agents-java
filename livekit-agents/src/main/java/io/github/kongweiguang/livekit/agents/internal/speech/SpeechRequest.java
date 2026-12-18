/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.speech;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import java.util.Objects;

/** Immutable speech command captured under one agent activity generation. */
public record SpeechRequest(
        String text,
        int priority,
        boolean allowInterruptions,
        long activityGeneration,
        boolean generateReply,
        Agent agent,
        ChatContext chatContext) {

    /** Rejects null text and negative generations before the command reaches the scheduler. */
    public SpeechRequest {
        Objects.requireNonNull(text, "text");
        if (activityGeneration < 0) {
            throw new IllegalArgumentException("activityGeneration must not be negative");
        }
        if ((agent == null) != (chatContext == null)) {
            throw new IllegalArgumentException("agent and chatContext must be supplied together");
        }
    }

    /** Creates direct text speech with no captured provider snapshot. */
    public SpeechRequest(
            String text, int priority, boolean allowInterruptions, long activityGeneration) {
        this(text, priority, allowInterruptions, activityGeneration, false, null, null);
    }

    /** Creates a request outside an agent activity, useful for isolated scheduler tests. */
    public SpeechRequest(String text, int priority, boolean allowInterruptions) {
        this(text, priority, allowInterruptions, 0);
    }
}
