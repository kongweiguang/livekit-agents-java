/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.speech;

import java.util.Objects;

/** Immutable speech command captured under one agent activity generation. */
public record SpeechRequest(
        String text, int priority, boolean allowInterruptions, long activityGeneration) {

    /** Rejects null text and negative generations before the command reaches the scheduler. */
    public SpeechRequest {
        Objects.requireNonNull(text, "text");
        if (activityGeneration < 0) {
            throw new IllegalArgumentException("activityGeneration must not be negative");
        }
    }

    /** Creates a request outside an agent activity, useful for isolated scheduler tests. */
    public SpeechRequest(String text, int priority, boolean allowInterruptions) {
        this(text, priority, allowInterruptions, 0);
    }
}
