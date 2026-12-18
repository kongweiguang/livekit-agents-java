/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.tools;

import io.github.kongweiguang.livekit.agents.Agent;
import java.util.Objects;

/** Immutable model-visible tool outcome, including an optional agent handoff. */
public sealed interface ToolResult permits ToolResult.TextOutput, ToolResult.ErrorOutput,
        ToolResult.Handoff {

    record TextOutput(String content, boolean replyRequired) implements ToolResult {
        public TextOutput {
            Objects.requireNonNull(content, "content");
        }
    }

    record ErrorOutput(String message, boolean retryable) implements ToolResult {
        public ErrorOutput {
            Objects.requireNonNull(message, "message");
        }
    }

    record Handoff(Agent nextAgent, String message) implements ToolResult {
        public Handoff {
            Objects.requireNonNull(nextAgent, "nextAgent");
            Objects.requireNonNull(message, "message");
        }
    }

    static TextOutput text(String content) {
        return new TextOutput(content, true);
    }

    static TextOutput text(String content, boolean replyRequired) {
        return new TextOutput(content, replyRequired);
    }

    static TextOutput silent() {
        return new TextOutput("", false);
    }

    static TextOutput silent(String content) {
        return new TextOutput(content, false);
    }

    static ErrorOutput error(String message) {
        return new ErrorOutput(message, false);
    }

    static ErrorOutput error(String message, boolean retryable) {
        return new ErrorOutput(message, retryable);
    }

    static Handoff handoff(Agent nextAgent, String message) {
        return new Handoff(nextAgent, message);
    }
}
