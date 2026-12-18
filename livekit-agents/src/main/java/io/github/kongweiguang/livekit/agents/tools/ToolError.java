/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.tools;

import io.github.kongweiguang.livekit.agents.AgentException;

/** Unchecked tool failure that the runtime can convert into a model-visible error result. */
public class ToolError extends AgentException {
    private final boolean retryable;

    public ToolError(String message) {
        this(message, false, null);
    }

    public ToolError(String message, boolean retryable) {
        this(message, retryable, null);
    }

    public ToolError(String message, Throwable cause) {
        this(message, false, cause);
    }

    public ToolError(String message, boolean retryable, Throwable cause) {
        super(message, cause);
        this.retryable = retryable;
    }

    public boolean retryable() {
        return retryable;
    }

    public ToolResult.ErrorOutput toResult() {
        return ToolResult.error(getMessage(), retryable);
    }
}
