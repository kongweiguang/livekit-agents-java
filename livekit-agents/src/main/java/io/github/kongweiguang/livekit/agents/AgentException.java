/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

/** Base unchecked exception for agent configuration, lifecycle, and runtime failures. */
public class AgentException extends RuntimeException {

    public AgentException(String message) {
        super(message);
    }

    public AgentException(String message, Throwable cause) {
        super(message, cause);
    }

    public AgentException(Throwable cause) {
        super(cause);
    }
}
