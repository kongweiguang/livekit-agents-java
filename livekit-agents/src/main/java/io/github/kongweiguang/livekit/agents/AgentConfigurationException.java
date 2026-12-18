/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

/** Reports an invalid or incomplete agent/session configuration before runtime work starts. */
public class AgentConfigurationException extends AgentException {

    public AgentConfigurationException(String message) {
        super(message);
    }

    public AgentConfigurationException(String message, Throwable cause) {
        super(message, cause);
    }
}
