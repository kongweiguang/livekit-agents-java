/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

import io.github.kongweiguang.livekit.agents.AgentException;

/** Unchecked control-flow signal that stops the current reply without failing the session. */
public class StopResponseException extends AgentException {

    public StopResponseException() {
        super("Response stopped by onUserTurnCompleted");
    }

    public StopResponseException(String message) {
        super(message);
    }

    public StopResponseException(String message, Throwable cause) {
        super(message, cause);
    }
}
