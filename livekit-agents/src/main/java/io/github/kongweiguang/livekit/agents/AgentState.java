/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

/** Authoritative agent activity state published to room participants. */
public enum AgentState {
    INITIALIZING,
    IDLE,
    LISTENING,
    THINKING,
    SPEAKING,
    /** Terminal session state; no further speech or agent handoff is accepted. */
    CLOSED
}
