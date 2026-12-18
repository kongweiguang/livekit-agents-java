/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

/** Source used to decide when a user turn is complete. */
public enum TurnMode {
    VAD,
    STT,
    EOU,
    MANUAL
}
