/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.voice;

/** Source strategy used to decide when a user turn is complete. */
public enum TurnMode {
    /** Selects EOT -> VAD -> STT -> MANUAL automatically from configured providers. */
    AUTO,
    VAD,
    STT,
    EOT,
    MANUAL
}
