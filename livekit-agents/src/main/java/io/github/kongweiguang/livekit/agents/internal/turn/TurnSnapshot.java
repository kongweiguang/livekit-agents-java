/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import java.time.Instant;
import java.util.Objects;

/**
 * Immutable point-in-time snapshot of the serial turn state machine.
 *
 * <p>Captures the monotonic triple {@code (turnId, speechRevision, transcriptRevision)}, resolved
 * language, and speech-end anchor deadlines so observers and diagnostics can inspect state
 * without exposing mutable controller fields.
 */
public record TurnSnapshot(
        long turnId,
        long speechRevision,
        long transcriptRevision,
        TurnController.State state,
        String transcript,
        String detectedLanguage,
        long lastSpeechEndSample,
        Instant lastSpeechEndTime,
        Instant minDeadline,
        Instant hardDeadline) {

    public TurnSnapshot {
        if (turnId < 0) {
            throw new IllegalArgumentException("turnId must not be negative");
        }
        if (speechRevision < 0) {
            throw new IllegalArgumentException("speechRevision must not be negative");
        }
        if (transcriptRevision < 0) {
            throw new IllegalArgumentException("transcriptRevision must not be negative");
        }
        Objects.requireNonNull(state, "state");
        if (lastSpeechEndSample < -1L) {
            throw new IllegalArgumentException("lastSpeechEndSample must be >= -1");
        }
        detectedLanguage = detectedLanguage == null || detectedLanguage.isBlank()
                ? null
                : detectedLanguage.strip();
    }
}
