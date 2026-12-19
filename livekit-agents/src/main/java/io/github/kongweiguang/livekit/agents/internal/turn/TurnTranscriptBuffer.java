/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

/**
 * Loop-confined final/interim/preflight transcript buffer for one user turn.
 *
 * <p>Fixes B02 by tracking finalized transcript prefixes separately from the current speech
 * revision's finalization signal:
 * <ul>
 *   <li>Any non-blank interim or preflight sets {@code hasPendingInterim = true}, cleared only
 *       when a subsequent final supersedes it.
 *   <li>{@code finalizedSpeechRevision} records the {@code speechRevision} of the most recent
 *       finalized segment. After speech resumes and increments {@code speechRevision},
 *       {@link #isFinalizedForRevision(long)} returns {@code false} until a new final arrives for
 *       that revision (or the controller's bounded STT flush timeout expires).
 *   <li>{@code transcriptRevision} increments monotonically across non-empty text updates and
 *       never moves backwards across turn resets.
 * </ul>
 */
final class TurnTranscriptBuffer {
    private final StringBuilder finalText = new StringBuilder();
    private String interimText = "";
    private String preflightCandidate = "";
    private boolean finalReceived;
    private long finalizedSpeechRevision = -1L;
    private boolean hasPendingInterim;
    private long transcriptRevision;

    /**
     * Appends one nonblank final segment bound to {@code speechRevision}, clears pending
     * interim/preflight tails, and increments {@code transcriptRevision}.
     */
    boolean appendFinal(String text, long speechRevision) {
        String cleaned = clean(text);
        if (cleaned == null) {
            return false;
        }
        if (finalText.length() > 0) {
            finalText.append(' ');
        }
        finalText.append(cleaned);
        interimText = "";
        preflightCandidate = "";
        finalReceived = true;
        finalizedSpeechRevision = speechRevision;
        hasPendingInterim = false;
        transcriptRevision++;
        return true;
    }

    /** Records a nonblank interim tail and marks {@code hasPendingInterim = true}. */
    boolean setInterim(String text) {
        String cleaned = clean(text);
        if (cleaned == null) {
            return false;
        }
        boolean changed = !cleaned.equals(interimText);
        interimText = cleaned;
        hasPendingInterim = true;
        if (changed) {
            transcriptRevision++;
        }
        return changed;
    }

    /** Records a nonblank preflight transcript and tracks its full candidate text for staleness checks. */
    boolean setPreflight(String text) {
        String cleaned = clean(text);
        if (cleaned == null) {
            return false;
        }
        boolean changed = !cleaned.equals(interimText);
        interimText = cleaned;
        hasPendingInterim = true;
        if (changed) {
            transcriptRevision++;
        }
        String combined = currentText();
        preflightCandidate = combined == null ? "" : combined;
        return changed;
    }

    boolean hasFinalTranscript() {
        return finalReceived;
    }

    boolean hasPendingInterim() {
        return hasPendingInterim;
    }

    long finalizedSpeechRevision() {
        return finalizedSpeechRevision;
    }

    /**
     * True only when a final arrived at the exact {@code speechRevision} and no newer unfinalized
     * interim tail remains. Resumed speech increments {@code speechRevision}, preventing stale
     * prior-revision finals from prematurely committing a combined turn (P0-06 / B02).
     */
    boolean isFinalizedForRevision(long speechRevision) {
        return finalReceived && !hasPendingInterim && finalizedSpeechRevision == speechRevision;
    }

    boolean hasPreflight() {
        return !preflightCandidate.isEmpty();
    }

    String preflightCandidate() {
        return preflightCandidate.isEmpty() ? null : preflightCandidate;
    }

    /** Returns true when a prior preflight candidate was superseded by a different current candidate. */
    boolean isPreflightDiverged() {
        if (preflightCandidate.isEmpty()) {
            return false;
        }
        String current = currentText();
        return current != null && !current.equals(preflightCandidate);
    }

    long transcriptRevision() {
        return transcriptRevision;
    }

    /** Returns final segments plus any newer interim tail, or null when all input is blank. */
    String currentText() {
        String finals = finalText.toString().strip();
        String interim = interimText.strip();
        if (finals.isEmpty()) {
            return interim.isEmpty() ? null : interim;
        }
        return interim.isEmpty() ? finals : finals + " " + interim;
    }

    /** Clears per-turn text and flags while preserving monotonic {@link #transcriptRevision()}. */
    void reset() {
        finalText.setLength(0);
        interimText = "";
        preflightCandidate = "";
        finalReceived = false;
        finalizedSpeechRevision = -1L;
        hasPendingInterim = false;
    }

    private static String clean(String text) {
        if (text == null) {
            return null;
        }
        String cleaned = text.strip();
        return cleaned.isEmpty() ? null : cleaned;
    }
}
