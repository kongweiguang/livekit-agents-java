/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

/** Loop-confined final/interim transcript accumulation for one open user turn. */
final class TurnTranscriptBuffer {
    private final StringBuilder finalText = new StringBuilder();
    private String interimText = "";
    private boolean finalReceived;

    /** Appends one nonblank final segment and supersedes the interim segment it finalizes. */
    void appendFinal(String text) {
        if (finalText.length() > 0) {
            finalText.append(' ');
        }
        finalText.append(text);
        interimText = "";
        finalReceived = true;
    }

    void setInterim(String text) {
        interimText = text;
    }

    boolean hasFinalTranscript() {
        return finalReceived;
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

    void reset() {
        finalText.setLength(0);
        interimText = "";
        finalReceived = false;
    }
}
