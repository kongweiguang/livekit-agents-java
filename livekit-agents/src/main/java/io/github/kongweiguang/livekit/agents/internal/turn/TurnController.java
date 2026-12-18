/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Serial user-turn state machine for VAD, STT, manual, and future semantic endpointing modes.
 *
 * <p>All methods are loop-confined. A turn remains open across a resumed speech boundary, and its
 * buffers are cleared before the single commit callback is invoked, making duplicate timer and
 * provider callbacks harmless.
 */
public final class TurnController implements AutoCloseable {
    private final SessionLoop loop;
    private final TurnMode mode;
    private final EndpointingOptions endpointing;
    private final Duration userAwayTimeout;
    private final boolean sttEnabled;
    private final Callbacks callbacks;
    private final EndpointingTracker tracker;
    private final TurnTranscriptBuffer buffer = new TurnTranscriptBuffer();

    private UserState userState = UserState.AWAY;
    private EouHook eouHook = Runnable::run;
    private boolean turnOpen;
    private boolean speaking;
    private boolean speechBoundaryReceived;
    private boolean endpointPending;
    private boolean minDelayElapsed;
    private boolean ignoreTranscriptsUntilBoundary;
    private boolean closed;

    /** Creates a controller with explicit knowledge of whether final-STT waiting is required. */
    public TurnController(
            SessionLoop loop,
            TurnMode mode,
            EndpointingOptions endpointing,
            Duration userAwayTimeout,
            boolean sttEnabled,
            Callbacks callbacks) {
        this.loop = Objects.requireNonNull(loop, "loop");
        this.mode = Objects.requireNonNull(mode, "mode");
        this.endpointing = Objects.requireNonNull(endpointing, "endpointing");
        this.userAwayTimeout = Objects.requireNonNull(userAwayTimeout, "userAwayTimeout");
        if (userAwayTimeout.isNegative() || userAwayTimeout.isZero()) {
            throw new IllegalArgumentException("userAwayTimeout must be positive");
        }
        this.sttEnabled = sttEnabled;
        this.callbacks = Objects.requireNonNull(callbacks, "callbacks");
        this.tracker = new EndpointingTracker(loop);
    }

    /** Installs the Phase 5 semantic hook; the supplied fallback retains fixed endpointing. */
    public void setEouHook(EouHook eouHook) {
        ensureLoopAndOpen();
        this.eouHook = Objects.requireNonNull(eouHook, "eouHook");
    }

    /** Applies one VAD transition. STT mode deliberately ignores the independent VAD stream. */
    public void onVadEvent(VadEvent event) {
        ensureLoopAndOpen();
        Objects.requireNonNull(event, "event");
        if (mode == TurnMode.STT) {
            return;
        }
        switch (event.type()) {
            case START_OF_SPEECH -> startSpeech();
            case END_OF_SPEECH -> endSpeech();
            case INFERENCE_DONE -> {
                // Inference progress does not alter user-turn state in the fixed controller.
            }
        }
    }

    /** Applies one STT transition and attributes its transcript to the supplied language. */
    public void onSttEvent(SpeechEvent event, String language) {
        ensureLoopAndOpen();
        Objects.requireNonNull(event, "event");
        String eventLanguage = normalizeLanguage(language);
        switch (event.type()) {
            case START_OF_SPEECH -> {
                if (mode != TurnMode.VAD && mode != TurnMode.EOU) {
                    startSpeech();
                }
            }
            case END_OF_SPEECH -> {
                if (mode != TurnMode.VAD && mode != TurnMode.EOU) {
                    endSpeech();
                }
            }
            case INTERIM_TRANSCRIPT -> onInterim(event.data().text(), eventLanguage);
            case FINAL_TRANSCRIPT -> onFinal(event.data().text(), eventLanguage);
        }
    }

    /** Buffers one explicit/final text input without implicitly starting endpointing. */
    public void onManualTranscript(String text, String language) {
        ensureLoopAndOpen();
        String cleaned = clean(text);
        if (cleaned == null) {
            return;
        }
        String eventLanguage = normalizeLanguage(language);
        releaseLateFinalFence();
        if (!turnOpen) {
            openTurn(true);
        }
        speaking = true;
        speechBoundaryReceived = true;
        tracker.cancelEndpointing();
        tracker.cancelAway();
        endpointPending = false;
        minDelayElapsed = false;
        buffer.appendFinal(cleaned);
        transition(UserState.SPEAKING);
        callbacks.onTranscript(cleaned, true, eventLanguage);
        restartAwayTimer();
    }

    /**
     * Commits the buffered turn once and returns its text. Automatic modes use the same primitive
     * internally, while MANUAL mode reaches this method only through the public session API.
     */
    public Optional<String> commitUserTurn() {
        ensureLoopAndOpen();
        String text = buffer.currentText();
        if (!turnOpen || text == null) {
            return Optional.empty();
        }
        completeTurn(text, false);
        return Optional.of(text);
    }

    /** Discards all uncommitted interim/final text and cancels its pending endpointing window. */
    public void clearUserTurn() {
        ensureLoopAndOpen();
        tracker.cancelEndpointing();
        releaseLateFinalFence();
        resetTurn();
        transition(UserState.LISTENING);
        restartAwayTimer();
    }

    /** Returns the latest loop-published user state for internal diagnostics. */
    public UserState userState() {
        ensureLoopAndOpen();
        return userState;
    }

    /** Cancels timers without committing or emitting a final state transition. */
    @Override
    public void close() {
        ensureLoop();
        if (closed) {
            return;
        }
        tracker.close();
        closed = true;
        resetTurn();
    }

    private void onInterim(String text, String language) {
        String cleaned = clean(text);
        if (cleaned == null) {
            return;
        }
        callbacks.onTranscript(cleaned, false, language);
        if (ignoreTranscriptsUntilBoundary && mode != TurnMode.MANUAL) {
            return;
        }
        if (!turnOpen) {
            if (mode == TurnMode.VAD || mode == TurnMode.EOU) {
                return;
            }
            openTurn(true);
        }
        speaking = true;
        buffer.setInterim(cleaned);
        transition(UserState.SPEAKING);
        tracker.cancelAway();
        if (mode == TurnMode.MANUAL) {
            restartAwayTimer();
        }
    }

    private void onFinal(String text, String language) {
        String cleaned = clean(text);
        if (cleaned == null) {
            return;
        }
        callbacks.onTranscript(cleaned, true, language);
        if (mode == TurnMode.MANUAL) {
            if (!turnOpen) {
                openTurn(true);
            }
            speaking = true;
            buffer.appendFinal(cleaned);
            transition(UserState.SPEAKING);
            restartAwayTimer();
            return;
        }
        if (ignoreTranscriptsUntilBoundary) {
            return;
        }
        if (!turnOpen) {
            if (mode == TurnMode.VAD || mode == TurnMode.EOU) {
                return;
            }
            openTurn(false);
        }
        buffer.appendFinal(cleaned);
        if (endpointPending) {
            if (minDelayElapsed) {
                finishAutomaticTurn();
            }
        } else if (mode == TurnMode.STT && !speechBoundaryReceived) {
            // Final-only providers still receive the same bounded endpointing treatment.
            endSpeech();
        }
    }

    private void startSpeech() {
        releaseLateFinalFence();
        if (!turnOpen) {
            openTurn(true);
        }
        speaking = true;
        speechBoundaryReceived = true;
        tracker.cancelEndpointing();
        tracker.cancelAway();
        endpointPending = false;
        minDelayElapsed = false;
        transition(UserState.SPEAKING);
    }

    private void endSpeech() {
        if (!turnOpen) {
            openTurn(false);
        }
        speaking = false;
        speechBoundaryReceived = true;
        if (mode == TurnMode.MANUAL) {
            transition(UserState.LISTENING);
            restartAwayTimer();
            return;
        }
        endpointPending = true;
        minDelayElapsed = false;
        restartAwayTimer();
        if (mode == TurnMode.EOU) {
            eouHook.onEndOfSpeech(this::startFixedEndpointing);
        } else {
            startFixedEndpointing();
        }
        // Publish only after every timer and endpoint flag is visible to loop observers.
        transition(UserState.LISTENING);
    }

    /** Starts the fixed fallback shared by VAD, STT, and the Phase 5 EOU hook. */
    private void startFixedEndpointing() {
        ensureLoopAndOpen();
        if (!endpointPending || !turnOpen) {
            return;
        }
        tracker.startEndpointing(
                endpointing,
                () -> {
                    minDelayElapsed = true;
                    if (!sttEnabled || buffer.hasFinalTranscript()) {
                        finishAutomaticTurn();
                    }
                },
                this::finishAutomaticTurn,
                this::finishAutomaticTurn);
    }

    /** Commits at most once; empty speech closes the window without notifying the engine. */
    private void finishAutomaticTurn() {
        if (!endpointPending || !turnOpen) {
            return;
        }
        String text = buffer.currentText();
        completeTurn(text, true);
    }

    /** Clears authoritative turn state before invoking any external engine callback. */
    private void completeTurn(String text, boolean automatic) {
        tracker.cancelEndpointing();
        boolean notify = automatic && text != null;
        resetTurn();
        transition(UserState.LISTENING);
        restartAwayTimer();
        if (automatic && sttEnabled && mode != TurnMode.MANUAL) {
            ignoreTranscriptsUntilBoundary = true;
            tracker.scheduleLateFinal(
                    endpointing.sttFinalTimeout(),
                    () -> ignoreTranscriptsUntilBoundary = false);
        }
        if (notify) {
            callbacks.onTurnCompleted(text);
        }
    }

    private void openTurn(boolean isSpeaking) {
        resetTurn();
        turnOpen = true;
        speaking = isSpeaking;
        tracker.cancelAway();
        transition(UserState.SPEAKING);
    }

    private void resetTurn() {
        turnOpen = false;
        speaking = false;
        speechBoundaryReceived = false;
        endpointPending = false;
        minDelayElapsed = false;
        buffer.reset();
    }

    private void releaseLateFinalFence() {
        ignoreTranscriptsUntilBoundary = false;
        tracker.cancelLateFinal();
    }

    private void restartAwayTimer() {
        tracker.restartAway(userAwayTimeout, () -> transition(UserState.AWAY));
    }

    private void transition(UserState next) {
        if (userState != next) {
            userState = next;
            callbacks.onUserStateChanged(next);
        }
    }

    private void ensureLoop() {
        if (!loop.isOnLoop()) {
            throw new IllegalStateException("TurnController must run on the session loop");
        }
    }

    private void ensureLoopAndOpen() {
        ensureLoop();
        if (closed) {
            throw new IllegalStateException("TurnController is closed");
        }
    }

    private static String clean(String text) {
        Objects.requireNonNull(text, "text");
        String cleaned = text.strip();
        return cleaned.isEmpty() ? null : cleaned;
    }

    private static String normalizeLanguage(String language) {
        return language == null || language.isBlank() ? "auto" : language;
    }

    /** Session-facing notifications, all invoked on the session loop. */
    public interface Callbacks {
        void onUserStateChanged(UserState state);

        void onTranscript(String text, boolean finalTranscript, String language);

        void onTurnCompleted(String text);
    }

    /** Phase 5 hook; implementations must return quickly and use the fallback or commit explicitly. */
    @FunctionalInterface
    public interface EouHook {
        void onEndOfSpeech(Runnable fixedEndpointingFallback);
    }
}
