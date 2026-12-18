/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Serial user-turn state machine for VAD, STT, manual, and future semantic endpointing modes.
 *
 * <p>All methods are loop-confined. A turn remains open across a resumed speech boundary, and its
 * buffers are cleared before the single commit callback is invoked, making duplicate timer and
 * provider callbacks harmless. Continuous-speech policy and barrier ordering are delegated to
 * {@link BargeInTracker}, which shares this same loop linearization order.
 */
public final class TurnController implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(TurnController.class);

    private final SessionLoop loop;
    private final Duration userAwayTimeout;
    private final Callbacks callbacks;
    private final EndpointingTracker tracker;
    private final TurnTranscriptBuffer buffer = new TurnTranscriptBuffer();
    private final BargeInTracker bargeInTracker;
    private final Clock clock;

    private TurnMode mode;
    private EndpointingOptions endpointing;
    private boolean sttEnabled;
    private UserState userState = UserState.AWAY;
    private EouEvaluator eouEvaluator;
    private String currentLanguage = "auto";
    private long eouGeneration;
    private boolean eouPending;
    private boolean eouAwaitingTranscript;
    private AutoCloseable eouCancellation;
    private Instant speechEndedAt;
    private boolean turnOpen;
    private boolean startBoundaryReceived;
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
        this(loop, mode, endpointing, userAwayTimeout, sttEnabled, callbacks,
                () -> null, Clock.systemUTC());
    }

    /** Creates a controller with dynamic active-speech policy and an injectable deterministic clock. */
    public TurnController(
            SessionLoop loop,
            TurnMode mode,
            EndpointingOptions endpointing,
            Duration userAwayTimeout,
            boolean sttEnabled,
            Callbacks callbacks,
            InterruptionSource interruptionSource,
            Clock clock) {
        this.loop = Objects.requireNonNull(loop, "loop");
        this.mode = Objects.requireNonNull(mode, "mode");
        this.endpointing = Objects.requireNonNull(endpointing, "endpointing");
        this.userAwayTimeout = Objects.requireNonNull(userAwayTimeout, "userAwayTimeout");
        if (userAwayTimeout.isNegative() || userAwayTimeout.isZero()) {
            throw new IllegalArgumentException("userAwayTimeout must be positive");
        }
        this.sttEnabled = sttEnabled;
        this.callbacks = Objects.requireNonNull(callbacks, "callbacks");
        Objects.requireNonNull(interruptionSource, "interruptionSource");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.tracker = new EndpointingTracker(loop);
        this.bargeInTracker = new BargeInTracker(loop, clock, interruptionSource, callbacks);
    }

    /** Installs the semantic endpointing evaluator while retaining the legacy fixed fallback hook. */
    public void setEouEvaluator(EouEvaluator eouEvaluator) {
        ensureLoopAndOpen();
        this.eouEvaluator = Objects.requireNonNull(eouEvaluator, "eouEvaluator");
    }

    /** Replaces turn policy after a handoff while cancelling any pending endpointing work. */
    public void reconfigure(TurnMode mode, EndpointingOptions endpointing, boolean sttEnabled) {
        ensureLoopAndOpen();
        clearUserTurn();
        this.mode = Objects.requireNonNull(mode, "mode");
        this.endpointing = Objects.requireNonNull(endpointing, "endpointing");
        this.sttEnabled = sttEnabled;
        this.currentLanguage = "auto";
    }

    /** Re-evaluates an already-active user utterance when a new speech generation becomes active. */
    public void onActiveSpeechChanged() {
        ensureLoopAndOpen();
        bargeInTracker.onActiveSpeechChanged();
    }

    /** Applies one VAD transition. STT mode deliberately ignores the independent VAD stream. */
    public void onVadEvent(VadEvent event) {
        ensureLoopAndOpen();
        Objects.requireNonNull(event, "event");
        if (mode == TurnMode.STT) {
            return;
        }
        switch (event.type()) {
            case START_OF_SPEECH -> {
                bargeInTracker.start(event.speechDuration());
                startSpeech();
                bargeInTracker.evaluate();
            }
            case END_OF_SPEECH -> {
                bargeInTracker.update(event.speechDuration());
                bargeInTracker.evaluate();
                if (turnOpen) {
                    endSpeech();
                    bargeInTracker.finishUtterance(event.speechDuration());
                } else {
                    /* A stray end boundary must not emit a spurious SPEAKING -> LISTENING. */
                    bargeInTracker.end();
                }
            }
            case INFERENCE_DONE -> {
                bargeInTracker.update(event.speechDuration());
                bargeInTracker.evaluate();
            }
        }
    }

    /** Applies one STT transition and attributes its transcript to the supplied language. */
    public void onSttEvent(SpeechEvent event, String language) {
        ensureLoopAndOpen();
        Objects.requireNonNull(event, "event");
        String eventLanguage = normalizeLanguage(language);
        currentLanguage = eventLanguage;
        switch (event.type()) {
            case START_OF_SPEECH -> {
                /*
                 * STT start marks a new utterance even when its event crosses the VAD start on
                 * another worker. Releasing the late-final fence here prevents a provider race
                 * from dropping the next turn's final transcript.
                 */
                releaseLateFinalFence();
                if (turnOpen || mode != TurnMode.VAD && mode != TurnMode.EOT) {
                    startBoundaryReceived = true;
                }
                /*
                 * VAD/EOU own utterance boundaries through VAD events. A late STT start event
                 * arriving after VAD END must not reopen the barge-in tracker and self-interrupt
                 * the reply that the just-finished user turn scheduled.
                 */
                if (mode != TurnMode.VAD && mode != TurnMode.EOT
                        || bargeInTracker.isActive()) {
                    bargeInTracker.start(Duration.ZERO);
                }
                if (mode != TurnMode.VAD && mode != TurnMode.EOT) {
                    startSpeech();
                }
                bargeInTracker.evaluate();
            }
            case END_OF_SPEECH -> {
                bargeInTracker.evaluate();
                if (mode == TurnMode.EOT) {
                    /*
                     * VAD owns active speech boundaries in EOU sessions; an early STT end event
                     * must not cut off open VAD speech or call endSpeech twice.
                     */
                    if (turnOpen && !endpointPending && !speechBoundaryReceived) {
                        endSpeech();
                        bargeInTracker.finishUtterance(Duration.ZERO);
                    }
                } else if (mode != TurnMode.VAD) {
                    if (turnOpen) {
                        endSpeech();
                        bargeInTracker.finishUtterance(Duration.ZERO);
                    } else {
                        bargeInTracker.end();
                    }
                }
            }
            case INTERIM_TRANSCRIPT -> {
                if (shouldTrackBargeInTranscript()) {
                    bargeInTracker.recordTranscript(event.data().text(), false);
                }
                /* Evaluate before endpointing can complete and commit this user turn. */
                bargeInTracker.evaluate();
                onInterim(event.data().text(), eventLanguage);
            }
            case FINAL_TRANSCRIPT -> {
                if (shouldTrackBargeInTranscript()) {
                    bargeInTracker.recordTranscript(event.data().text(), true);
                }
                /* Evaluate before endpointing can complete and commit this user turn. */
                bargeInTracker.evaluate();
                onFinal(event.data().text(), eventLanguage);
            }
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
        currentLanguage = eventLanguage;
        releaseLateFinalFence();
        if (!turnOpen) {
            openTurn();
        }
        startBoundaryReceived = true;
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
        bargeInTracker.reset();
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
        bargeInTracker.close();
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
            if (mode == TurnMode.VAD || mode == TurnMode.EOT) {
                return;
            }
            openTurn();
        }
        if (endpointPending) {
            /*
             * A late interim during the endpointing attribution window must not reopen user
             * speech state or cancel the away deadline.
             */
            buffer.setInterim(cleaned);
            return;
        }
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
                openTurn();
            }
            buffer.appendFinal(cleaned);
            transition(UserState.SPEAKING);
            restartAwayTimer();
            return;
        }
        if (ignoreTranscriptsUntilBoundary) {
            return;
        }
        if (!turnOpen) {
            if (mode == TurnMode.VAD) {
                return;
            }
            // EOU/STT finals can win the cross-provider race before VAD START; keep the
            // transcript so the later speech boundary does not lose the user's utterance.
            openTurn();
        }
        buffer.appendFinal(cleaned);
        if (mode == TurnMode.EOT
                && endpointPending
                && eouAwaitingTranscript
                && eouEvaluator != null) {
            // A VAD end can win the cross-provider race before STT delivers its final transcript.
            eouAwaitingTranscript = false;
            tracker.cancelEndpointing();
            minDelayElapsed = false;
            startEouAttempt(false);
            return;
        }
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
        cancelEou();
        if (!turnOpen) {
            openTurn();
        }
        startBoundaryReceived = true;
        speechBoundaryReceived = true;
        tracker.cancelEndpointing();
        tracker.cancelAway();
        endpointPending = false;
        minDelayElapsed = false;
        transition(UserState.SPEAKING);
    }

    private void endSpeech() {
        if (!turnOpen) {
            return;
        }
        speechBoundaryReceived = true;
        if (mode == TurnMode.MANUAL) {
            transition(UserState.LISTENING);
            restartAwayTimer();
            return;
        }
        endpointPending = true;
        minDelayElapsed = false;
        speechEndedAt = clock.instant();
        restartAwayTimer();
        if (mode == TurnMode.EOT
                && eouEvaluator != null
                && sttEnabled
                && buffer.currentText() == null) {
            eouAwaitingTranscript = true;
            startEndpointingWindow(
                    speechEndedAt,
                    endpointing.maxDelay(),
                    endpointing.maxDelay(),
                    endpointing.maxDelay());
        } else if (mode == TurnMode.EOT) {
            startEouAttempt(true);
        } else {
            startFixedEndpointing();
        }
        // Publish only after every timer and endpoint flag is visible to loop observers.
        transition(UserState.LISTENING);
    }

    /** Starts the semantic evaluator for one end-of-speech boundary. */
    private void startEouAttempt(boolean resetAnchor) {
        cancelEou();
        if (resetAnchor || speechEndedAt == null) {
            speechEndedAt = clock.instant();
        }
        long generation = eouGeneration;
        String candidate = buffer.currentText();
        String transcript = candidate == null ? "" : candidate;
        if (eouEvaluator == null) {
            startFixedEndpointing();
            return;
        }
        eouPending = true;
        eouAwaitingTranscript = false;
        Duration maxWait = remaining(speechEndedAt, endpointing.maxDelay());
        EouRequest request = new EouRequest(
                generation, transcript, currentLanguage, maxWait);
        AutoCloseable handle;
        try {
            handle = eouEvaluator.start(request, this::onEouDecision);
        } catch (Throwable failure) {
            LOGGER.warn("Unable to start semantic endpointing; using fixed delays", failure);
            eouPending = false;
            eouAwaitingTranscript = false;
            startFixedEndpointing();
            return;
        }
        if (eouPending && eouGeneration == generation) {
            eouCancellation = handle;
        } else {
            closeQuietly(handle);
        }
    }

    /** Applies a generation-checked semantic decision; stale predictions vanish silently. */
    private void onEouDecision(long generation, EouAction action) {
        if (closed || generation != eouGeneration || !eouPending) {
            return;
        }
        eouPending = false;
        eouAwaitingTranscript = false;
        AutoCloseable handle = eouCancellation;
        eouCancellation = null;
        closeQuietly(handle);
        if (!endpointPending || !turnOpen) {
            return;
        }
        if (action == EouAction.EXTEND_TO_MAX_DELAY) {
            startExtendedEndpointing();
        } else {
            startFixedEndpointing();
        }
    }

    /** Starts the fixed fallback shared by VAD, STT, and the semantic EOU hook. */
    private void startFixedEndpointing() {
        ensureLoopAndOpen();
        if (!endpointPending || !turnOpen) {
            return;
        }
        Instant anchor = speechEndedAt == null ? clock.instant() : speechEndedAt;
        startEndpointingWindow(
                anchor,
                endpointing.minDelay(),
                endpointing.minDelay().plus(endpointing.sttFinalTimeout()),
                endpointing.maxDelay());
    }

    /** Extends ambiguous pauses to the hard maxDelay bound. */
    private void startExtendedEndpointing() {
        ensureLoopAndOpen();
        if (!endpointPending || !turnOpen) {
            return;
        }
        Instant anchor = speechEndedAt == null ? clock.instant() : speechEndedAt;
        startEndpointingWindow(
                anchor, endpointing.maxDelay(), endpointing.maxDelay(), endpointing.maxDelay());
    }

    /** Resolves remaining timers from end-of-speech so inference latency never adds delay. */
    private void startEndpointingWindow(
            Instant anchor,
            Duration plannedMin,
            Duration plannedSttFinal,
            Duration plannedMax) {
        Duration minDelay = remaining(anchor, plannedMin);
        Duration sttFinalDelay = remaining(anchor, plannedSttFinal);
        Duration maxDelay = remaining(anchor, plannedMax);
        if (maxDelay.isZero()) {
            minDelayElapsed = true;
            finishAutomaticTurn();
            return;
        }
        if (minDelay.isZero()) {
            minDelayElapsed = true;
            if (!sttEnabled || buffer.hasFinalTranscript()) {
                finishAutomaticTurn();
                return;
            }
        }
        tracker.startEndpointing(
                minDelay,
                sttFinalDelay,
                maxDelay,
                () -> {
                    minDelayElapsed = true;
                    if (!sttEnabled || buffer.hasFinalTranscript()) {
                        finishAutomaticTurn();
                    }
                },
                this::finishAutomaticTurn,
                this::finishAutomaticTurn);
    }

    private Duration remaining(Instant anchor, Duration planned) {
        Duration elapsed = Duration.between(anchor, clock.instant());
        Duration remaining = planned.minus(elapsed);
        return remaining.isNegative() ? Duration.ZERO : remaining;
    }

    private void cancelEou() {
        eouGeneration++;
        eouPending = false;
        eouAwaitingTranscript = false;
        AutoCloseable handle = eouCancellation;
        eouCancellation = null;
        closeQuietly(handle);
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable failure) {
            LOGGER.warn("EOU attempt cancellation failed", failure);
        }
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
        boolean sawStartBoundary = startBoundaryReceived;
        resetTurn();
        transition(UserState.LISTENING);
        restartAwayTimer();
        if (automatic && sttEnabled && mode != TurnMode.MANUAL && sawStartBoundary) {
            /*
             * Final-only STT providers never emit START_OF_SPEECH; fencing their next final
             * would drop the next utterance, so only boundary-capable turns engage the fence.
             */
            ignoreTranscriptsUntilBoundary = true;
            tracker.scheduleLateFinal(
                    endpointing.sttFinalTimeout(),
                    () -> ignoreTranscriptsUntilBoundary = false);
        }
        if (notify) {
            bargeInTracker.dispatchTurn(text);
        }
        bargeInTracker.end();
    }

    private void openTurn() {
        resetTurn();
        turnOpen = true;
        tracker.cancelAway();
        transition(UserState.SPEAKING);
    }

    private void resetTurn() {
        cancelEou();
        turnOpen = false;
        startBoundaryReceived = false;
        speechBoundaryReceived = false;
        endpointPending = false;
        minDelayElapsed = false;
        speechEndedAt = null;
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

    /** Rejects late-fenced text and VAD-mode STT fragments with no attributed user boundary. */
    private boolean shouldTrackBargeInTranscript() {
        if (ignoreTranscriptsUntilBoundary && mode != TurnMode.MANUAL) {
            return false;
        }
        /*
         * A late STT final can arrive after VAD already ended the utterance and closed the
         * barge-in tracker. Recording it would restart the tracker and let its timer interrupt the
         * upcoming assistant reply, so endpoint-pending transcripts only count while speech is
         * still actively tracked.
         */
        if (endpointPending && !bargeInTracker.isActive()) {
            return false;
        }
        return mode != TurnMode.VAD && mode != TurnMode.EOT
                || turnOpen
                || bargeInTracker.isActive();
    }

    /** Counts Latin words and CJK code points for focused policy tests and diagnostics. */
    public static int spokenWordCount(String text) {
        return BargeInTracker.spokenWordCount(text);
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

        /** Requests interruption of the supplied active speech generation. */
        default void onBargeIn(long speechGeneration) {
            // Optional for isolated turn-state tests.
        }

        /** Returns the interruption barrier before an automatic user-turn commit is released. */
        default CompletableFuture<Void> onBargeInAsync(long speechGeneration) {
            onBargeIn(speechGeneration);
            return CompletableFuture.completedFuture(null);
        }
    }

    /** Dynamic policy snapshot for the speech currently owning the scheduler's engine slot. */
    public record ActiveInterruption(
            long speechGeneration,
            InterruptionOptions options,
            boolean allowInterruptions) {
        public ActiveInterruption {
            Objects.requireNonNull(options, "options");
        }
    }

    /** Supplies the current policy without exposing scheduler mutable state to provider threads. */
    @FunctionalInterface
    public interface InterruptionSource {
        ActiveInterruption active();
    }

    /** One generation-tagged semantic endpointing request. */
    public record EouRequest(
            long generation, String transcript, String language, Duration maxWait) {
        public EouRequest {
            Objects.requireNonNull(transcript, "transcript");
            Objects.requireNonNull(language, "language");
            Objects.requireNonNull(maxWait, "maxWait");
        }
    }

    /** Outcome of semantic endpointing applied to the current end-of-speech boundary. */
    public enum EouAction {
        COMMIT_AT_MIN_DELAY,
        EXTEND_TO_MAX_DELAY
    }

    /** Off-loop-capable evaluator port; returned handles cancel stale inference. */
    @FunctionalInterface
    public interface EouEvaluator {
        AutoCloseable start(EouRequest request, BiConsumer<Long, EouAction> decision);
    }
}
