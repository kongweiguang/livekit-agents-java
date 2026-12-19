/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.internal.audio.AudioTimeline;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.turn.EndpointingPolicy.PauseContext;
import io.github.kongweiguang.livekit.agents.internal.turn.EndpointingPolicy.ResolvedDelays;
import io.github.kongweiguang.livekit.agents.internal.turn.EndpointingTracker.Deadlines;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.LongFunction;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Loop-confined serial user-turn state machine with explicit lifecycle states and monotonic
 * {@code (turnId, speechRevision, transcriptRevision)} versioning.
 *
 * <p>Design invariants:
 * <ul>
 *   <li>Each {@code turnId} commits at most once via the {@code COMMITTING} gate.
 *   <li>Speech resumption increments {@code speechRevision}, cancels in-flight EOT and speculative
 *       generation, and requires fresh recognition (or bounded STT timeout) before commit (P0-06).
 *   <li>A single canonical {@code lastSpeechEndSample} drives 200 ms preemptive EOT predictions,
 *       confirmed EOS, and endpointing deadlines; when a monotonic {@code sampleToInstant} mapping
 *       is installed, deadlines anchor directly to media sample time without loop-backlog drift
 *       (P1-03, P1-04 / B03).
 *   <li>Configured {@code "auto"} / fallback language never overwrites detected language, and
 *       detected language clears on turn reset (P2-06 / B01).
 *   <li>Reliable VAD drives barge-in strictly from VAD speech durations without wall-clock
 *       inflation (B13).
 * </ul>
 */
public final class TurnController implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(TurnController.class);

    /** Explicit lifecycle states replacing fragmented boolean turn flags. */
    public enum State {
        IDLE,
        SPEAKING,
        PAUSING,
        ENDPOINTING,
        COMMITTING,
        CLOSED
    }

    private final SessionLoop loop;
    private final Duration userAwayTimeout;
    private final Callbacks callbacks;
    private final EndpointingTracker tracker;
    private final TurnTranscriptBuffer buffer = new TurnTranscriptBuffer();
    private final BargeInTracker bargeInTracker;
    private final Clock clock;

    private TurnMode mode;
    private TurnHandlingOptions turnHandling;
    private EndpointingPolicy endpointingPolicy;
    private boolean sttEnabled;
    private Vad.Capabilities vadCapabilities;
    private int sampleRate;
    private EotCoordinator eotCoordinator;
    private LongFunction<Instant> sampleToInstant;

    private State state = State.IDLE;
    private UserState userState = UserState.AWAY;

    private long turnId;
    private long speechRevision;
    private boolean sawStartBoundary;
    private boolean lateFinalFenceActive;

    private String configuredLanguage;
    private String detectedLanguage;

    private long turnStartSample = -1L;
    private long currentSpeechStartSample = -1L;
    private long lastSpeechEndSample = -1L;
    private Instant lastSpeechEndTime;
    private Instant minDeadline;
    private Instant sttFinalDeadline;
    private Instant hardDeadline;

    private long eotRequestSequence;
    private long activeEotRequestId = -1L;
    private long eotAttemptSpeechRevision = -1L;
    private boolean eotAwaiting;
    private boolean eotExtendToMaxDelay;
    private AutoCloseable eotCancellation;

    /** Creates the primary v2 turn controller configured by {@link TurnHandlingOptions}. */
    public TurnController(
            SessionLoop loop,
            TurnMode mode,
            TurnHandlingOptions turnHandling,
            Duration userAwayTimeout,
            boolean sttEnabled,
            Vad.Capabilities vadCapabilities,
            int sampleRate,
            String configuredLanguage,
            Callbacks callbacks,
            InterruptionSource interruptionSource,
            EotCoordinator eotCoordinator,
            Clock clock) {
        this.loop = Objects.requireNonNull(loop, "loop");
        this.mode = Objects.requireNonNull(mode, "mode");
        this.turnHandling = Objects.requireNonNull(turnHandling, "turnHandling");
        EndpointingOptions resolvedEndpointing = turnHandling.resolveEndpointing(mode);
        this.endpointingPolicy = new EndpointingPolicy(resolvedEndpointing);
        this.userAwayTimeout = Objects.requireNonNull(userAwayTimeout, "userAwayTimeout");
        if (userAwayTimeout.isNegative() || userAwayTimeout.isZero()) {
            throw new IllegalArgumentException("userAwayTimeout must be positive");
        }
        this.sttEnabled = sttEnabled;
        this.vadCapabilities = Objects.requireNonNull(vadCapabilities, "vadCapabilities");
        if (sampleRate <= 0) {
            throw new IllegalArgumentException("sampleRate must be positive");
        }
        this.sampleRate = sampleRate;
        this.configuredLanguage = normalizeExplicitLanguage(configuredLanguage);
        this.callbacks = Objects.requireNonNull(callbacks, "callbacks");
        Objects.requireNonNull(interruptionSource, "interruptionSource");
        this.eotCoordinator = eotCoordinator;
        this.clock = Objects.requireNonNull(clock, "clock");
        this.tracker = new EndpointingTracker(loop);
        this.bargeInTracker = new BargeInTracker(
                loop,
                clock,
                interruptionSource,
                callbacks,
                isReliableVad(mode, vadCapabilities),
                this::discardTurnAfterBackchannel);
    }

    /** Installs the streaming EOT coordinator for {@link TurnMode#EOT}. */
    public void setEotCoordinator(EotCoordinator eotCoordinator) {
        ensureLoopAndOpen();
        this.eotCoordinator = eotCoordinator;
    }

    /**
     * Installs a monotonic mapping from absolute normalized input sample index to instant so
     * endpointing deadlines anchor directly to media sample time instead of loop arrival time
     * (P1-04 / B03).
     */
    public void setSampleClock(LongFunction<Instant> sampleToInstant) {
        ensureLoopAndOpen();
        this.sampleToInstant = sampleToInstant;
    }

    /**
     * Installs a supplier returning remaining queued/in-flight assistant playback duration so
     * {@link InterruptionOptions#backchannelBoundaryEnd()} suppresses late-turn backchannels.
     */
    public void setRemainingAgentAudioSupplier(Supplier<Duration> remainingAgentAudioSupplier) {
        ensureLoopAndOpen();
        this.bargeInTracker.setRemainingAgentAudioSupplier(remainingAgentAudioSupplier);
    }

    /** Replaces full turn-handling policy after an agent handoff. */
    public void reconfigure(
            TurnMode mode,
            TurnHandlingOptions turnHandling,
            boolean sttEnabled,
            Vad.Capabilities vadCapabilities,
            String configuredLanguage) {
        ensureLoopAndOpen();
        clearUserTurn();
        this.mode = Objects.requireNonNull(mode, "mode");
        this.turnHandling = Objects.requireNonNull(turnHandling, "turnHandling");
        this.endpointingPolicy.reconfigure(turnHandling.resolveEndpointing(mode));
        this.sttEnabled = sttEnabled;
        this.vadCapabilities = Objects.requireNonNull(vadCapabilities, "vadCapabilities");
        this.configuredLanguage = normalizeExplicitLanguage(configuredLanguage);
        this.detectedLanguage = null;
        this.bargeInTracker.setReliableVad(isReliableVad(mode, vadCapabilities));
    }

    /** Notifies dynamic endpointing and backchannel boundary tracking when agent audio starts. */
    public void onAgentSpeechStart() {
        ensureLoopAndOpen();
        Instant now = clock.instant();
        endpointingPolicy.onAgentSpeechStart(now);
        bargeInTracker.onAgentSpeechStart(now);
    }

    /** Notifies dynamic endpointing and interruption tracking when agent audio stops. */
    public void onAgentSpeechEnd() {
        ensureLoopAndOpen();
        endpointingPolicy.onAgentSpeechEnd(clock.instant());
        bargeInTracker.onAgentSpeechEnd();
    }

    /** Re-evaluates an already-active user utterance when a new speech generation becomes active. */
    public void onActiveSpeechChanged() {
        ensureLoopAndOpen();
        bargeInTracker.onActiveSpeechChanged();
    }

    /** Applies one VAD transition; STT mode ignores the independent VAD stream. */
    public void onVadEvent(VadEvent event) {
        ensureLoopAndOpen();
        Objects.requireNonNull(event, "event");
        if (mode == TurnMode.STT || state == State.COMMITTING) {
            return;
        }
        switch (event.type()) {
            case START_OF_SPEECH -> handleVadStartOfSpeech(event);
            case INFERENCE_DONE -> handleVadInferenceDone(event);
            case END_OF_SPEECH -> handleVadEndOfSpeech(event);
        }
    }

    /** Applies one STT transition without allowing blank/auto/fallback events to clobber detected language. */
    public void onSttEvent(SpeechEvent event, String language) {
        ensureLoopAndOpen();
        Objects.requireNonNull(event, "event");
        String eventExplicitLanguage = resolveExplicitLanguage(event.data().language(), language);
        switch (event.type()) {
            case START_OF_SPEECH -> handleSttStartOfSpeech(eventExplicitLanguage);
            case END_OF_SPEECH -> handleSttEndOfSpeech();
            case PREFLIGHT_TRANSCRIPT ->
                    handleSttPreflight(event.data().text(), eventExplicitLanguage);
            case INTERIM_TRANSCRIPT ->
                    handleSttInterim(event.data().text(), eventExplicitLanguage);
            case FINAL_TRANSCRIPT ->
                    handleSttFinal(
                            event.data().text(), eventExplicitLanguage, event.audioEndSample());
        }
    }

    /** Buffers explicit/manual text without implicitly starting automatic endpointing. */
    public void onManualTranscript(String text, String language) {
        ensureLoopAndOpen();
        String cleaned = clean(text);
        if (cleaned == null) {
            return;
        }
        String explicit = normalizeExplicitLanguage(language);
        releaseLateFinalFence();
        if (!isTurnActive()) {
            openTurn(clock.instant());
        } else if (state == State.PAUSING || state == State.ENDPOINTING) {
            resumeSpeech(clock.instant());
        }
        // P2-A: Apply explicit language after turn initialization so openTurn never erases it.
        if (explicit != null) {
            detectedLanguage = explicit;
        }
        String transcriptLanguage = formatTranscriptLanguage(explicit);
        sawStartBoundary = true;
        tracker.cancelEndpointing();
        tracker.cancelEotTimeout();
        tracker.cancelAway();
        buffer.appendFinal(cleaned, speechRevision);
        transitionUserState(UserState.SPEAKING);
        callbacks.onTranscript(cleaned, true, transcriptLanguage);
        restartAwayTimer();
    }

    /**
     * Records direct user text input (for example {@code lk.chat} or {@code generateReply(text)})
     * without synthesizing {@link UserState#SPEAKING} or {@code UserInputTranscribed} events.
     *
     * <p>LiveKit frontends already display their own outgoing chat messages; emitting a synthetic
     * STT transcript for typed text would echo duplicates back over {@code lk.transcription}.
     */
    public void onTextInput(String text) {
        ensureLoopAndOpen();
        String cleaned = clean(text);
        if (cleaned == null) {
            return;
        }
        releaseLateFinalFence();
        if (!isTurnActive()) {
            openTurn(clock.instant(), false);
        } else if (state == State.PAUSING || state == State.ENDPOINTING) {
            speechRevision++;
            cancelInFlightEot();
            callbacks.onCancelSpeculative();
            state = State.SPEAKING;
        }
        sawStartBoundary = true;
        tracker.cancelEndpointing();
        tracker.cancelEotTimeout();
        tracker.cancelAway();
        buffer.appendFinal(cleaned, speechRevision);
        restartAwayTimer();
    }

    /**
     * Commits the buffered turn once and returns its text.
     *
     * <p>Automatic modes use {@link #completeTurn(String, boolean)} internally; MANUAL mode commits
     * explicitly through this method.
     */
    public Optional<String> commitUserTurn() {
        return commitUserTurnWithId().map(CompletedTurn::text);
    }

    /** Commits the buffered turn once, preserving its monotonic {@code turnId} for hook ordering. */
    public Optional<CompletedTurn> commitUserTurnWithId() {
        ensureLoopAndOpen();
        String text = buffer.currentText();
        if (!isTurnActive() || text == null) {
            return Optional.empty();
        }
        long committedTurnId = turnId;
        completeTurn(text, false);
        return Optional.of(new CompletedTurn(committedTurnId, text));
    }

    /** Discards all uncommitted interim/final text and cancels pending endpointing/EOT/speculative work. */
    public void clearUserTurn() {
        ensureLoopAndOpen();
        tracker.cancelEndpointing();
        tracker.cancelEotTimeout();
        releaseLateFinalFence();
        callbacks.onCancelSpeculative();
        resetTurnState();
        state = State.IDLE;
        bargeInTracker.releaseCandidateOnTurnEnd(false, false);
        bargeInTracker.reset();
        transitionUserState(UserState.LISTENING);
        restartAwayTimer();
    }

    /** Returns the current explicit state-machine state. */
    public State state() {
        ensureLoopAndOpen();
        return state;
    }

    /** Returns the latest loop-published user state for diagnostics and session events. */
    public UserState userState() {
        ensureLoopAndOpen();
        return userState;
    }

    /** Returns an immutable snapshot of current turn state, version numbers, and deadlines. */
    public TurnSnapshot snapshot() {
        ensureLoopAndOpen();
        return new TurnSnapshot(
                turnId,
                speechRevision,
                buffer.transcriptRevision(),
                state,
                buffer.currentText(),
                detectedLanguage,
                lastSpeechEndSample,
                lastSpeechEndTime,
                minDeadline,
                hardDeadline);
    }

    /** Cancels timers and in-flight EOT predictions without emitting a final state transition. */
    @Override
    public void close() {
        ensureLoop();
        if (state == State.CLOSED) {
            return;
        }
        tracker.close();
        state = State.CLOSED;
        callbacks.onCancelSpeculative();
        resetTurnState();
        bargeInTracker.close();
    }

    /** Counts Latin words and CJK code points consistently across turn and barge-in policies. */
    public static int spokenWordCount(String text) {
        return BargeInTracker.spokenWordCount(text);
    }

    private void handleVadStartOfSpeech(VadEvent event) {
        Instant now = clock.instant();
        Instant speechStartTime = backdate(now, event.speechDuration(), event.inferenceDuration());
        long speechSamples = AudioTimeline.toSamples(event.speechDuration(), sampleRate);
        long startSample = event.sampleIndex() > 0
                ? Math.max(0L, event.sampleIndex() - speechSamples)
                : -1L;

        bargeInTracker.start(event.speechDuration());
        releaseLateFinalFence();

        if (!isTurnActive()) {
            openTurn(speechStartTime);
            turnStartSample = startSample;
            currentSpeechStartSample = startSample;
        } else {
            resumeSpeech(speechStartTime);
            if (turnStartSample < 0 && startSample >= 0) {
                turnStartSample = startSample;
            }
            if (startSample >= 0) {
                currentSpeechStartSample = startSample;
            }
        }
        sawStartBoundary = true;
        endpointingPolicy.onUserSpeechStart(speechStartTime, bargeInTracker.isInPausedCandidate());
        bargeInTracker.evaluate();
    }

    private void handleVadInferenceDone(VadEvent event) {
        if (state == State.SPEAKING || state == State.PAUSING) {
            bargeInTracker.updateFromVad(event.speechDuration(), event.rawAccumulatedSpeech());
            bargeInTracker.evaluate();
            if (state == State.IDLE || state == State.CLOSED) {
                return;
            }
        }

        if (mode != TurnMode.EOT) {
            return;
        }

        if (state == State.PAUSING
                && event.rawAccumulatedSpeech().compareTo(Duration.ZERO) > 0) {
            resumeSpeech(clock.instant());
            return;
        }

        Duration eotSilenceThreshold = turnHandling.eotMinSilenceDuration();
        if (state == State.SPEAKING
                && event.rawAccumulatedSpeech().isZero()
                && event.rawAccumulatedSilence().compareTo(eotSilenceThreshold) >= 0
                && eotAttemptSpeechRevision != speechRevision) {
            state = State.PAUSING;
            updateLastSpeechEndSample(event);
            long turnSamples = computeTurnSamplesFromCanonicalEnd();
            triggerEotPrediction(turnSamples);
        }
    }

    private void handleVadEndOfSpeech(VadEvent event) {
        Instant now = clock.instant();
        bargeInTracker.updateFromVad(event.speechDuration(), event.rawAccumulatedSpeech());
        bargeInTracker.evaluate();
        if (state == State.IDLE || state == State.CLOSED) {
            bargeInTracker.end();
            return;
        }
        if (state != State.SPEAKING && state != State.PAUSING) {
            bargeInTracker.end();
            return;
        }

        updateLastSpeechEndSample(event);
        Instant speechEndTime = resolveSpeechEndAnchor(event, now);
        endSpeech(speechEndTime, event.speechDuration(), computeTurnSamplesFromCanonicalEnd());
    }

    private void handleSttStartOfSpeech(String eventExplicitLanguage) {
        releaseLateFinalFence();
        if (isTurnActive() || (mode != TurnMode.VAD && mode != TurnMode.EOT)) {
            sawStartBoundary = true;
        }
        if ((mode != TurnMode.VAD && mode != TurnMode.EOT) || bargeInTracker.isActive()) {
            bargeInTracker.start(Duration.ZERO);
        }
        if (mode != TurnMode.VAD && mode != TurnMode.EOT) {
            Instant now = clock.instant();
            if (!isTurnActive()) {
                openTurn(now);
            } else {
                resumeSpeech(now);
            }
            endpointingPolicy.onUserSpeechStart(now, bargeInTracker.isInPausedCandidate());
        }
        if (detectedLanguage == null && eventExplicitLanguage != null) {
            detectedLanguage = eventExplicitLanguage;
        }
        bargeInTracker.evaluate();
    }

    private void handleSttEndOfSpeech() {
        bargeInTracker.evaluate();
        if (state == State.IDLE || state == State.CLOSED) {
            bargeInTracker.end();
            return;
        }
        if (mode == TurnMode.EOT) {
            /*
             * VAD owns active speech boundaries in EOT mode; an early STT END_OF_SPEECH must not
             * cut off active VAD speech or double-trigger endpointing.
             */
            if ((state == State.SPEAKING || state == State.PAUSING) && !sawStartBoundary) {
                endSpeech(clock.instant(), Duration.ZERO, 0L);
            }
        } else if (mode != TurnMode.VAD) {
            if (state == State.SPEAKING || state == State.PAUSING) {
                endSpeech(clock.instant(), Duration.ZERO, 0L);
            } else if (!isTurnActive()) {
                bargeInTracker.end();
            }
        }
    }

    private void handleSttPreflight(String text, String eventExplicitLanguage) {
        String cleaned = clean(text);
        if (cleaned == null) {
            return;
        }
        boolean accepted = (!lateFinalFenceActive || mode == TurnMode.MANUAL)
                && (isTurnActive() || (mode != TurnMode.VAD && mode != TurnMode.EOT));
        if (accepted && !isTurnActive()) {
            openTurn(clock.instant());
        }
        if (accepted && eventExplicitLanguage != null) {
            detectedLanguage = eventExplicitLanguage;
        }
        String transcriptLanguage = formatTranscriptLanguage(eventExplicitLanguage);
        callbacks.onTranscript(cleaned, false, transcriptLanguage);
        if (!accepted) {
            return;
        }
        buffer.setPreflight(cleaned);
        if (state != State.ENDPOINTING) {
            transitionUserState(UserState.SPEAKING);
            tracker.cancelAway();
            if (mode == TurnMode.MANUAL) {
                restartAwayTimer();
            }
        }
        if (mode != TurnMode.MANUAL) {
            String candidate = buffer.currentText();
            if (candidate != null) {
                callbacks.onPreemptiveGeneration(new PreemptiveGenerationEvent(
                        turnId,
                        speechRevision,
                        buffer.transcriptRevision(),
                        candidate,
                        effectiveLanguage()));
            }
        }
    }

    private void handleSttInterim(String text, String eventExplicitLanguage) {
        String cleaned = clean(text);
        if (cleaned == null) {
            return;
        }
        BargeInTracker.TranscriptOutcome outcome = BargeInTracker.TranscriptOutcome.NONE;
        if (shouldTrackBargeInTranscript()) {
            outcome = bargeInTracker.onTranscript(cleaned, false);
        } else {
            bargeInTracker.evaluate();
        }
        if (outcome == BargeInTracker.TranscriptOutcome.BACKCHANNEL_DISCARDED) {
            return;
        }
        boolean accepted = state != State.CLOSED
                && (!lateFinalFenceActive || mode == TurnMode.MANUAL)
                && (isTurnActive() || (mode != TurnMode.VAD && mode != TurnMode.EOT));
        // P2-A: Open the turn before recording detected language so resetTurnState never erases it.
        if (accepted && !isTurnActive()) {
            openTurn(clock.instant());
        }
        if (accepted && eventExplicitLanguage != null) {
            detectedLanguage = eventExplicitLanguage;
        }
        String transcriptLanguage = formatTranscriptLanguage(eventExplicitLanguage);
        callbacks.onTranscript(cleaned, false, transcriptLanguage);
        if (!accepted) {
            return;
        }
        boolean hadPreflight = buffer.hasPreflight();
        buffer.setInterim(cleaned);
        if (hadPreflight && buffer.isPreflightDiverged() && mode != TurnMode.MANUAL) {
            callbacks.onPreemptiveStale(new PreemptiveStaleEvent(
                    turnId,
                    speechRevision,
                    buffer.transcriptRevision(),
                    buffer.currentText()));
        }
        if (state == State.ENDPOINTING) {
            /* Late interim during endpointing keeps UserState.LISTENING and preserves away deadline. */
            return;
        }
        transitionUserState(UserState.SPEAKING);
        tracker.cancelAway();
        if (mode == TurnMode.MANUAL) {
            restartAwayTimer();
        }
    }

    private void handleSttFinal(String text, String eventExplicitLanguage, long audioEndSample) {
        String cleaned = clean(text);
        if (cleaned == null) {
            return;
        }
        // P0-C: Drop delayed finals whose exclusive end sample falls at or before active utterance start.
        if (audioEndSample >= 0
                && currentSpeechStartSample > 0
                && audioEndSample <= currentSpeechStartSample) {
            return;
        }
        BargeInTracker.TranscriptOutcome outcome = BargeInTracker.TranscriptOutcome.NONE;
        if (shouldTrackBargeInTranscript()) {
            outcome = bargeInTracker.onTranscript(cleaned, true);
        } else {
            bargeInTracker.evaluate();
        }
        if (outcome == BargeInTracker.TranscriptOutcome.BACKCHANNEL_DISCARDED) {
            // Backchannel discard already reset turn state and resumed playback (P1-06);
            // never append text, emit transcript, or reopen an EOT turn.
            return;
        }
        boolean accepted = state != State.CLOSED
                && (mode == TurnMode.MANUAL
                        || (!lateFinalFenceActive
                                && (isTurnActive() || mode == TurnMode.STT)));
        // P2-A: Initialize turn state before recording detectedLanguage on the first STT event.
        if (accepted && !isTurnActive()) {
            openTurn(clock.instant());
        }
        if (accepted && eventExplicitLanguage != null) {
            detectedLanguage = eventExplicitLanguage;
        }
        String transcriptLanguage = formatTranscriptLanguage(eventExplicitLanguage);
        callbacks.onTranscript(cleaned, true, transcriptLanguage);
        if (state == State.CLOSED) {
            return;
        }
        if (mode == TurnMode.MANUAL) {
            buffer.appendFinal(cleaned, speechRevision);
            transitionUserState(UserState.SPEAKING);
            restartAwayTimer();
            return;
        }
        if (lateFinalFenceActive) {
            return;
        }
        if (!isTurnActive()) {
            // Only TurnMode.STT opens a new turn purely from a bare FINAL_TRANSCRIPT (P1-05).
            return;
        }
        buffer.appendFinal(cleaned, speechRevision);
        String combined = buffer.currentText();
        if (combined != null) {
            // Always emit so PreemptiveGeneration can advance transcriptRevision on an identical
            // final confirming a preflight without starting a second LLM call.
            callbacks.onPreemptiveGeneration(new PreemptiveGenerationEvent(
                    turnId,
                    speechRevision,
                    buffer.transcriptRevision(),
                    combined,
                    effectiveLanguage()));
        }

        if (state == State.ENDPOINTING) {
            tryCompleteEndpointing();
        } else if (mode == TurnMode.STT && !sawStartBoundary) {
            /* Final-only STT providers without START/END boundaries still get bounded endpointing. */
            endSpeech(clock.instant(), Duration.ZERO, 0L);
        }
    }

    private void openTurn(Instant speechStartTime) {
        openTurn(speechStartTime, true);
    }

    private void openTurn(Instant speechStartTime, boolean voiceSpeech) {
        resetTurnState();
        turnId++;
        speechRevision++;
        state = State.SPEAKING;
        sawStartBoundary = false;
        tracker.cancelAway();
        if (voiceSpeech) {
            transitionUserState(UserState.SPEAKING);
            if (mode != TurnMode.MANUAL) {
                endpointingPolicy.onUserSpeechStart(speechStartTime, false);
            }
        }
    }

    private void resumeSpeech(Instant speechStartTime) {
        speechRevision++;
        cancelInFlightEot();
        callbacks.onCancelSpeculative();
        tracker.cancelEndpointing();
        tracker.cancelEotTimeout();
        tracker.cancelAway();
        lastSpeechEndSample = -1L;
        lastSpeechEndTime = null;
        minDeadline = null;
        sttFinalDeadline = null;
        hardDeadline = null;
        state = State.SPEAKING;
        transitionUserState(UserState.SPEAKING);
    }

    private void endSpeech(Instant speechEndTime, Duration vadSpeechDuration, long turnSamples) {
        if (!isTurnActive()) {
            return;
        }
        if (mode == TurnMode.MANUAL) {
            state = State.SPEAKING;
            transitionUserState(UserState.LISTENING);
            restartAwayTimer();
            bargeInTracker.finishUtterance(vadSpeechDuration);
            return;
        }

        lastSpeechEndTime = speechEndTime;
        endpointingPolicy.onUserSpeechEnd(speechEndTime, null);
        state = State.ENDPOINTING;
        transitionUserState(UserState.LISTENING);
        restartAwayTimer();
        bargeInTracker.finishUtterance(vadSpeechDuration);
        bargeInTracker.evaluate();
        if (state != State.ENDPOINTING) {
            return;
        }

        if (mode == TurnMode.EOT && eotAttemptSpeechRevision != speechRevision) {
            triggerEotPrediction(turnSamples);
        }

        scheduleEndpointingWindow(speechEndTime);
        tryCompleteEndpointing();
    }

    private void scheduleEndpointingWindow(Instant speechEndAnchor) {
        if (state != State.ENDPOINTING) {
            return;
        }
        Instant now = clock.instant();
        ResolvedDelays delays = endpointingPolicy.resolve(new PauseContext(eotExtendToMaxDelay));
        Deadlines deadlines = tracker.startEndpointing(
                speechEndAnchor,
                now,
                delays,
                this::tryCompleteEndpointing,
                this::tryCompleteEndpointing,
                this::onHardDeadlineReached);
        this.minDeadline = deadlines.minDeadline();
        this.sttFinalDeadline = deadlines.sttFinalDeadline();
        this.hardDeadline = deadlines.hardDeadline();
    }

    private void onHardDeadlineReached() {
        if (state != State.ENDPOINTING) {
            return;
        }
        finishAutomaticTurn();
    }

    private void tryCompleteEndpointing() {
        if (state != State.ENDPOINTING) {
            return;
        }
        Instant now = clock.instant();
        if (hardDeadline != null && !now.isBefore(hardDeadline)) {
            finishAutomaticTurn();
            return;
        }
        if (minDeadline == null || now.isBefore(minDeadline)) {
            return;
        }
        if (mode == TurnMode.EOT && eotAwaiting) {
            return;
        }
        if (eotExtendToMaxDelay) {
            return;
        }
        boolean sttReady = !sttEnabled
                || buffer.isFinalizedForRevision(speechRevision)
                || (sttFinalDeadline != null && !now.isBefore(sttFinalDeadline));
        if (sttReady) {
            finishAutomaticTurn();
        }
    }

    private void triggerEotPrediction(long turnSamples) {
        eotAttemptSpeechRevision = speechRevision;
        eotExtendToMaxDelay = false;

        if (eotCoordinator == null) {
            eotAwaiting = false;
            callbacks.onEotSkipped("no_detector", eotLanguage());
            return;
        }

        cancelInFlightEotHandle();
        long requestId = ++eotRequestSequence;
        long capturedTurnId = turnId;
        long capturedSpeechRev = speechRevision;
        activeEotRequestId = requestId;
        eotAwaiting = true;

        Duration maxWait = endpointingPolicy.currentDelays().maxDelay();
        Duration timeout = turnHandling.eotPredictionTimeout();
        tracker.scheduleEotTimeout(
                timeout, () -> onEotTimeout(requestId, capturedTurnId, capturedSpeechRev));

        EotPredictionRequest request = new EotPredictionRequest(
                requestId,
                capturedTurnId,
                capturedSpeechRev,
                Math.max(0L, turnSamples),
                eotLanguage(),
                maxWait);

        AutoCloseable handle;
        try {
            handle = eotCoordinator.predict(request, outcome ->
                    dispatchEotOutcome(requestId, capturedTurnId, capturedSpeechRev, outcome));
        } catch (Throwable failure) {
            LOGGER.warn("Unable to start streaming EOT prediction; falling back to endpointing", failure);
            tracker.cancelEotTimeout();
            eotAwaiting = false;
            activeEotRequestId = -1L;
            callbacks.onEotSkipped("error", eotLanguage());
            return;
        }

        if (eotAwaiting && activeEotRequestId == requestId) {
            eotCancellation = handle;
        } else {
            closeQuietly(handle);
        }
    }

    private void dispatchEotOutcome(
            long requestId, long capturedTurnId, long capturedSpeechRev, EotOutcome outcome) {
        if (loop.isOnLoop()) {
            handleEotOutcome(requestId, capturedTurnId, capturedSpeechRev, outcome);
            return;
        }
        try {
            loop.execute(() ->
                    handleEotOutcome(requestId, capturedTurnId, capturedSpeechRev, outcome));
        } catch (IllegalStateException ignored) {
            // Loop closed; stale EOT results are discarded.
        }
    }

    private void handleEotOutcome(
            long requestId, long capturedTurnId, long capturedSpeechRev, EotOutcome outcome) {
        if (state == State.CLOSED
                || state == State.IDLE
                || state == State.COMMITTING
                || requestId != activeEotRequestId
                || capturedTurnId != turnId
                || capturedSpeechRev != speechRevision
                || !eotAwaiting) {
            return;
        }
        tracker.cancelEotTimeout();
        closeQuietly(eotCancellation);
        eotCancellation = null;
        eotAwaiting = false;
        activeEotRequestId = -1L;

        switch (outcome) {
            case EotOutcome.Completed completed -> {
                TurnDetector.Prediction prediction = completed.prediction();
                if (prediction.turnId() != turnId || prediction.speechRevision() != speechRevision) {
                    return;
                }
                eotExtendToMaxDelay = prediction.probability() < prediction.threshold();
                if (prediction.backchannelProbability().isPresent()) {
                    bargeInTracker.recordBackchannelProbability(
                            prediction.backchannelProbability());
                }
                callbacks.onEotPredicted(prediction);
            }
            case EotOutcome.Skipped skipped -> {
                eotExtendToMaxDelay = false;
                callbacks.onEotSkipped(skipped.reason(), skipped.language());
            }
            case EotOutcome.Failed failed -> {
                LOGGER.warn("EOT prediction failed; falling back to endpointing delays",
                        failed.error());
                eotExtendToMaxDelay = false;
                callbacks.onEotSkipped("error", eotLanguage());
            }
        }

        if (state == State.ENDPOINTING) {
            if (eotExtendToMaxDelay && lastSpeechEndTime != null) {
                scheduleEndpointingWindow(lastSpeechEndTime);
            }
            tryCompleteEndpointing();
        }
    }

    private void onEotTimeout(long requestId, long capturedTurnId, long capturedSpeechRev) {
        if (state == State.CLOSED
                || state == State.IDLE
                || state == State.COMMITTING
                || requestId != activeEotRequestId
                || capturedTurnId != turnId
                || capturedSpeechRev != speechRevision
                || !eotAwaiting) {
            return;
        }
        cancelInFlightEotHandle();
        eotAwaiting = false;
        activeEotRequestId = -1L;
        eotExtendToMaxDelay = false;
        callbacks.onEotSkipped("timeout", eotLanguage());
        if (state == State.ENDPOINTING) {
            tryCompleteEndpointing();
        }
    }

    private void finishAutomaticTurn() {
        if (state != State.ENDPOINTING) {
            return;
        }
        String text = buffer.currentText();
        completeTurn(text, true);
    }

    /** Clears authoritative turn state before emitting external callbacks so each turn commits once. */
    private void completeTurn(String text, boolean automatic) {
        state = State.COMMITTING;
        tracker.cancelEndpointing();
        tracker.cancelEotTimeout();
        boolean notify = automatic && text != null;
        boolean sawStart = sawStartBoundary;
        long completedTurnId = turnId;
        long completedSpeechRevision = speechRevision;
        long completedTranscriptRevision = buffer.transcriptRevision();
        resetTurnState();
        state = State.IDLE;
        transitionUserState(UserState.LISTENING);
        restartAwayTimer();
        if (automatic && sttEnabled && mode != TurnMode.MANUAL && sawStart) {
            lateFinalFenceActive = true;
            tracker.scheduleLateFinal(
                    endpointingPolicy.options().sttFinalTimeout(),
                    () -> lateFinalFenceActive = false);
        }
        if (notify) {
            bargeInTracker.dispatchTurn(
                    completedTurnId,
                    completedSpeechRevision,
                    completedTranscriptRevision,
                    text);
        } else {
            callbacks.onCancelSpeculative();
            bargeInTracker.releaseCandidateOnTurnEnd(text != null, false);
        }
        bargeInTracker.end();
    }

    /** Discards buffered turn content when an overlap resolves as a backchannel or false alarm. */
    private void discardTurnAfterBackchannel() {
        if (state == State.CLOSED || state == State.COMMITTING) {
            return;
        }
        tracker.cancelEndpointing();
        tracker.cancelEotTimeout();
        callbacks.onCancelSpeculative();
        resetTurnState();
        state = State.IDLE;
        transitionUserState(UserState.LISTENING);
        restartAwayTimer();
    }

    private void resetTurnState() {
        cancelInFlightEot();
        sawStartBoundary = false;
        detectedLanguage = null;
        turnStartSample = -1L;
        currentSpeechStartSample = -1L;
        lastSpeechEndSample = -1L;
        lastSpeechEndTime = null;
        minDeadline = null;
        sttFinalDeadline = null;
        hardDeadline = null;
        buffer.reset();
    }

    private void cancelInFlightEot() {
        if (state != State.CLOSED) {
            tracker.cancelEotTimeout();
        }
        cancelInFlightEotHandle();
        activeEotRequestId = -1L;
        eotAttemptSpeechRevision = -1L;
        eotAwaiting = false;
        eotExtendToMaxDelay = false;
    }

    private void cancelInFlightEotHandle() {
        AutoCloseable handle = eotCancellation;
        eotCancellation = null;
        closeQuietly(handle);
    }

    private void releaseLateFinalFence() {
        lateFinalFenceActive = false;
        tracker.cancelLateFinal();
    }

    private void restartAwayTimer() {
        tracker.restartAway(userAwayTimeout, () -> transitionUserState(UserState.AWAY));
    }

    private void transitionUserState(UserState next) {
        if (userState != next) {
            userState = next;
            callbacks.onUserStateChanged(next);
        }
    }

    private boolean isTurnActive() {
        return state == State.SPEAKING || state == State.PAUSING || state == State.ENDPOINTING;
    }

    private boolean shouldTrackBargeInTranscript() {
        if (lateFinalFenceActive && mode != TurnMode.MANUAL) {
            return false;
        }
        if (state == State.ENDPOINTING && !bargeInTracker.isActive()) {
            return false;
        }
        return (mode != TurnMode.VAD && mode != TurnMode.EOT)
                || isTurnActive()
                || bargeInTracker.isActive();
    }

    private long resolveSilenceSamples(VadEvent event) {
        Duration effectiveSilence = !event.silenceDuration().isZero()
                ? event.silenceDuration()
                : event.rawAccumulatedSilence();
        return AudioTimeline.toSamples(effectiveSilence, sampleRate);
    }

    private long updateLastSpeechEndSample(VadEvent event) {
        if (event.sampleIndex() > 0) {
            long silenceSamples = resolveSilenceSamples(event);
            lastSpeechEndSample = Math.max(0L, event.sampleIndex() - silenceSamples);
        }
        return lastSpeechEndSample;
    }

    private long computeTurnSamplesFromCanonicalEnd() {
        if (lastSpeechEndSample < 0) {
            return 0L;
        }
        if (turnStartSample >= 0 && lastSpeechEndSample >= turnStartSample) {
            return lastSpeechEndSample - turnStartSample;
        }
        return lastSpeechEndSample;
    }

    private Instant resolveSpeechEndAnchor(VadEvent event, Instant now) {
        if (sampleToInstant != null && lastSpeechEndSample >= 0) {
            Instant mapped = sampleToInstant.apply(lastSpeechEndSample);
            if (mapped != null) {
                return mapped;
            }
        }
        Duration effectiveSilence = !event.silenceDuration().isZero()
                ? event.silenceDuration()
                : event.rawAccumulatedSilence();
        return backdate(now, effectiveSilence, event.inferenceDuration());
    }

    private String effectiveLanguage() {
        return detectedLanguage != null ? detectedLanguage : configuredLanguage;
    }

    private String eotLanguage() {
        return effectiveLanguage();
    }

    private String formatTranscriptLanguage(String eventExplicitLanguage) {
        if (eventExplicitLanguage != null) {
            return eventExplicitLanguage;
        }
        String effective = effectiveLanguage();
        return effective != null ? effective : "auto";
    }

    private static boolean isReliableVad(TurnMode mode, Vad.Capabilities capabilities) {
        return mode != TurnMode.STT && capabilities != null && capabilities.streaming();
    }

    private static Instant backdate(Instant now, Duration primary, Duration inference) {
        return now.minus(primary).minus(inference);
    }

    private static String resolveExplicitLanguage(String dataLanguage, String argLanguage) {
        String fromData = normalizeExplicitLanguage(dataLanguage);
        return fromData != null ? fromData : normalizeExplicitLanguage(argLanguage);
    }

    private static String normalizeExplicitLanguage(String language) {
        if (language == null) {
            return null;
        }
        String stripped = language.strip();
        if (stripped.isEmpty() || "auto".equalsIgnoreCase(stripped)) {
            return null;
        }
        return stripped;
    }

    private static String clean(String text) {
        Objects.requireNonNull(text, "text");
        String cleaned = text.strip();
        return cleaned.isEmpty() ? null : cleaned;
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable failure) {
            LOGGER.warn("EOT attempt cancellation failed", failure);
        }
    }

    private void ensureLoop() {
        if (!loop.isOnLoop()) {
            throw new IllegalStateException("TurnController must run on the session loop");
        }
    }

    private void ensureLoopAndOpen() {
        ensureLoop();
        if (state == State.CLOSED) {
            throw new IllegalStateException("TurnController is closed");
        }
    }

    /** Session-facing notifications, all invoked on the session loop. */
    public interface Callbacks {
        void onUserStateChanged(UserState state);

        void onTranscript(String text, boolean finalTranscript, String language);

        void onTurnCompleted(String text);

        /** Delivers a completed automatic turn alongside its monotonic {@code turnId} (B26). */
        default void onTurnCompleted(long turnId, String text) {
            onTurnCompleted(text);
        }

        /**
         * Delivers a completed automatic turn alongside its exact monotonic
         * {@code (turnId, speechRevision, transcriptRevision)} identity for speculative snapshot
         * validation (P1-11).
         */
        default void onTurnCompleted(
                long turnId, long speechRevision, long transcriptRevision, String text) {
            onTurnCompleted(turnId, text);
        }

        /** Requests interruption of the supplied active speech generation. */
        default void onBargeIn(long speechGeneration) {
        }

        /** Returns the interruption barrier before an automatic user-turn commit is released. */
        default CompletableFuture<Void> onBargeInAsync(long speechGeneration) {
            onBargeIn(speechGeneration);
            return CompletableFuture.completedFuture(null);
        }

        /** Requests non-destructive pause while false-interruption recovery evaluates the overlap. */
        default CompletableFuture<Void> onPauseCandidate(long speechGeneration) {
            return CompletableFuture.completedFuture(null);
        }

        /** Resumes paused playout after a candidate overlap resolved as false interruption/backchannel. */
        default void onResumeFalseInterruption(long speechGeneration) {
        }

        /** Upgrades a paused candidate interruption to a confirmed barge-in barrier. */
        default CompletableFuture<Void> onConfirmInterruption(long speechGeneration) {
            return onBargeInAsync(speechGeneration);
        }

        /** Reports a suppressed listener backchannel utterance. */
        default void onBackchannelDetected(String text, OptionalDouble probability) {
        }

        /** Reports a valid streaming audio EOT prediction. */
        default void onEotPredicted(TurnDetector.Prediction prediction) {
        }

        /** Reports why streaming EOT prediction was skipped or fell back to delay thresholds. */
        default void onEotSkipped(String reason, String language) {
        }

        /** Notifies speculative reply pre-generation when preflight or final transcript updates. */
        default void onPreemptiveGeneration(PreemptiveGenerationEvent event) {
        }

        /** Notifies that a newer interim transcript invalidated a prior preflight candidate. */
        default void onPreemptiveStale(PreemptiveStaleEvent event) {
        }

        /**
         * Cancels any active speculative reply generation owned by the invalidated turn revision
         * (speech resumption, backchannel discard, clear, close, or non-reused commit; P1-12).
         */
        default void onCancelSpeculative() {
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

    /** Generation-tagged EOT prediction request bound to {@code (turnId, speechRevision)}. */
    public record EotPredictionRequest(
            long requestId,
            long turnId,
            long speechRevision,
            long turnSamples,
            String language,
            Duration maxWait) {
        public EotPredictionRequest {
            if (requestId < 0 || turnId < 0 || speechRevision < 0 || turnSamples < 0) {
                throw new IllegalArgumentException("request counters must not be negative");
            }
            Objects.requireNonNull(maxWait, "maxWait");
            language = normalizeExplicitLanguage(language);
        }
    }

    /** Outcome delivered asynchronously by an {@link EotCoordinator}. */
    public sealed interface EotOutcome
            permits EotOutcome.Completed, EotOutcome.Skipped, EotOutcome.Failed {
        static EotOutcome completed(TurnDetector.Prediction prediction) {
            return new Completed(prediction);
        }

        static EotOutcome skipped(String reason, String language) {
            return new Skipped(reason, language);
        }

        static EotOutcome failed(Throwable error) {
            return new Failed(error);
        }

        record Completed(TurnDetector.Prediction prediction) implements EotOutcome {
            public Completed {
                Objects.requireNonNull(prediction, "prediction");
            }
        }

        record Skipped(String reason, String language) implements EotOutcome {
            public Skipped {
                Objects.requireNonNull(reason, "reason");
                language = language == null ? "" : language;
            }
        }

        record Failed(Throwable error) implements EotOutcome {
            public Failed {
                Objects.requireNonNull(error, "error");
            }
        }
    }

    /** Streaming audio EOT coordinator invoked at 200ms silence or VAD EOS. */
    @FunctionalInterface
    public interface EotCoordinator {
        AutoCloseable predict(EotPredictionRequest request, Consumer<EotOutcome> outcome);
    }

    /** Speculative generation trigger emitted on preflight/final transcript updates. */
    public record PreemptiveGenerationEvent(
            long turnId,
            long speechRevision,
            long transcriptRevision,
            String transcript,
            String language) {
    }

    /** Committed manual turn preserving its monotonic {@code turnId}. */
    public record CompletedTurn(long turnId, String text) {
        public CompletedTurn {
            if (turnId < 0) {
                throw new IllegalArgumentException("turnId must not be negative");
            }
            Objects.requireNonNull(text, "text");
        }
    }

    /** Invalidation trigger emitted when interim transcript diverges from an earlier preflight. */
    public record PreemptiveStaleEvent(
            long turnId,
            long speechRevision,
            long transcriptRevision,
            String transcript) {
    }
}
