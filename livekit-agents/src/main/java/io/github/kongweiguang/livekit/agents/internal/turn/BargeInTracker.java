/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.internal.turn.InterruptionPolicy.Action;
import io.github.kongweiguang.livekit.agents.internal.turn.InterruptionPolicy.Context;
import io.github.kongweiguang.livekit.agents.internal.turn.InterruptionPolicy.Decision;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController.ActiveInterruption;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController.InterruptionSource;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.OptionalDouble;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/**
 * Loop-confined barge-in evaluator, false-interruption pause/resume tracker, and barrier-ordered
 * user-turn dispatcher.
 *
 * <p>Fixes B13: when backed by a reliable VAD ({@code reliableVad == true}), only VAD-reported
 * speech durations ({@code speechDuration} / {@code rawAccumulatedSpeech}) advance tracked speech;
 * wall-clock silence is never added. Wall-clock timers run only in STT-only (no VAD) mode or for
 * {@link InterruptionOptions#falseInterruptionTimeout()} while paused.
 *
 * <p>Fixes P0-04: leaving {@code PAUSED_CANDIDATE} always resolves the paused playback generation
 * explicitly via {@link #releaseCandidateOnTurnEnd(boolean, boolean)} (resume on clear/empty
 * completion, confirm on non-empty commit or shutdown abort) so the audio owner can never remain
 * suspended indefinitely.
 */
final class BargeInTracker {
    /** Explicit outcome returned after evaluating a transcript against barge-in/backchannel policy. */
    enum TranscriptOutcome {
        NONE,
        PAUSED,
        CONFIRMED,
        BACKCHANNEL_DISCARDED
    }

    private final SessionLoop loop;
    private final Clock clock;
    private final InterruptionSource interruptionSource;
    private final TurnController.Callbacks callbacks;
    private final InterruptionPolicy policy;
    private final StringBuilder finalText = new StringBuilder();
    private final ArrayDeque<PendingAutomaticTurn> pendingTurns = new ArrayDeque<>();

    private boolean reliableVad;
    private Runnable onBackchannelDiscarded;
    private Supplier<Duration> remainingAgentAudioSupplier;

    private boolean active;
    private boolean speechEnded;
    private Instant startedAt;
    private Instant agentSpeechStartedAt;
    private Duration continuousDuration = Duration.ZERO;
    private String interimText = "";
    private int wordCount;
    private OptionalDouble backchannelProbability = OptionalDouble.empty();

    private long lastInterruptedGeneration = Long.MIN_VALUE;
    private boolean inPausedCandidate;
    private long pausedCandidateGeneration = Long.MIN_VALUE;

    private TimerScheduler.Cancellable minDurationTimer;
    private ActiveInterruption timerPolicy;
    private long minDurationTimerGeneration;

    private TimerScheduler.Cancellable falseInterruptionTimer;
    private long falseInterruptionTimerGeneration;

    private CompletableFuture<Void> interruptionCompletion = CompletableFuture.completedFuture(null);
    private boolean closed;

    BargeInTracker(
            SessionLoop loop,
            Clock clock,
            InterruptionSource interruptionSource,
            TurnController.Callbacks callbacks) {
        this(loop, clock, interruptionSource, callbacks, false, null);
    }

    BargeInTracker(
            SessionLoop loop,
            Clock clock,
            InterruptionSource interruptionSource,
            TurnController.Callbacks callbacks,
            boolean reliableVad,
            Runnable onBackchannelDiscarded) {
        this.loop = Objects.requireNonNull(loop, "loop");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.interruptionSource = Objects.requireNonNull(interruptionSource, "interruptionSource");
        this.callbacks = Objects.requireNonNull(callbacks, "callbacks");
        this.policy = new InterruptionPolicy();
        this.reliableVad = reliableVad;
        this.onBackchannelDiscarded = onBackchannelDiscarded;
    }

    void setReliableVad(boolean reliableVad) {
        this.reliableVad = reliableVad;
        if (reliableVad) {
            cancelMinDurationTimer();
        }
    }

    void setOnBackchannelDiscarded(Runnable onBackchannelDiscarded) {
        this.onBackchannelDiscarded = onBackchannelDiscarded;
    }

    /** Supplies remaining queued/in-flight agent audio duration for {@code backchannelBoundaryEnd}. */
    void setRemainingAgentAudioSupplier(Supplier<Duration> supplier) {
        this.remainingAgentAudioSupplier = supplier;
    }

    void onAgentSpeechStart(Instant startedAt) {
        this.agentSpeechStartedAt = startedAt;
    }

    void onAgentSpeechEnd() {
        this.agentSpeechStartedAt = null;
    }

    void recordBackchannelProbability(OptionalDouble probability) {
        this.backchannelProbability = probability == null ? OptionalDouble.empty() : probability;
    }

    /** Re-evaluates an existing utterance when a new speech generation becomes active. */
    void onActiveSpeechChanged() {
        if (!active || closed) {
            return;
        }
        if (!speechEnded && !reliableVad) {
            scheduleMinDurationTimer();
        }
        evaluate();
    }

    /** Starts or resumes continuous user speech before the controller publishes its state. */
    void start(Duration providedDuration) {
        if (closed) {
            return;
        }
        Objects.requireNonNull(providedDuration, "providedDuration");
        if (active && !speechEnded) {
            update(providedDuration);
            return;
        }
        active = true;
        speechEnded = false;
        startedAt = clock.instant();
        continuousDuration = providedDuration;
        finalText.setLength(0);
        interimText = "";
        wordCount = 0;
        backchannelProbability = OptionalDouble.empty();
        if (!reliableVad) {
            scheduleMinDurationTimer();
        }
    }

    /**
     * Advances tracked speech duration.
     *
     * <p>When {@code reliableVad} is true, strictly trusts VAD's {@code providedDuration} and
     * never adds wall-clock elapsed time (B13). Only STT-only mode estimates elapsed speech via the
     * injected clock between speech start and end boundaries.
     */
    void update(Duration providedDuration) {
        if (!active || closed || speechEnded) {
            return;
        }
        Objects.requireNonNull(providedDuration, "providedDuration");
        if (providedDuration.compareTo(continuousDuration) > 0) {
            continuousDuration = providedDuration;
        }
        if (!reliableVad && startedAt != null) {
            Duration elapsed = Duration.between(startedAt, clock.instant());
            if (!elapsed.isNegative() && elapsed.compareTo(continuousDuration) > 0) {
                continuousDuration = elapsed;
            }
        }
    }

    /** Updates tracked speech from a VAD frame carrying both cumulative and raw speech durations. */
    void updateFromVad(Duration speechDuration, Duration rawAccumulatedSpeech) {
        Objects.requireNonNull(speechDuration, "speechDuration");
        Objects.requireNonNull(rawAccumulatedSpeech, "rawAccumulatedSpeech");
        Duration maxVad = speechDuration.compareTo(rawAccumulatedSpeech) >= 0
                ? speechDuration
                : rawAccumulatedSpeech;
        update(maxVad);
    }

    /**
     * Freezes speech duration at VAD/STT end-of-speech while keeping transcript words and pause
     * recovery evaluable through the attribution window.
     */
    void finishUtterance(Duration providedDuration) {
        if (!active || closed) {
            return;
        }
        update(providedDuration);
        cancelMinDurationTimer();
        speechEnded = true;
    }

    /** Evaluates the effective policy and performs at most one interruption transition per generation. */
    void evaluate() {
        evaluateOutcome();
    }

    /**
     * Evaluates the effective policy and returns the explicit transition outcome so callers can
     * abort further transcript mutation when a backchannel is discarded (P1-06).
     */
    TranscriptOutcome evaluateOutcome() {
        if (!active || closed) {
            return TranscriptOutcome.NONE;
        }
        if (!speechEnded && !reliableVad) {
            update(Duration.ZERO);
        }
        ActiveInterruption activePolicy = interruptionSource.active();
        if (activePolicy == null) {
            if (inPausedCandidate) {
                releaseCandidateOnTurnEnd(false, false);
            }
            return TranscriptOutcome.NONE;
        }
        if (lastInterruptedGeneration == activePolicy.speechGeneration()) {
            return TranscriptOutcome.NONE;
        }

        Decision decision = policy.evaluate(buildContext(activePolicy));
        return applyDecision(activePolicy, decision);
    }

    /**
     * Explicitly resolves any active {@code PAUSED_CANDIDATE} before clearing or ending a turn
     * (P0-04).
     *
     * <p>When {@code isClosing} is true, confirms/aborts the paused generation best-effort so the
     * output owner cannot stay paused during shutdown. Otherwise, non-empty turns confirm the
     * interruption and empty/cleared turns resume the paused playback generation.
     */
    void releaseCandidateOnTurnEnd(boolean hasTranscript, boolean isClosing) {
        if (!inPausedCandidate) {
            return;
        }
        ActiveInterruption activePolicy = interruptionSource.active();
        long generation = pausedCandidateGeneration != Long.MIN_VALUE
                ? pausedCandidateGeneration
                : (activePolicy != null ? activePolicy.speechGeneration() : Long.MIN_VALUE);
        if (isClosing) {
            cancelMinDurationTimer();
            cancelPauseCandidateState();
            if (generation != Long.MIN_VALUE) {
                lastInterruptedGeneration = generation;
                try {
                    callbacks.onConfirmInterruption(generation);
                } catch (Throwable ignored) {
                    // Best-effort shutdown release so output owner cannot remain paused.
                }
            }
            return;
        }
        if (hasTranscript) {
            confirmPausedCandidate(generation);
        } else {
            cancelMinDurationTimer();
            cancelPauseCandidateState();
            if (generation != Long.MIN_VALUE) {
                callbacks.onResumeFalseInterruption(generation);
            }
        }
    }

    /**
     * Ensures any active {@code PAUSED_CANDIDATE} is confirmed as a real interruption before a
     * non-empty user turn commits and dispatches to the engine.
     */
    void confirmPendingPauseCandidate() {
        if (closed || !inPausedCandidate) {
            return;
        }
        releaseCandidateOnTurnEnd(true, false);
    }

    boolean isInPausedCandidate() {
        return inPausedCandidate;
    }

    /**
     * Records the latest STT snapshot and evaluates interruption/backchannel policy, returning an
     * explicit {@link TranscriptOutcome} so discarded backchannels cannot reopen a turn (P1-06).
     */
    TranscriptOutcome onTranscript(String text, boolean finalTranscript) {
        recordTranscript(text, finalTranscript);
        return evaluateOutcome();
    }

    /** Records the latest STT snapshot so interim corrections never inflate the word count. */
    void recordTranscript(String text, boolean finalTranscript) {
        if (closed) {
            return;
        }
        if (!active) {
            start(Duration.ZERO);
        }
        String cleaned = clean(text);
        if (cleaned == null) {
            return;
        }
        if (finalTranscript) {
            if (finalText.length() > 0) {
                finalText.append(' ');
            }
            finalText.append(cleaned);
            interimText = "";
        } else {
            interimText = cleaned;
        }
        wordCount = spokenWordCount(combinedTranscript());
    }

    /** Dispatches a completed user turn directly or behind the oldest pending barrier. */
    void dispatchTurn(String text) {
        dispatchTurn(0L, 0L, 0L, text);
    }

    /** Dispatches a turn carrying its monotonic id directly or behind the oldest pending barrier. */
    void dispatchTurn(long turnId, String text) {
        dispatchTurn(turnId, 0L, 0L, text);
    }

    /**
     * Dispatches a turn carrying its exact {@code (turnId, speechRevision, transcriptRevision)}
     * identity directly or behind the oldest pending barrier so speculative snapshots can validate
     * against the committed revision (P1-11).
     */
    void dispatchTurn(long turnId, long speechRevision, long transcriptRevision, String text) {
        if (closed) {
            return;
        }
        confirmPendingPauseCandidate();
        if (!pendingTurns.isEmpty() || !interruptionCompletion.isDone()) {
            deferTurn(turnId, speechRevision, transcriptRevision, text);
        } else {
            callbacks.onTurnCompleted(turnId, speechRevision, transcriptRevision, text);
        }
    }

    boolean isActive() {
        return active;
    }

    /** Ends one utterance and clears attribution state while retaining generation/pending fences. */
    void end() {
        if (inPausedCandidate) {
            // Safety invariant: never silently discard a paused candidate without releasing it.
            releaseCandidateOnTurnEnd(false, closed);
        }
        cancelMinDurationTimer();
        cancelFalseInterruptionTimer();
        active = false;
        speechEnded = false;
        startedAt = null;
        continuousDuration = Duration.ZERO;
        finalText.setLength(0);
        interimText = "";
        wordCount = 0;
        backchannelProbability = OptionalDouble.empty();
    }

    /** Clears uncommitted input without permitting a second barge-in for the same generation. */
    void reset() {
        end();
        pendingTurns.clear();
        interruptionCompletion = CompletableFuture.completedFuture(null);
    }

    void close() {
        releaseCandidateOnTurnEnd(false, true);
        closed = true;
        reset();
    }

    private TranscriptOutcome applyDecision(ActiveInterruption activePolicy, Decision decision) {
        return switch (decision.action()) {
            case NONE -> {
                if (!reliableVad
                        && !speechEnded
                        && !inPausedCandidate
                        && minDurationTimer == null
                        && continuousDuration.compareTo(activePolicy.options().minDuration()) < 0) {
                    scheduleMinDurationTimer();
                }
                yield TranscriptOutcome.NONE;
            }
            case PAUSE_CANDIDATE -> {
                inPausedCandidate = true;
                pausedCandidateGeneration = activePolicy.speechGeneration();
                cancelMinDurationTimer();
                scheduleFalseInterruptionTimer(activePolicy.options().falseInterruptionTimeout());
                interruptionCompletion = Objects.requireNonNull(
                        callbacks.onPauseCandidate(activePolicy.speechGeneration()),
                        "onPauseCandidate() returned null");
                yield TranscriptOutcome.PAUSED;
            }
            case CONFIRM_INTERRUPTION -> {
                if (inPausedCandidate) {
                    confirmPausedCandidate(activePolicy.speechGeneration());
                } else {
                    cancelMinDurationTimer();
                    cancelFalseInterruptionTimer();
                    lastInterruptedGeneration = activePolicy.speechGeneration();
                    interruptionCompletion = Objects.requireNonNull(
                            callbacks.onBargeInAsync(activePolicy.speechGeneration()),
                            "onBargeInAsync() returned null");
                }
                yield TranscriptOutcome.CONFIRMED;
            }
            case RESUME_FALSE_INTERRUPTION -> {
                long generation = pausedCandidateGeneration != Long.MIN_VALUE
                        ? pausedCandidateGeneration
                        : activePolicy.speechGeneration();
                String transcript = combinedTranscript();
                OptionalDouble prob = backchannelProbability;
                cancelPauseCandidateState();
                active = false;
                speechEnded = false;
                continuousDuration = Duration.ZERO;
                finalText.setLength(0);
                interimText = "";
                wordCount = 0;
                backchannelProbability = OptionalDouble.empty();
                if (decision.backchannelAssessment() != null
                        && decision.backchannelAssessment().verdict()
                                == BackchannelPolicy.Verdict.BACKCHANNEL) {
                    callbacks.onBackchannelDetected(transcript, prob);
                }
                if (onBackchannelDiscarded != null) {
                    onBackchannelDiscarded.run();
                }
                callbacks.onResumeFalseInterruption(generation);
                yield TranscriptOutcome.BACKCHANNEL_DISCARDED;
            }
            case IGNORE_BACKCHANNEL -> {
                String transcript = combinedTranscript();
                OptionalDouble prob = backchannelProbability;
                end();
                callbacks.onBackchannelDetected(transcript, prob);
                if (onBackchannelDiscarded != null) {
                    onBackchannelDiscarded.run();
                }
                yield TranscriptOutcome.BACKCHANNEL_DISCARDED;
            }
        };
    }

    private void confirmPausedCandidate(long targetGeneration) {
        cancelMinDurationTimer();
        cancelFalseInterruptionTimer();
        inPausedCandidate = false;
        pausedCandidateGeneration = Long.MIN_VALUE;
        lastInterruptedGeneration = targetGeneration;
        interruptionCompletion = Objects.requireNonNull(
                callbacks.onConfirmInterruption(targetGeneration),
                "onConfirmInterruption() returned null");
    }

    private void cancelPauseCandidateState() {
        cancelFalseInterruptionTimer();
        inPausedCandidate = false;
        pausedCandidateGeneration = Long.MIN_VALUE;
        interruptionCompletion = CompletableFuture.completedFuture(null);
    }

    private Context buildContext(ActiveInterruption activePolicy) {
        Duration sinceAgentStart = agentSpeechStartedAt == null
                ? null
                : Duration.between(agentSpeechStartedAt, clock.instant());
        if (sinceAgentStart != null && sinceAgentStart.isNegative()) {
            sinceAgentStart = Duration.ZERO;
        }
        Duration untilAgentEnd = remainingAgentAudio();
        return new Context(
                activePolicy,
                reliableVad,
                continuousDuration,
                wordCount,
                combinedTranscript(),
                active && !speechEnded,
                inPausedCandidate,
                backchannelProbability,
                sinceAgentStart,
                untilAgentEnd);
    }

    private Duration remainingAgentAudio() {
        if (remainingAgentAudioSupplier == null) {
            return null;
        }
        Duration remaining = remainingAgentAudioSupplier.get();
        if (remaining == null) {
            return null;
        }
        return remaining.isNegative() ? Duration.ZERO : remaining;
    }

    private String combinedTranscript() {
        String current = finalText.toString();
        if (!interimText.isEmpty()) {
            return current.isEmpty() ? interimText : current + " " + interimText;
        }
        return current;
    }

    private void deferTurn(long turnId, long speechRevision, long transcriptRevision, String text) {
        CompletableFuture<Void> completion = interruptionCompletion;
        PendingAutomaticTurn pending = new PendingAutomaticTurn(
                turnId, speechRevision, transcriptRevision, text, completion);
        pendingTurns.addLast(pending);
        completion.whenComplete((ignored, failure) -> {
            try {
                loop.execute(this::drainPendingTurns);
            } catch (IllegalStateException closedLoop) {
                // Session close drops uncommitted input with the rest of the controller state.
            }
        });
    }

    private void drainPendingTurns() {
        while (!pendingTurns.isEmpty() && pendingTurns.peekFirst().completion().isDone()) {
            PendingAutomaticTurn pending = pendingTurns.removeFirst();
            if (!closed) {
                callbacks.onTurnCompleted(
                        pending.turnId(),
                        pending.speechRevision(),
                        pending.transcriptRevision(),
                        pending.text());
            }
        }
    }

    private void scheduleMinDurationTimer() {
        ActiveInterruption activePolicy = interruptionSource.active();
        if (!active
                || closed
                || speechEnded
                || reliableVad
                || activePolicy == null
                || !activePolicy.options().enabled()
                || !activePolicy.allowInterruptions()) {
            cancelMinDurationTimer();
            return;
        }
        if (minDurationTimer != null && activePolicy.equals(timerPolicy)) {
            return;
        }
        cancelMinDurationTimer();
        Duration remaining = activePolicy.options().minDuration().minus(continuousDuration);
        if (remaining.isNegative()) {
            remaining = Duration.ZERO;
        }
        long generation = ++minDurationTimerGeneration;
        try {
            minDurationTimer = loop.schedule(remaining, () -> onMinDurationTimer(generation));
            timerPolicy = activePolicy;
        } catch (IllegalStateException closedLoop) {
            minDurationTimer = null;
            timerPolicy = null;
        }
    }

    private void onMinDurationTimer(long generation) {
        if (generation != minDurationTimerGeneration) {
            return;
        }
        minDurationTimer = null;
        timerPolicy = null;
        evaluate();
    }

    private void cancelMinDurationTimer() {
        minDurationTimerGeneration++;
        if (minDurationTimer != null) {
            minDurationTimer.cancel();
            minDurationTimer = null;
        }
        timerPolicy = null;
    }

    private void scheduleFalseInterruptionTimer(Duration timeout) {
        cancelFalseInterruptionTimer();
        long generation = ++falseInterruptionTimerGeneration;
        try {
            falseInterruptionTimer = loop.schedule(
                    timeout, () -> onFalseInterruptionTimer(generation));
        } catch (IllegalStateException closedLoop) {
            falseInterruptionTimer = null;
        }
    }

    private void onFalseInterruptionTimer(long generation) {
        if (generation != falseInterruptionTimerGeneration || closed) {
            return;
        }
        falseInterruptionTimer = null;
        if (!inPausedCandidate) {
            return;
        }
        ActiveInterruption activePolicy = interruptionSource.active();
        if (activePolicy == null) {
            releaseCandidateOnTurnEnd(false, false);
            return;
        }
        Decision decision = policy.evaluateFalseInterruptionTimeout(buildContext(activePolicy));
        applyDecision(activePolicy, decision);
    }

    private void cancelFalseInterruptionTimer() {
        falseInterruptionTimerGeneration++;
        if (falseInterruptionTimer != null) {
            falseInterruptionTimer.cancel();
            falseInterruptionTimer = null;
        }
    }

    /** Counts Latin words and each CJK ideograph/kana/Hangul code point by Unicode code point. */
    static int spokenWordCount(String text) {
        Objects.requireNonNull(text, "text");
        int words = 0;
        boolean inLatinWord = false;
        for (int index = 0; index < text.length();) {
            int codePoint = Character.codePointAt(text, index);
            index += Character.charCount(codePoint);
            if (isCjkWordCodePoint(codePoint)) {
                if (inLatinWord) {
                    words++;
                    inLatinWord = false;
                }
                words++;
            } else if (isLatinWordCodePoint(codePoint)) {
                inLatinWord = true;
            } else if (inLatinWord) {
                words++;
                inLatinWord = false;
            }
        }
        return inLatinWord ? words + 1 : words;
    }

    private static boolean isCjkWordCodePoint(int codePoint) {
        Character.UnicodeScript script = Character.UnicodeScript.of(codePoint);
        return script == Character.UnicodeScript.HAN
                || script == Character.UnicodeScript.HIRAGANA
                || script == Character.UnicodeScript.KATAKANA
                || script == Character.UnicodeScript.HANGUL;
    }

    private static boolean isLatinWordCodePoint(int codePoint) {
        return Character.isLetterOrDigit(codePoint) || codePoint == '\'' || codePoint == 0x2019;
    }

    private static String clean(String text) {
        Objects.requireNonNull(text, "text");
        String cleaned = text.strip();
        return cleaned.isEmpty() ? null : cleaned;
    }

    private record PendingAutomaticTurn(
            long turnId,
            long speechRevision,
            long transcriptRevision,
            String text,
            CompletableFuture<Void> completion) {
    }
}
