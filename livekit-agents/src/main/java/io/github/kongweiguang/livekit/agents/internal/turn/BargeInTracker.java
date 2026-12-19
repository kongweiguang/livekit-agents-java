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

/**
 * Loop-confined barge-in evaluator, false-interruption pause/resume tracker, and barrier-ordered
 * user-turn dispatcher.
 *
 * <p>Fixes B13: when backed by a reliable VAD ({@code reliableVad == true}), only VAD-reported
 * speech durations ({@code speechDuration} / {@code rawAccumulatedSpeech}) advance tracked speech;
 * wall-clock silence is never added. Wall-clock timers run only in STT-only (no VAD) mode or for
 * {@link InterruptionOptions#falseInterruptionTimeout()} while paused.
 */
final class BargeInTracker {
    private final SessionLoop loop;
    private final Clock clock;
    private final InterruptionSource interruptionSource;
    private final TurnController.Callbacks callbacks;
    private final InterruptionPolicy policy;
    private final StringBuilder finalText = new StringBuilder();
    private final ArrayDeque<PendingAutomaticTurn> pendingTurns = new ArrayDeque<>();

    private boolean reliableVad;
    private Runnable onBackchannelDiscarded;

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
        if (!active || closed) {
            return;
        }
        if (!speechEnded && !reliableVad) {
            update(Duration.ZERO);
        }
        ActiveInterruption activePolicy = interruptionSource.active();
        if (activePolicy == null) {
            if (inPausedCandidate) {
                cancelPauseCandidateState();
            }
            return;
        }
        if (lastInterruptedGeneration == activePolicy.speechGeneration()) {
            return;
        }

        Decision decision = policy.evaluate(buildContext(activePolicy));
        applyDecision(activePolicy, decision);
    }

    /**
     * Ensures any active {@code PAUSED_CANDIDATE} is confirmed as a real interruption before a
     * non-empty user turn commits and dispatches to the engine.
     */
    void confirmPendingPauseCandidate() {
        if (closed || !inPausedCandidate) {
            return;
        }
        ActiveInterruption activePolicy = interruptionSource.active();
        long targetGeneration = activePolicy != null
                ? activePolicy.speechGeneration()
                : pausedCandidateGeneration;
        confirmPausedCandidate(targetGeneration);
    }

    boolean isInPausedCandidate() {
        return inPausedCandidate;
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
        dispatchTurn(0L, text);
    }

    /** Dispatches a turn carrying its monotonic id directly or behind the oldest pending barrier. */
    void dispatchTurn(long turnId, String text) {
        if (closed) {
            return;
        }
        confirmPendingPauseCandidate();
        if (!pendingTurns.isEmpty() || !interruptionCompletion.isDone()) {
            deferTurn(turnId, text);
        } else {
            callbacks.onTurnCompleted(turnId, text);
        }
    }

    boolean isActive() {
        return active;
    }

    /** Ends one utterance and clears attribution state while retaining generation/pending fences. */
    void end() {
        cancelMinDurationTimer();
        cancelFalseInterruptionTimer();
        inPausedCandidate = false;
        pausedCandidateGeneration = Long.MIN_VALUE;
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
        closed = true;
        reset();
    }

    private void applyDecision(ActiveInterruption activePolicy, Decision decision) {
        switch (decision.action()) {
            case NONE -> {
                if (!reliableVad
                        && !speechEnded
                        && !inPausedCandidate
                        && minDurationTimer == null
                        && continuousDuration.compareTo(activePolicy.options().minDuration()) < 0) {
                    scheduleMinDurationTimer();
                }
            }
            case PAUSE_CANDIDATE -> {
                inPausedCandidate = true;
                pausedCandidateGeneration = activePolicy.speechGeneration();
                cancelMinDurationTimer();
                scheduleFalseInterruptionTimer(activePolicy.options().falseInterruptionTimeout());
                interruptionCompletion = Objects.requireNonNull(
                        callbacks.onPauseCandidate(activePolicy.speechGeneration()),
                        "onPauseCandidate() returned null");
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
            }
            case IGNORE_BACKCHANNEL -> {
                String transcript = combinedTranscript();
                OptionalDouble prob = backchannelProbability;
                end();
                callbacks.onBackchannelDetected(transcript, prob);
                if (onBackchannelDiscarded != null) {
                    onBackchannelDiscarded.run();
                }
            }
        }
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
        return new Context(
                activePolicy,
                reliableVad,
                continuousDuration,
                wordCount,
                combinedTranscript(),
                active && !speechEnded,
                inPausedCandidate,
                backchannelProbability,
                sinceAgentStart);
    }

    private String combinedTranscript() {
        String current = finalText.toString();
        if (!interimText.isEmpty()) {
            return current.isEmpty() ? interimText : current + " " + interimText;
        }
        return current;
    }

    private void deferTurn(long turnId, String text) {
        CompletableFuture<Void> completion = interruptionCompletion;
        PendingAutomaticTurn pending = new PendingAutomaticTurn(turnId, text, completion);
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
                callbacks.onTurnCompleted(pending.turnId(), pending.text());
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
            cancelPauseCandidateState();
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
            long turnId, String text, CompletableFuture<Void> completion) {
    }
}
