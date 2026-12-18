/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController.ActiveInterruption;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController.InterruptionSource;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/** Loop-confined continuous-speech policy evaluation and barrier-ordered user-turn dispatch. */
final class BargeInTracker {
    private final SessionLoop loop;
    private final Clock clock;
    private final InterruptionSource interruptionSource;
    private final TurnController.Callbacks callbacks;
    private final StringBuilder finalText = new StringBuilder();
    private final ArrayDeque<PendingAutomaticTurn> pendingTurns = new ArrayDeque<>();

    private boolean active;
    private boolean speechEnded;
    private Instant startedAt;
    private Duration continuousDuration = Duration.ZERO;
    private String interimText = "";
    private int wordCount;
    private long lastInterruptedGeneration = Long.MIN_VALUE;
    private TimerScheduler.Cancellable timer;
    private ActiveInterruption timerPolicy;
    private long timerGeneration;
    private CompletableFuture<Void> interruptionCompletion = CompletableFuture.completedFuture(null);
    private boolean closed;

    BargeInTracker(
            SessionLoop loop,
            Clock clock,
            InterruptionSource interruptionSource,
            TurnController.Callbacks callbacks) {
        this.loop = Objects.requireNonNull(loop, "loop");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.interruptionSource = Objects.requireNonNull(interruptionSource, "interruptionSource");
        this.callbacks = Objects.requireNonNull(callbacks, "callbacks");
    }

    /** Re-evaluates an existing utterance when a new speech generation becomes active. */
    void onActiveSpeechChanged() {
        if (!active || closed) {
            return;
        }
        if (!speechEnded) {
            scheduleTimer();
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
        scheduleTimer();
    }

    /** Advances the monotonic maximum of provider duration and injected-clock elapsed time. */
    void update(Duration providedDuration) {
        if (!active || closed || speechEnded) {
            return;
        }
        Objects.requireNonNull(providedDuration, "providedDuration");
        if (providedDuration.compareTo(continuousDuration) > 0) {
            continuousDuration = providedDuration;
        }
        if (startedAt != null) {
            Duration elapsed = Duration.between(startedAt, clock.instant());
            if (!elapsed.isNegative() && elapsed.compareTo(continuousDuration) > 0) {
                continuousDuration = elapsed;
            }
        }
    }

    /**
     * Freezes speech duration at VAD/STT end-of-speech while keeping transcript words evaluable
     * through the endpointing attribution window. No timer runs after speech has ended.
     */
    void finishUtterance(Duration providedDuration) {
        if (!active || closed) {
            return;
        }
        update(providedDuration);
        cancelTimer();
        speechEnded = true;
    }

    /** Evaluates the effective policy and triggers at most once per scheduler generation. */
    void evaluate() {
        if (!active || closed) {
            return;
        }
        if (!speechEnded) {
            update(Duration.ZERO);
        }
        ActiveInterruption activePolicy = interruptionSource.active();
        if (activePolicy == null
                || !activePolicy.options().enabled()
                || !activePolicy.allowInterruptions()
                || lastInterruptedGeneration == activePolicy.speechGeneration()) {
            return;
        }
        InterruptionOptions options = activePolicy.options();
        if (continuousDuration.compareTo(options.minDuration()) < 0) {
            if (!speechEnded && timer == null) {
                /*
                 * A timer may wake a millisecond early relative to the wall clock; reschedule for
                 * the exact remaining duration instead of silently dropping barge-in. Never tear
                 * down an already-armed timer for the same policy here: observers may advance the
                 * injected clock between the cancel and the replacement schedule.
                 */
                scheduleTimer();
            }
            return;
        }
        if (options.minWords() > 0 && wordCount < options.minWords()) {
            return;
        }
        lastInterruptedGeneration = activePolicy.speechGeneration();
        interruptionCompletion = Objects.requireNonNull(
                callbacks.onBargeInAsync(activePolicy.speechGeneration()),
                "onBargeInAsync() returned null");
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
        String current = finalText.toString();
        if (!interimText.isEmpty()) {
            if (!current.isEmpty()) {
                current += " ";
            }
            current += interimText;
        }
        wordCount = spokenWordCount(current);
    }

    /** Dispatches a completed user turn directly or behind the oldest pending barrier. */
    void dispatchTurn(String text) {
        if (closed) {
            return;
        }
        if (!pendingTurns.isEmpty() || !interruptionCompletion.isDone()) {
            deferTurn(text);
        } else {
            callbacks.onTurnCompleted(text);
        }
    }

    private void deferTurn(String text) {
        CompletableFuture<Void> completion = interruptionCompletion;
        PendingAutomaticTurn pending = new PendingAutomaticTurn(text, completion);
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
                /* User input remains commit-worthy even if the old output barrier failed. */
                callbacks.onTurnCompleted(pending.text());
            }
        }
    }

    boolean isActive() {
        return active;
    }

    /** Ends one utterance and clears attribution state while retaining generation/pending fences. */
    void end() {
        cancelTimer();
        active = false;
        speechEnded = false;
        startedAt = null;
        continuousDuration = Duration.ZERO;
        finalText.setLength(0);
        interimText = "";
        wordCount = 0;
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

    private void scheduleTimer() {
        ActiveInterruption activePolicy = interruptionSource.active();
        if (!active
                || closed
                || speechEnded
                || activePolicy == null
                || !activePolicy.options().enabled()
                || !activePolicy.allowInterruptions()) {
            cancelTimer();
            return;
        }
        if (timer != null && activePolicy.equals(timerPolicy)) {
            return;
        }
        cancelTimer();
        Duration remaining = activePolicy.options().minDuration().minus(continuousDuration);
        if (remaining.isNegative()) {
            remaining = Duration.ZERO;
        }
        long generation = ++timerGeneration;
        try {
            timer = loop.schedule(remaining, () -> onTimer(generation));
            timerPolicy = activePolicy;
        } catch (IllegalStateException closedLoop) {
            timer = null;
            timerPolicy = null;
        }
    }

    /** Clears the fired timer before evaluation so early wakes can arm a fresh remaining delay. */
    private void onTimer(long generation) {
        if (generation != timerGeneration) {
            return;
        }
        timer = null;
        timerPolicy = null;
        evaluate();
    }

    private void cancelTimer() {
        timerGeneration++;
        if (timer != null) {
            timer.cancel();
            timer = null;
        }
        timerPolicy = null;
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

    private record PendingAutomaticTurn(String text, CompletableFuture<Void> completion) {
    }
}
