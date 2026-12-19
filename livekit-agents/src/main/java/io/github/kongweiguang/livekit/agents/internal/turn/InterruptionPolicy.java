/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.internal.turn.BackchannelPolicy.Assessment;
import io.github.kongweiguang.livekit.agents.internal.turn.BackchannelPolicy.Verdict;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import java.time.Duration;
import java.util.Objects;
import java.util.OptionalDouble;

/**
 * Stateless interruption and false-interruption recovery decision policy.
 *
 * <p>Enforces B13 by never inventing speech duration from wall-clock silence when reliable VAD is
 * present, and governs the {@code PAUSED_CANDIDATE -> INTERRUPTED / RESUME} transition when
 * {@link InterruptionOptions#resumeFalseInterruption()} is enabled.
 */
public final class InterruptionPolicy {
    private static final Duration SUSTAINED_CONFIRM_MARGIN = Duration.ofMillis(500);

    private final BackchannelPolicy backchannelPolicy;

    public InterruptionPolicy() {
        this(new BackchannelPolicy());
    }

    public InterruptionPolicy(BackchannelPolicy backchannelPolicy) {
        this.backchannelPolicy = Objects.requireNonNull(backchannelPolicy, "backchannelPolicy");
    }

    /**
     * Evaluates the current overlap state against {@link InterruptionOptions} and backchannel cues.
     *
     * <p>Backchannel classification runs independently of {@code minDuration}/{@code minWords} so
     * short finished acknowledgements (e.g. "嗯", "uh-huh") are discarded rather than becoming
     * ordinary user turns (P1-06). Explicit interruption vocabulary (e.g. "stop", "停") bypasses
     * {@code minWords} suppression and confirms immediately once {@code minDuration} is met.
     */
    public Decision evaluate(Context context) {
        Objects.requireNonNull(context, "context");
        TurnController.ActiveInterruption active = context.active();
        if (active == null
                || !active.options().enabled()
                || !active.allowInterruptions()) {
            return Decision.none("interruption_disabled");
        }
        InterruptionOptions options = active.options();
        Assessment assessment = backchannelPolicy.evaluate(
                context.transcript(),
                context.speechDuration(),
                context.backchannelProbability(),
                context.sinceAgentSpeechStart(),
                context.untilAgentSpeechEnd(),
                options);

        if (context.inPausedCandidate()) {
            if (!context.speechActive() && assessment.verdict() == Verdict.BACKCHANNEL) {
                return new Decision(Action.RESUME_FALSE_INTERRUPTION, assessment, "backchannel");
            }
            if (assessment.verdict() == Verdict.NOT_BACKCHANNEL) {
                return new Decision(
                        Action.CONFIRM_INTERRUPTION, assessment, "substantive_transcript");
            }
            if (context.speechActive() && isSustainedSpeech(context.speechDuration(), options)) {
                return new Decision(
                        Action.CONFIRM_INTERRUPTION, assessment, "sustained_user_speech");
            }
            return Decision.none("awaiting_pause_resolution");
        }

        if (!context.speechActive() && assessment.verdict() == Verdict.BACKCHANNEL) {
            return new Decision(
                    Action.IGNORE_BACKCHANNEL, assessment, "ended_as_backchannel");
        }

        boolean isExplicitInterrupt = assessment.verdict() == Verdict.NOT_BACKCHANNEL
                && "explicit_interrupt".equals(assessment.reason());

        if (context.speechDuration().compareTo(options.minDuration()) < 0) {
            return Decision.none("below_min_duration");
        }
        if (options.minWords() > 0 && context.wordCount() < options.minWords()
                && !isExplicitInterrupt) {
            return Decision.none("below_min_words");
        }

        if (!options.resumeFalseInterruption() || isExplicitInterrupt) {
            return new Decision(
                    Action.CONFIRM_INTERRUPTION,
                    assessment,
                    isExplicitInterrupt ? "explicit_interrupt" : "immediate_interruption");
        }

        return new Decision(Action.PAUSE_CANDIDATE, assessment, "candidate_pause");
    }

    /** Evaluates what action to take when {@code falseInterruptionTimeout} expires. */
    public Decision evaluateFalseInterruptionTimeout(Context context) {
        Objects.requireNonNull(context, "context");
        TurnController.ActiveInterruption active = context.active();
        if (active == null || !context.inPausedCandidate()) {
            return Decision.none("not_paused");
        }
        Assessment assessment = backchannelPolicy.evaluate(
                context.transcript(),
                context.speechDuration(),
                context.backchannelProbability(),
                context.sinceAgentSpeechStart(),
                context.untilAgentSpeechEnd(),
                active.options());
        if (context.speechActive() || assessment.verdict() == Verdict.NOT_BACKCHANNEL) {
            return new Decision(
                    Action.CONFIRM_INTERRUPTION, assessment, "timeout_while_speaking");
        }
        return new Decision(
                Action.RESUME_FALSE_INTERRUPTION, assessment, "false_interruption_timeout");
    }

    private static boolean isSustainedSpeech(
            Duration speechDuration, InterruptionOptions options) {
        Duration doubled = options.minDuration().multipliedBy(2);
        Duration withMargin = options.minDuration().plus(SUSTAINED_CONFIRM_MARGIN);
        Duration sustainedThreshold = doubled.compareTo(withMargin) > 0 ? doubled : withMargin;
        Duration ceiling = options.falseInterruptionTimeout();
        if (!ceiling.isZero() && sustainedThreshold.compareTo(ceiling) > 0) {
            sustainedThreshold = ceiling;
        }
        return speechDuration.compareTo(sustainedThreshold) >= 0;
    }

    public enum Action {
        NONE,
        PAUSE_CANDIDATE,
        CONFIRM_INTERRUPTION,
        RESUME_FALSE_INTERRUPTION,
        IGNORE_BACKCHANNEL
    }

    public record Context(
            TurnController.ActiveInterruption active,
            boolean reliableVad,
            Duration speechDuration,
            int wordCount,
            String transcript,
            boolean speechActive,
            boolean inPausedCandidate,
            OptionalDouble backchannelProbability,
            Duration sinceAgentSpeechStart,
            Duration untilAgentSpeechEnd) {

        /** Convenience constructor omitting trailing remaining-audio duration. */
        public Context(
                TurnController.ActiveInterruption active,
                boolean reliableVad,
                Duration speechDuration,
                int wordCount,
                String transcript,
                boolean speechActive,
                boolean inPausedCandidate,
                OptionalDouble backchannelProbability,
                Duration sinceAgentSpeechStart) {
            this(
                    active,
                    reliableVad,
                    speechDuration,
                    wordCount,
                    transcript,
                    speechActive,
                    inPausedCandidate,
                    backchannelProbability,
                    sinceAgentSpeechStart,
                    null);
        }
    }

    public record Decision(Action action, Assessment backchannelAssessment, String reason) {
        public static Decision none(String reason) {
            return new Decision(Action.NONE, null, reason);
        }
    }
}
