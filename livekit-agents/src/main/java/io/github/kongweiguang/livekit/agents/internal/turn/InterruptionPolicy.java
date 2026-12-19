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

    /** Evaluates the current overlap state against {@link InterruptionOptions} and backchannel cues. */
    public Decision evaluate(Context context) {
        Objects.requireNonNull(context, "context");
        TurnController.ActiveInterruption active = context.active();
        if (active == null
                || !active.options().enabled()
                || !active.allowInterruptions()) {
            return Decision.none("interruption_disabled");
        }
        InterruptionOptions options = active.options();

        if (context.inPausedCandidate()) {
            Assessment assessment = backchannelPolicy.evaluate(
                    context.transcript(),
                    context.speechDuration(),
                    context.backchannelProbability(),
                    context.sinceAgentSpeechStart(),
                    options);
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

        if (context.speechDuration().compareTo(options.minDuration()) < 0) {
            return Decision.none("below_min_duration");
        }
        if (options.minWords() > 0 && context.wordCount() < options.minWords()) {
            return Decision.none("below_min_words");
        }

        Assessment assessment = backchannelPolicy.evaluate(
                context.transcript(),
                context.speechDuration(),
                context.backchannelProbability(),
                context.sinceAgentSpeechStart(),
                options);

        if (!options.resumeFalseInterruption()) {
            return new Decision(
                    Action.CONFIRM_INTERRUPTION, assessment, "immediate_interruption");
        }

        if (!context.speechActive() && assessment.verdict() == Verdict.BACKCHANNEL) {
            return new Decision(
                    Action.IGNORE_BACKCHANNEL, assessment, "ended_as_backchannel");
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
            Duration sinceAgentSpeechStart) {
    }

    public record Decision(Action action, Assessment backchannelAssessment, String reason) {
        public static Decision none(String reason) {
            return new Decision(Action.NONE, null, reason);
        }
    }
}
