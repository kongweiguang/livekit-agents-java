/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import java.time.Duration;
import java.util.Locale;
import java.util.Objects;
import java.util.OptionalDouble;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Classifies brief overlapping user utterances as conversational backchannels vs genuine
 * interruptions.
 *
 * <p>Combines optional acoustic {@code backchannelProbability} from a {@code TurnDetector} with
 * bounded duration, boundary windows, and bilingual (ZH/EN) acknowledgement vs interrupt-intent
 * lexicons so short listener cues like "嗯", "好的", or "uh-huh" do not cut off agent replies.
 */
public final class BackchannelPolicy {
    static final Duration DEFAULT_MAX_BACKCHANNEL_DURATION = Duration.ofMillis(1200);
    static final Duration SHORT_AMBIGUOUS_DURATION = Duration.ofMillis(400);
    static final double BACKCHANNEL_PROBABILITY_THRESHOLD = 0.5;

    private static final Pattern EDGE_PUNCTUATION =
            Pattern.compile("^[\\p{P}\\p{S}\\s]+|[\\p{P}\\p{S}\\s]+$");
    private static final Pattern WHITESPACE = Pattern.compile("\\s+");

    private static final Set<String> BACKCHANNEL_PHRASES = Set.of(
            "嗯", "嗯嗯", "嗯哼", "啊", "哦", "噢", "呃", "对", "对对", "对的", "对啊",
            "是的", "是", "好", "好的", "行", "行的", "行行", "明白", "知道了", "了解",
            "收到", "没错", "哈", "哈哈", "呵呵",
            "uh-huh", "uh huh", "uhuh", "mhm", "mm-hmm", "mmhmm", "hmm", "hm",
            "yeah", "yea", "yep", "yes", "ok", "okay", "right", "sure",
            "got it", "i see", "aha", "ah", "oh", "uh", "um");

    private static final Set<String> EXPLICIT_INTERRUPTION_PHRASES = Set.of(
            "等一下", "等下", "等等", "停", "停下", "暂停", "别说了", "别说", "打断",
            "不对", "不是", "不行", "不要", "换个", "重新",
            "wait", "stop", "hold on", "pause", "quiet", "silence", "no", "nope",
            "cancel", "abort", "excuse me", "actually", "question", "help");

    /** Evaluates whether overlapping user activity is a conversational backchannel. */
    public Assessment evaluate(
            String transcript,
            Duration speechDuration,
            OptionalDouble backchannelProbability,
            Duration sinceAgentSpeechStart,
            InterruptionOptions options) {
        return evaluate(
                transcript,
                speechDuration,
                backchannelProbability,
                sinceAgentSpeechStart,
                null,
                options);
    }

    /**
     * Evaluates whether overlapping user activity is a conversational backchannel, applying
     * boundary suppression inside either {@link InterruptionOptions#backchannelBoundaryStart()} or
     * {@link InterruptionOptions#backchannelBoundaryEnd()}.
     */
    public Assessment evaluate(
            String transcript,
            Duration speechDuration,
            OptionalDouble backchannelProbability,
            Duration sinceAgentSpeechStart,
            Duration untilAgentSpeechEnd,
            InterruptionOptions options) {
        Objects.requireNonNull(speechDuration, "speechDuration");
        Objects.requireNonNull(backchannelProbability, "backchannelProbability");
        Objects.requireNonNull(options, "options");

        String normalized = normalize(transcript);
        int words = normalized.isEmpty() ? 0 : spokenWordCount(normalized);
        boolean inBoundaryWindow = isWithinStartBoundary(sinceAgentSpeechStart, options)
                || isWithinEndBoundary(untilAgentSpeechEnd, options);

        if (backchannelProbability.isPresent()
                && backchannelProbability.getAsDouble() >= BACKCHANNEL_PROBABILITY_THRESHOLD
                && words <= 3
                && !isExplicitInterruptionPhrase(normalized)) {
            return new Assessment(
                    Verdict.BACKCHANNEL, normalized, backchannelProbability, "detector_probability");
        }

        if (!normalized.isEmpty()) {
            if (isExplicitInterruptionPhrase(normalized)) {
                return new Assessment(
                        Verdict.NOT_BACKCHANNEL, normalized, backchannelProbability, "explicit_interrupt");
            }
            if (isBackchannelPhrase(normalized)
                    && speechDuration.compareTo(DEFAULT_MAX_BACKCHANNEL_DURATION) <= 0) {
                return new Assessment(
                        Verdict.BACKCHANNEL, normalized, backchannelProbability, "backchannel_phrase");
            }
            int substantiveWords = Math.max(2, options.minWords());
            if (words >= substantiveWords
                    || speechDuration.compareTo(DEFAULT_MAX_BACKCHANNEL_DURATION) > 0) {
                return new Assessment(
                        Verdict.NOT_BACKCHANNEL, normalized, backchannelProbability, "substantive_speech");
            }
            // Single non-backchannel word (e.g. "weather"): treat as real speech if sustained
            // outside the leading/trailing agent backchannel boundary windows.
            if (speechDuration.compareTo(options.minDuration()) >= 0 && !inBoundaryWindow) {
                return new Assessment(
                        Verdict.NOT_BACKCHANNEL, normalized, backchannelProbability, "non_backchannel_word");
            }
            return new Assessment(
                    Verdict.UNCERTAIN, normalized, backchannelProbability, "single_ambiguous_word");
        }

        if (speechDuration.compareTo(DEFAULT_MAX_BACKCHANNEL_DURATION) > 0) {
            return new Assessment(
                    Verdict.NOT_BACKCHANNEL, "", backchannelProbability, "sustained_speech_duration");
        }
        if (inBoundaryWindow && speechDuration.compareTo(SHORT_AMBIGUOUS_DURATION) <= 0) {
            return new Assessment(
                    Verdict.UNCERTAIN, "", backchannelProbability, "boundary_window_short_burst");
        }
        return new Assessment(
                Verdict.UNCERTAIN, "", backchannelProbability, "awaiting_transcript_or_timeout");
    }

    /** Returns true when {@code text} normalizes to a canonical Chinese or English backchannel cue. */
    public static boolean isBackchannelPhrase(String text) {
        String normalized = normalize(text);
        return !normalized.isEmpty() && BACKCHANNEL_PHRASES.contains(normalized);
    }

    /** Returns true when {@code text} expresses explicit barge-in intent. */
    public static boolean isExplicitInterruptionPhrase(String text) {
        String normalized = normalize(text);
        return !normalized.isEmpty() && EXPLICIT_INTERRUPTION_PHRASES.contains(normalized);
    }

    /** Returns whether {@code sinceAgentSpeechStart} falls inside {@code backchannelBoundaryStart}. */
    public static boolean isWithinStartBoundary(
            Duration sinceAgentSpeechStart, InterruptionOptions options) {
        if (sinceAgentSpeechStart == null || sinceAgentSpeechStart.isNegative()) {
            return false;
        }
        Duration boundary = options.backchannelBoundaryStart();
        return !boundary.isZero() && sinceAgentSpeechStart.compareTo(boundary) <= 0;
    }

    /** Returns whether {@code untilAgentSpeechEnd} falls inside {@code backchannelBoundaryEnd}. */
    public static boolean isWithinEndBoundary(
            Duration untilAgentSpeechEnd, InterruptionOptions options) {
        if (untilAgentSpeechEnd == null || untilAgentSpeechEnd.isNegative()) {
            return false;
        }
        Duration boundary = options.backchannelBoundaryEnd();
        return !boundary.isZero() && untilAgentSpeechEnd.compareTo(boundary) <= 0;
    }

    static String normalize(String text) {
        if (text == null) {
            return "";
        }
        String stripped = EDGE_PUNCTUATION.matcher(text).replaceAll("");
        if (stripped.isEmpty()) {
            return "";
        }
        return WHITESPACE.matcher(stripped).replaceAll(" ").toLowerCase(Locale.ROOT);
    }

    /** Counts Latin words and CJK code points consistently with {@link BargeInTracker}. */
    static int spokenWordCount(String text) {
        return BargeInTracker.spokenWordCount(text);
    }

    public enum Verdict {
        BACKCHANNEL,
        NOT_BACKCHANNEL,
        UNCERTAIN
    }

    public record Assessment(
            Verdict verdict,
            String normalizedText,
            OptionalDouble probability,
            String reason) {
    }
}
