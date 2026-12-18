/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.model;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/**
 * Zero-dependency heuristic end-of-turn detector for CJK and English conversations.
 *
 * <p>This detector intentionally favors predictable, language-agnostic cues over a model: terminal
 * punctuation signals a complete turn, trailing connectors/fillers delay endpointing, and
 * unpunctuated utterances use a medium-high prior so noisy ASR transcripts still commit promptly.
 * Hosts with a trained EOU model can replace it through {@link TurnDetector} without changing the
 * runtime.
 */
public final class HeuristicTurnDetector implements TurnDetector {
    private static final double TERMINAL_PROBABILITY = 0.90;
    private static final double CONTINUATION_PROBABILITY = 0.20;
    private static final double UNPUNCTUATED_PROBABILITY = 0.70;
    private static final double NEUTRAL_PROBABILITY = 0.50;

    private static final Set<Character> TERMINAL_PUNCTUATION =
            Set.of('。', '？', '！', '.', '?', '!', '…');
    private static final Set<Character> CONTINUATION_PUNCTUATION =
            Set.of('，', ',', '、', '：', ':');
    private static final Set<Character> CLOSING_DELIMITERS =
            Set.of('"', '\'', '”', '’', '」', '』', '）', ')', ']', '}');
    private static final Set<String> CJK_CONTINUATIONS =
            Set.of("然后", "因为", "但是", "不过", "就是", "那个", "嗯", "呃", "还有", "而且", "或者", "所以");
    private static final Set<String> ENGLISH_CONTINUATIONS = Set.of(
            "and", "but", "or", "so", "because", "um", "uh", "well", "like");

    private final double unlikelyThreshold;

    /** Creates a detector using the default {@code 0.5} unlikely threshold. */
    public HeuristicTurnDetector() {
        this(0.5);
    }

    /** Creates a detector with a validated probability threshold used by the endpointing tracker. */
    public HeuristicTurnDetector(double unlikelyThreshold) {
        if (!Double.isFinite(unlikelyThreshold)
                || unlikelyThreshold < 0.0
                || unlikelyThreshold > 1.0) {
            throw new IllegalArgumentException(
                    "unlikelyThreshold must be between 0.0 and 1.0");
        }
        this.unlikelyThreshold = unlikelyThreshold;
    }

    @Override
    public double predictEndOfTurn(
            ChatContext chatContext, String language, CancellationToken cancellationToken) {
        Objects.requireNonNull(chatContext, "chatContext");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        cancellationToken.throwIfCancelled();
        String text = lastUserMessage(chatContext);
        if (text == null || text.isBlank()) {
            return NEUTRAL_PROBABILITY;
        }
        String normalized = stripTrailingDelimiters(text.strip());
        if (normalized.isEmpty()) {
            return CONTINUATION_PROBABILITY;
        }
        char last = normalized.charAt(normalized.length() - 1);
        if (TERMINAL_PUNCTUATION.contains(last)) {
            return TERMINAL_PROBABILITY;
        }
        if (CONTINUATION_PUNCTUATION.contains(last)) {
            return CONTINUATION_PROBABILITY;
        }
        String lower = normalized.toLowerCase(Locale.ROOT);
        if (endsWithCjkContinuation(lower) || endsWithEnglishContinuation(lower)) {
            return CONTINUATION_PROBABILITY;
        }
        cancellationToken.throwIfCancelled();
        return UNPUNCTUATED_PROBABILITY;
    }

    @Override
    public double unlikelyThreshold(String language) {
        return unlikelyThreshold;
    }

    /** Returns the configured threshold for callers and configuration tests. */
    public double unlikelyThreshold() {
        return unlikelyThreshold;
    }

    /** The heuristic is script-based rather than locale-bound and accepts every language tag. */
    @Override
    public boolean supportsLanguage(String language) {
        return true;
    }

    private static String lastUserMessage(ChatContext chatContext) {
        for (int index = chatContext.items().size() - 1; index >= 0; index--) {
            ChatItem item = chatContext.items().get(index);
            if (item instanceof ChatMessage message && message.role() == ChatRole.USER) {
                return message.content();
            }
        }
        return null;
    }

    /** Ignores whitespace and closing delimiters so quoted sentences still expose punctuation. */
    private static String stripTrailingDelimiters(String text) {
        int end = text.length();
        while (end > 0) {
            char current = text.charAt(end - 1);
            if (Character.isWhitespace(current) || CLOSING_DELIMITERS.contains(current)) {
                end--;
                continue;
            }
            break;
        }
        return text.substring(0, end);
    }

    private static boolean endsWithCjkContinuation(String text) {
        for (String suffix : CJK_CONTINUATIONS) {
            if (text.endsWith(suffix)) {
                return true;
            }
        }
        return false;
    }

    private static boolean endsWithEnglishContinuation(String text) {
        int end = text.length();
        int start = end;
        while (start > 0) {
            char current = text.charAt(start - 1);
            if (Character.isLetter(current) || current == '\'') {
                start--;
                continue;
            }
            break;
        }
        if (start == end) {
            return false;
        }
        return ENGLISH_CONTINUATIONS.contains(text.substring(start, end));
    }
}
