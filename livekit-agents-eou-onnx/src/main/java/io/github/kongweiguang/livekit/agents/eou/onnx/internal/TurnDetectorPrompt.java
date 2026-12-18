/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eou.onnx.internal;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import java.text.Normalizer;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Objects;

/**
 * Exact text normalization and ChatML formatting matching the Python turn-detector runner.
 *
 * <p>Only user and assistant turns with non-blank text are considered; the most recent six turns
 * are normalized with NFKC + lowercase, stripped of Unicode punctuation except apostrophe and
 * hyphen, collapsed, merged when adjacent roles repeat, and wrapped in Qwen2 ChatML tokens. The
 * final {@code <|im_end|>} is removed so the model scores the current utterance as unfinished.
 */
public final class TurnDetectorPrompt {
    public static final int MAX_HISTORY_TURNS = 6;

    private TurnDetectorPrompt() {
    }

    /** Applies NFKC, locale-neutral lowercase, punctuation stripping, and whitespace collapse. */
    public static String normalizeText(String text) {
        if (text == null || text.isEmpty()) {
            return "";
        }
        String normalized = Normalizer.normalize(text, Normalizer.Form.NFKC)
                .toLowerCase(Locale.ROOT);
        StringBuilder withoutPunctuation = new StringBuilder(normalized.length());
        for (int index = 0; index < normalized.length(); ) {
            int codePoint = normalized.codePointAt(index);
            index += Character.charCount(codePoint);
            if (!isStrippedPunctuation(codePoint)) {
                withoutPunctuation.appendCodePoint(codePoint);
            }
        }
        StringBuilder collapsed = new StringBuilder(withoutPunctuation.length());
        boolean pendingSpace = false;
        for (int index = 0; index < withoutPunctuation.length(); ) {
            int codePoint = withoutPunctuation.codePointAt(index);
            index += Character.charCount(codePoint);
            if (Character.isWhitespace(codePoint)) {
                if (collapsed.length() > 0) {
                    pendingSpace = true;
                }
                continue;
            }
            if (pendingSpace) {
                collapsed.append(' ');
                pendingSpace = false;
            }
            collapsed.appendCodePoint(codePoint);
        }
        return collapsed.toString();
    }

    /** Formats the last six user/assistant turns as Qwen2 ChatML without the final EOU token. */
    public static String formatChatContext(ChatContext chatContext) {
        Objects.requireNonNull(chatContext, "chatContext");
        List<ChatMessage> selected = new ArrayList<>();
        for (ChatItem item : chatContext.items()) {
            if (!(item instanceof ChatMessage message)) {
                continue;
            }
            ChatRole role = message.role();
            if (role != ChatRole.USER && role != ChatRole.ASSISTANT) {
                continue;
            }
            String content = message.content();
            if (content == null || content.isBlank()) {
                continue;
            }
            selected.add(message);
        }
        if (selected.size() > MAX_HISTORY_TURNS) {
            selected = selected.subList(selected.size() - MAX_HISTORY_TURNS, selected.size());
        }

        List<Turn> turns = new ArrayList<>();
        for (ChatMessage message : selected) {
            String roleName = message.role() == ChatRole.USER ? "user" : "assistant";
            String content = normalizeText(message.content());
            if (!turns.isEmpty() && turns.get(turns.size() - 1).roleName().equals(roleName)) {
                Turn previous = turns.get(turns.size() - 1);
                turns.set(
                        turns.size() - 1,
                        new Turn(previous.roleName(), previous.content() + " " + content));
            } else {
                turns.add(new Turn(roleName, content));
            }
        }
        if (turns.isEmpty()) {
            return "";
        }
        StringBuilder convoText = new StringBuilder();
        for (Turn turn : turns) {
            convoText.append("<|im_start|>")
                    .append(turn.roleName())
                    .append('\n')
                    .append(turn.content())
                    .append("<|im_end|>\n");
        }
        int end = convoText.lastIndexOf("<|im_end|>");
        return end < 0 ? convoText.toString() : convoText.substring(0, end);
    }

    /** Unicode punctuation matches Python {@code unicodedata.category(ch).startswith("P")}. */
    private static boolean isStrippedPunctuation(int codePoint) {
        if (codePoint == '\'' || codePoint == '-') {
            return false;
        }
        int type = Character.getType(codePoint);
        return type == Character.CONNECTOR_PUNCTUATION
                || type == Character.DASH_PUNCTUATION
                || type == Character.START_PUNCTUATION
                || type == Character.END_PUNCTUATION
                || type == Character.INITIAL_QUOTE_PUNCTUATION
                || type == Character.FINAL_QUOTE_PUNCTUATION
                || type == Character.OTHER_PUNCTUATION;
    }

    private record Turn(String roleName, String content) {
    }
}
