/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.chat;

import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Immutable snapshot of conversation history.
 *
 * <p>Every mutation returns a new snapshot and the supplied collections are defensively copied,
 * making snapshots safe to pass between the session control lane and virtual-thread pipelines.
 */
public final class ChatContext {
    private static final ChatContext EMPTY = new ChatContext(List.of());

    private final List<ChatItem> items;

    public ChatContext(List<? extends ChatItem> items) {
        Objects.requireNonNull(items, "items");
        this.items = List.copyOf(items);
    }

    public static ChatContext empty() {
        return EMPTY;
    }

    public static ChatContext of(List<? extends ChatItem> items) {
        return items.isEmpty() ? EMPTY : new ChatContext(items);
    }

    public List<ChatItem> items() {
        return items;
    }

    /** Returns a snapshot with one item appended. */
    public ChatContext withItem(ChatItem item) {
        Objects.requireNonNull(item, "item");
        List<ChatItem> copy = new ArrayList<>(items.size() + 1);
        copy.addAll(items);
        copy.add(item);
        return new ChatContext(copy);
    }

    /** Returns a snapshot with all supplied items appended in iteration order. */
    public ChatContext withItems(Collection<? extends ChatItem> newItems) {
        Objects.requireNonNull(newItems, "newItems");
        if (newItems.isEmpty()) {
            return this;
        }
        List<ChatItem> copy = new ArrayList<>(items.size() + newItems.size());
        copy.addAll(items);
        copy.addAll(newItems);
        return new ChatContext(copy);
    }

    /**
     * Replaces the final assistant message with one of its prefixes.
     *
     * <p>The final history item must be an assistant message. Keeping an empty prefix as an empty
     * message makes a zero-sample interruption explicit; the Phase 1 runtime may prune it when
     * committing history.
     */
    public ChatContext withTruncatedLastAssistant(String contentPrefix) {
        Objects.requireNonNull(contentPrefix, "contentPrefix");
        int index = lastItemIndex();
        ChatMessage message = assistantAt(index);
        if (!message.content().startsWith(contentPrefix)) {
            throw new IllegalArgumentException("contentPrefix must be a prefix of the last assistant message");
        }
        if (contentPrefix.length() == message.content().length()) {
            return this;
        }
        return replace(index, ChatMessage.assistant(contentPrefix));
    }

    /** Truncates the final assistant message to {@code maxCharacters} Unicode UTF-16 units. */
    public ChatContext withTruncatedLastAssistant(int maxCharacters) {
        int index = lastItemIndex();
        ChatMessage message = assistantAt(index);
        if (maxCharacters < 0 || maxCharacters > message.content().length()) {
            throw new IllegalArgumentException(
                    "maxCharacters must be between 0 and " + message.content().length());
        }
        return withTruncatedLastAssistant(message.content().substring(0, maxCharacters));
    }

    /** Returns a snapshot without system messages; developer messages are preserved. */
    public ChatContext copyWithoutSystem() {
        List<ChatItem> filtered = items.stream()
                .filter(item -> !(item instanceof ChatMessage message)
                        || message.role() != ChatRole.SYSTEM)
                .toList();
        return filtered.size() == items.size() ? this : new ChatContext(filtered);
    }

    /** Finds the most recent assistant message, if any. */
    public Optional<ChatMessage> lastAssistantMessage() {
        for (int i = items.size() - 1; i >= 0; i--) {
            if (items.get(i) instanceof ChatMessage message
                    && message.role() == ChatRole.ASSISTANT) {
                return Optional.of(message);
            }
        }
        return Optional.empty();
    }

    private int lastItemIndex() {
        if (items.isEmpty()) {
            throw new IllegalStateException("Chat context is empty");
        }
        return items.size() - 1;
    }

    private ChatMessage assistantAt(int index) {
        if (!(items.get(index) instanceof ChatMessage message)
                || message.role() != ChatRole.ASSISTANT) {
            throw new IllegalStateException("Last chat item is not an assistant message");
        }
        return message;
    }

    private ChatContext replace(int index, ChatItem item) {
        List<ChatItem> copy = new ArrayList<>(items);
        copy.set(index, item);
        return new ChatContext(copy);
    }

    @Override
    public String toString() {
        return "ChatContext" + items;
    }
}
