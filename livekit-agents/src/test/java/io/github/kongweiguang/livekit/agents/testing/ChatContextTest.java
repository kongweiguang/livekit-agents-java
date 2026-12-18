/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class ChatContextTest {

    @Test
    void constructorDefensivelyCopiesAndItemsAreImmutable() {
        List<ChatItem> source = new ArrayList<>();
        source.add(ChatMessage.user("hello"));
        ChatContext context = new ChatContext(source);
        source.add(ChatMessage.assistant("later"));

        assertThat(context.items()).containsExactly(ChatMessage.user("hello"));
        assertThatThrownBy(() -> context.items().add(ChatMessage.user("no")))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThat(ChatContext.of(List.of())).isSameAs(ChatContext.empty());
    }

    @Test
    void appendOperationsReturnIndependentSnapshots() {
        ChatContext empty = ChatContext.empty();
        ChatContext one = empty.withItem(ChatMessage.user("one"));
        ChatContext three = one.withItems(List.of(
                ChatMessage.assistant("two"), ChatMessage.user("three")));

        assertThat(empty.items()).isEmpty();
        assertThat(one.items()).hasSize(1);
        assertThat(three.items()).hasSize(3);
        assertThat(one.withItems(List.of())).isSameAs(one);
    }

    @Test
    void copyWithoutSystemPreservesDeveloperAndOtherItems() {
        ChatContext context = new ChatContext(List.of(
                ChatMessage.system("system"),
                ChatMessage.developer("developer"),
                ChatMessage.user("user")));

        ChatContext filtered = context.copyWithoutSystem();

        assertThat(filtered.items()).containsExactly(
                ChatMessage.developer("developer"), ChatMessage.user("user"));
        assertThat(context.items()).hasSize(3);
        assertThat(filtered.copyWithoutSystem()).isSameAs(filtered);
    }

    @Test
    void truncationAcceptsOnlyPrefixOfLastAssistantMessage() {
        ChatContext context = new ChatContext(List.of(
                ChatMessage.user("question"), ChatMessage.assistant("hello world")));

        ChatContext prefix = context.withTruncatedLastAssistant("hello");
        ChatContext length = context.withTruncatedLastAssistant(5);

        assertThat(prefix.items().getLast()).isEqualTo(ChatMessage.assistant("hello"));
        assertThat(length.items()).isEqualTo(prefix.items());
        assertThat(context.withTruncatedLastAssistant(11)).isSameAs(context);
        assertThat(context.items().getLast()).isEqualTo(ChatMessage.assistant("hello world"));
        assertThatThrownBy(() -> context.withTruncatedLastAssistant("world"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> context.withTruncatedLastAssistant(-1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> context.withTruncatedLastAssistant(12))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void truncationRequiresFinalAssistantItem() {
        ChatContext userOnly = new ChatContext(List.of(ChatMessage.user("question")));

        assertThatThrownBy(() -> userOnly.withTruncatedLastAssistant(0))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> ChatContext.empty().withTruncatedLastAssistant(0))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void lastAssistantMessageFindsMostRecentAssistant() {
        ChatMessage first = ChatMessage.assistant("first");
        ChatMessage last = ChatMessage.assistant("last");
        ChatContext context = new ChatContext(List.of(
                first, ChatMessage.user("middle"), last));

        assertThat(context.lastAssistantMessage()).contains(last);
        assertThat(ChatContext.empty().lastAssistantMessage()).isEmpty();
        assertThat(first.role()).isEqualTo(ChatRole.ASSISTANT);
    }
}
