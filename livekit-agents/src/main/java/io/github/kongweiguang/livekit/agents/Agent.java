/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Immutable agent definition using composition and lambda hooks rather than implementation
 * inheritance. Model, turn-handling, and node overrides decorate the session providers selected
 * for this agent.
 */
public final class Agent {
    private final String id;
    private final String instructions;
    private final Vad vad;
    private final Stt stt;
    private final Llm llm;
    private final Tts tts;
    private final TurnHandlingOptions turnHandling;
    private final SttOptions sttOptions;
    private final TtsOptions ttsOptions;
    private final ChatContext chatContext;
    private final Consumer<AgentContext> onEnter;
    private final Consumer<AgentContext> onExit;
    private final UserTurnCompletedHook onUserTurnCompleted;
    private final SttNode sttNode;
    private final LlmNode llmNode;
    private final TtsNode ttsNode;

    private Agent(Builder builder) {
        this.id = builder.id;
        this.instructions = builder.instructions;
        this.vad = builder.vad;
        this.stt = builder.stt;
        this.llm = builder.llm;
        this.tts = builder.tts;
        this.turnHandling = builder.turnHandling;
        this.sttOptions = builder.sttOptions;
        this.ttsOptions = builder.ttsOptions;
        this.chatContext = builder.chatContext;
        this.onEnter = builder.onEnter;
        this.onExit = builder.onExit;
        this.onUserTurnCompleted = builder.onUserTurnCompleted;
        this.sttNode = builder.sttNode;
        this.llmNode = builder.llmNode;
        this.ttsNode = builder.ttsNode;
    }

    public static Builder builder() {
        return new Builder();
    }

    public String id() {
        return id;
    }

    public String instructions() {
        return instructions;
    }

    public Optional<Vad> vad() {
        return Optional.ofNullable(vad);
    }

    public Optional<Stt> stt() {
        return Optional.ofNullable(stt);
    }

    public Optional<Llm> llm() {
        return Optional.ofNullable(llm);
    }

    public Optional<Tts> tts() {
        return Optional.ofNullable(tts);
    }

    /** Returns this agent's turn-handling override, falling back to session options when empty. */
    public Optional<TurnHandlingOptions> turnHandling() {
        return Optional.ofNullable(turnHandling);
    }

    public Optional<SttOptions> sttOptions() {
        return Optional.ofNullable(sttOptions);
    }

    public Optional<TtsOptions> ttsOptions() {
        return Optional.ofNullable(ttsOptions);
    }

    public ChatContext chatContext() {
        return chatContext;
    }

    public Optional<Consumer<AgentContext>> onEnter() {
        return Optional.ofNullable(onEnter);
    }

    public Optional<Consumer<AgentContext>> onExit() {
        return Optional.ofNullable(onExit);
    }

    public Optional<UserTurnCompletedHook> onUserTurnCompleted() {
        return Optional.ofNullable(onUserTurnCompleted);
    }

    public Optional<SttNode> sttNode() {
        return Optional.ofNullable(sttNode);
    }

    public Optional<LlmNode> llmNode() {
        return Optional.ofNullable(llmNode);
    }

    public Optional<TtsNode> ttsNode() {
        return Optional.ofNullable(ttsNode);
    }

    public Builder toBuilder() {
        return new Builder()
                .id(id)
                .instructions(instructions)
                .vad(vad)
                .stt(stt)
                .llm(llm)
                .tts(tts)
                .turnHandling(turnHandling)
                .sttOptions(sttOptions)
                .ttsOptions(ttsOptions)
                .chatContext(chatContext)
                .onEnter(onEnter)
                .onExit(onExit)
                .onUserTurnCompleted(onUserTurnCompleted)
                .sttNode(sttNode)
                .llmNode(llmNode)
                .ttsNode(ttsNode);
    }

    @FunctionalInterface
    public interface SttNode {
        Stt.SttStream openStream(
                Stt delegate, Stt.SttOptions options, CancellationToken cancellationToken);
    }

    @FunctionalInterface
    public interface LlmNode {
        AsyncStream<LlmChunk> chat(
                Llm delegate, LlmRequest request, CancellationToken cancellationToken);
    }

    @FunctionalInterface
    public interface TtsNode {
        Tts.TtsStream openStream(
                Tts delegate, Tts.TtsOptions options, CancellationToken cancellationToken);
    }

    @FunctionalInterface
    public interface UserTurnCompletedHook {
        void onUserTurnCompleted(
                AgentContext context, ChatContext chatContext, ChatMessage userMessage);
    }

    public static final class Builder {
        private String id = UUID.randomUUID().toString();
        private String instructions = "";
        private Vad vad;
        private Stt stt;
        private Llm llm;
        private Tts tts;
        private TurnHandlingOptions turnHandling;
        private SttOptions sttOptions;
        private TtsOptions ttsOptions;
        private ChatContext chatContext = ChatContext.empty();
        private Consumer<AgentContext> onEnter;
        private Consumer<AgentContext> onExit;
        private UserTurnCompletedHook onUserTurnCompleted;
        private SttNode sttNode;
        private LlmNode llmNode;
        private TtsNode ttsNode;

        private Builder() {
        }

        public Builder id(String id) {
            Objects.requireNonNull(id, "id");
            if (id.isBlank()) {
                throw new IllegalArgumentException("id must not be blank");
            }
            this.id = id;
            return this;
        }

        public Builder instructions(String instructions) {
            this.instructions = Objects.requireNonNull(instructions, "instructions");
            return this;
        }

        public Builder vad(Vad vad) {
            this.vad = vad;
            return this;
        }

        public Builder stt(Stt stt) {
            this.stt = stt;
            return this;
        }

        public Builder llm(Llm llm) {
            this.llm = llm;
            return this;
        }

        public Builder tts(Tts tts) {
            this.tts = tts;
            return this;
        }

        /** Sets a turn-handling override; {@code null} clears it for {@link #toBuilder()}. */
        public Builder turnHandling(TurnHandlingOptions turnHandling) {
            this.turnHandling = turnHandling;
            return this;
        }

        public Builder sttOptions(SttOptions sttOptions) {
            this.sttOptions = sttOptions;
            return this;
        }

        public Builder ttsOptions(TtsOptions ttsOptions) {
            this.ttsOptions = ttsOptions;
            return this;
        }

        public Builder chatContext(ChatContext chatContext) {
            this.chatContext = Objects.requireNonNull(chatContext, "chatContext");
            return this;
        }

        public Builder onEnter(Consumer<AgentContext> onEnter) {
            this.onEnter = onEnter;
            return this;
        }

        public Builder onExit(Consumer<AgentContext> onExit) {
            this.onExit = onExit;
            return this;
        }

        public Builder onUserTurnCompleted(UserTurnCompletedHook hook) {
            this.onUserTurnCompleted = hook;
            return this;
        }

        public Builder sttNode(SttNode sttNode) {
            this.sttNode = sttNode;
            return this;
        }

        public Builder llmNode(LlmNode llmNode) {
            this.llmNode = llmNode;
            return this;
        }

        public Builder ttsNode(TtsNode ttsNode) {
            this.ttsNode = ttsNode;
            return this;
        }

        public Agent build() {
            return new Agent(this);
        }
    }
}
