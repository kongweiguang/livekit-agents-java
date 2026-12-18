/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.model;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.tools.Tool;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Streaming, provider-neutral large-language-model contract. */
public interface Llm {

    AsyncStream<LlmChunk> chat(LlmRequest request, CancellationToken cancellationToken);

    /** Immutable chat request with an explicit tool policy. */
    record LlmRequest(ChatContext chatContext, List<Tool> tools, ToolChoice toolChoice) {
        public LlmRequest {
            Objects.requireNonNull(chatContext, "chatContext");
            Objects.requireNonNull(tools, "tools");
            tools = List.copyOf(tools);
            Objects.requireNonNull(toolChoice, "toolChoice");
        }

        public LlmRequest(ChatContext chatContext) {
            this(chatContext, List.of(), new ToolChoice.Auto());
        }

        public static LlmRequest of(ChatContext chatContext) {
            return new LlmRequest(chatContext);
        }
    }

    /** One incremental model result; empty optionals distinguish absent usage from zero usage. */
    record LlmChunk(
            String deltaText,
            List<ToolCallDelta> toolCallDeltas,
            Optional<Usage> usage) {
        public LlmChunk {
            Objects.requireNonNull(deltaText, "deltaText");
            Objects.requireNonNull(toolCallDeltas, "toolCallDeltas");
            toolCallDeltas = List.copyOf(toolCallDeltas);
            Objects.requireNonNull(usage, "usage");
        }

        public LlmChunk(String deltaText) {
            this(deltaText, List.of(), Optional.empty());
        }

        public LlmChunk(String deltaText, List<ToolCallDelta> toolCallDeltas) {
            this(deltaText, toolCallDeltas, Optional.empty());
        }

        public LlmChunk(String deltaText, List<ToolCallDelta> toolCallDeltas, Usage usage) {
            this(deltaText, toolCallDeltas, Optional.ofNullable(usage));
        }

        public static LlmChunk text(String deltaText) {
            return new LlmChunk(deltaText);
        }
    }

    /** A streaming tool-call fragment; IDs and names may be empty on continuation chunks. */
    record ToolCallDelta(int index, String callId, String name, String argumentsDelta) {
        public ToolCallDelta {
            if (index < 0) {
                throw new IllegalArgumentException("index must not be negative");
            }
            Objects.requireNonNull(callId, "callId");
            Objects.requireNonNull(name, "name");
            Objects.requireNonNull(argumentsDelta, "argumentsDelta");
        }

        public ToolCallDelta(int index, String argumentsDelta) {
            this(index, "", "", argumentsDelta);
        }
    }

    /** Token accounting reported by a provider. */
    record Usage(int promptTokens, int completionTokens, int totalTokens) {
        public static final Usage EMPTY = new Usage(0, 0, 0);

        public Usage {
            if (promptTokens < 0 || completionTokens < 0 || totalTokens < 0) {
                throw new IllegalArgumentException("token counts must not be negative");
            }
        }
    }

    /** Provider-neutral tool selection policy. */
    sealed interface ToolChoice permits ToolChoice.Auto, ToolChoice.Required, ToolChoice.None,
            ToolChoice.Named {
        record Auto() implements ToolChoice {
        }

        record Required() implements ToolChoice {
        }

        record None() implements ToolChoice {
        }

        record Named(String name) implements ToolChoice {
            public Named {
                Objects.requireNonNull(name, "name");
                if (name.isBlank()) {
                    throw new IllegalArgumentException("name must not be blank");
                }
            }
        }
    }
}
