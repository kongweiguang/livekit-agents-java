/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.model;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.BiFunction;
import java.util.function.Function;

/**
 * Streaming, provider-neutral large-language-model contract.
 *
 * <p>The runtime owns orchestration, memory, and tool calling in the host agent framework; this
 * SPI only turns an immutable conversation snapshot into a stream of text deltas. The convenience
 * factories let integrations adapt a framework callback without implementing a boilerplate class.
 */
public interface Llm {

    /**
     * Starts one streaming completion. The request carries both the immutable context and its
     * cancellation token so adapters that only inspect the request still retain cancellation.
     */
    AsyncStream<LlmChunk> chat(LlmRequest request, CancellationToken cancellationToken);

    /** Convenience overload using the cancellation token stored in the request. */
    default AsyncStream<LlmChunk> chat(LlmRequest request) {
        Objects.requireNonNull(request, "request");
        return chat(request, request.cancellationToken());
    }

    /** Immutable chat request pairing conversation history with its request-scoped cancellation. */
    record LlmRequest(ChatContext chatContext, CancellationToken cancellationToken) {
        public LlmRequest {
            Objects.requireNonNull(chatContext, "chatContext");
            Objects.requireNonNull(cancellationToken, "cancellationToken");
        }

        /** Creates a request that cannot be cancelled, useful for stateless probes. */
        public LlmRequest(ChatContext chatContext) {
            this(chatContext, CancellationToken.none());
        }

        public static LlmRequest of(
                ChatContext chatContext, CancellationToken cancellationToken) {
            return new LlmRequest(chatContext, cancellationToken);
        }
    }

    /**
     * One incremental text result. A sealed hierarchy leaves room for future non-text chunk kinds
     * while keeping the current streaming contract minimal and exhaustive for consumers.
     */
    sealed interface LlmChunk permits TextDelta {
        String text();

        /** Compatibility alias for consumers that refer to incremental model deltas. */
        default String deltaText() {
            return text();
        }

        /** Token accounting is optional metadata and absent for simple text-only streams. */
        default Optional<Usage> usage() {
            return Optional.empty();
        }

        static LlmChunk text(String deltaText) {
            return new TextDelta(deltaText);
        }
    }

    /** One non-null text delta emitted by a streaming model. */
    record TextDelta(String text) implements LlmChunk {
        public TextDelta {
            Objects.requireNonNull(text, "text");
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

    /**
     * Adapts a framework callback that streams plain text tokens for a conversation snapshot.
     *
     * <p>The callback is invoked once per completion and must return a non-null stream; each
     * string item becomes one {@link TextDelta} without extra buffering or thread handoff.
     */
    static Llm of(BiFunction<ChatContext, CancellationToken, AsyncStream<String>> responder) {
        Objects.requireNonNull(responder, "responder");
        return (request, cancellationToken) -> {
            Objects.requireNonNull(request, "request");
            Objects.requireNonNull(cancellationToken, "cancellationToken");
            AsyncStream<String> tokens = Objects.requireNonNull(
                    responder.apply(request.chatContext(), cancellationToken),
                    "responder returned null stream");
            return mapText(tokens);
        };
    }

    /** Adapts a context-only token-stream callback for frameworks that ignore cancellation. */
    static Llm of(Function<ChatContext, AsyncStream<String>> responder) {
        Objects.requireNonNull(responder, "responder");
        return of((chatContext, cancellationToken) -> responder.apply(chatContext));
    }

    /**
     * Adapts a synchronous single-string callback into a one-chunk stream for deterministic
     * greetings, echo providers, and simple framework bridges.
     */
    static Llm fromText(Function<ChatContext, String> responder) {
        Objects.requireNonNull(responder, "responder");
        return of((chatContext, cancellationToken) -> {
            cancellationToken.throwIfCancelled();
            String reply = Objects.requireNonNull(
                    responder.apply(chatContext), "responder returned null text");
            cancellationToken.throwIfCancelled();
            return AsyncStream.of(List.of(reply));
        });
    }

    /** Maps accepted text tokens lazily so backpressure and cancellation stay with the source. */
    private static AsyncStream<LlmChunk> mapText(AsyncStream<String> source) {
        Objects.requireNonNull(source, "source");
        return new AsyncStream<>() {
            @Override
            public Optional<LlmChunk> next() {
                return source.next().map(LlmChunk::text);
            }

            @Override
            public Optional<LlmChunk> poll(Duration timeout) {
                return source.poll(timeout).map(LlmChunk::text);
            }

            @Override
            public boolean isEnded() {
                return source.isEnded();
            }

            @Override
            public void close() {
                source.close();
            }
        };
    }
}
