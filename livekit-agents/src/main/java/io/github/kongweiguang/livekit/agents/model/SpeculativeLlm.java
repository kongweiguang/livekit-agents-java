/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.model;

import io.github.kongweiguang.livekit.agents.CancellationToken;

/**
 * Optional capability marker for {@link Llm} providers whose speculative calls are side-effect-free.
 *
 * <p>Only providers implementing this interface participate in preemptive generation before a user
 * turn is formally committed. External agent bridges with tool or state side effects remain on the
 * standard post-commit {@link Llm#chat(LlmRequest, CancellationToken)} path.
 */
public interface SpeculativeLlm extends Llm {

    /**
     * Starts a cancellable speculative completion with zero side effects on session state or tools.
     */
    default AsyncStream<LlmChunk> prepareSpeculative(
            LlmRequest request, CancellationToken cancellationToken) {
        return chat(request, cancellationToken);
    }
}
