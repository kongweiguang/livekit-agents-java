/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.model;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;

/** Semantic end-of-turn probability provider used by {@code TurnMode.EOU}. */
public interface TurnDetector {

    /**
     * Returns a probability in {@code [0.0, 1.0]} that the current context is a complete turn.
     * Implementations must honor cancellation while waiting for remote inference.
     */
    double predictEndOfTurn(
            ChatContext chatContext, String language, CancellationToken cancellationToken);

    /** Probability below which the endpointing tracker treats a turn as unlikely. */
    default double unlikelyThreshold(String language) {
        return 0.5;
    }

    /** Returns whether this detector can provide meaningful results for {@code language}. */
    default boolean supportsLanguage(String language) {
        return language != null && !language.isBlank();
    }
}
