/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.model;

/**
 * Incremental sentence boundary detector.
 *
 * <p>The pure-Java CJK/English implementation arrives in Phase 3; this contract already fixes
 * stream ownership and prevents tokenizer implementations from leaking into provider APIs.
 */
public interface SentenceTokenizer {

    Stream openStream();

    /** Single-consumer incremental tokenizer stream. */
    interface Stream extends AutoCloseable {
        void pushText(String text);

        /** Marks input complete and emits any remaining sentence before ending the stream. */
        void endInput();

        AsyncStream<String> sentences();

        @Override
        void close();
    }
}
