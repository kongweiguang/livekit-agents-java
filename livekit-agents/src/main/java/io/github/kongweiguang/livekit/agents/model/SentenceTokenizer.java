/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.model;

import io.github.kongweiguang.livekit.agents.internal.tokenize.BasicSentenceTokenizer;

/** Incremental, provider-neutral sentence boundary detector. */
public interface SentenceTokenizer {

    Stream openStream();

    /** Returns the built-in pure-Java CJK/English tokenizer with its low-latency default. */
    static SentenceTokenizer defaultTokenizer() {
        return new BasicSentenceTokenizer();
    }

    /**
     * Returns the built-in tokenizer with a minimum streamed English chunk length.
     *
     * <p>CJK text bypasses this delay so short Chinese sentences can reach TTS promptly.
     */
    static SentenceTokenizer defaultTokenizer(int minSentenceLength) {
        return new BasicSentenceTokenizer(minSentenceLength);
    }

    /** Single-consumer incremental tokenizer stream. */
    interface Stream extends AutoCloseable {
        void pushText(String text);

        /** Emits all currently buffered text without marking the input as complete. */
        void flush();

        /** Marks input complete and emits any remaining sentence before ending the stream. */
        void endInput();

        AsyncStream<String> sentences();

        @Override
        void close();
    }
}
