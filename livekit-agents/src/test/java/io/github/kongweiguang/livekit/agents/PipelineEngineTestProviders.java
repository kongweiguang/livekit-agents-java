/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsStream;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** Controllable providers used only by the pipeline concurrency tests. */
final class PipelineEngineTestProviders {
    private PipelineEngineTestProviders() {
    }

    static final class BlockingFirstTextOutput
            extends PipelineEngineTestSupport.ImmediateTextOutput {
        private final String blockedText;
        final CountDownLatch oldEntered = new CountDownLatch(1);
        private final CompletableFuture<Void> oldResult = new CompletableFuture<>();
        private final AtomicBoolean block = new AtomicBoolean(true);

        BlockingFirstTextOutput(String blockedText) {
            this.blockedText = blockedText;
        }

        @Override
        public CompletableFuture<Void> sendText(String text) {
            if (text.equals(blockedText) && block.compareAndSet(true, false)) {
                super.sendText(text);
                oldEntered.countDown();
                return oldResult;
            }
            return super.sendText(text);
        }

        void releaseOld() {
            oldResult.complete(null);
        }
    }

    static final class CountingLlmStream implements AsyncStream<LlmChunk> {
        private final AsyncStream<LlmChunk> delegate;
        final AtomicInteger reads = new AtomicInteger();
        final CountDownLatch tenthRead = new CountDownLatch(1);
        private final int signaledRead;

        CountingLlmStream(List<LlmChunk> chunks, int signaledRead) {
            this.delegate = AsyncStream.of(chunks);
            this.signaledRead = signaledRead;
        }

        @Override
        public Optional<LlmChunk> next() {
            if (reads.incrementAndGet() == signaledRead) {
                tenthRead.countDown();
            }
            return delegate.next();
        }

        @Override
        public Optional<LlmChunk> poll(Duration timeout) {
            return next();
        }

        @Override
        public boolean isEnded() {
            return delegate.isEnded();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    static final class BlockingTts implements Tts {
        final CountDownLatch firstPush = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicBoolean first = new AtomicBoolean(true);

        @Override
        public TtsStream openStream(TtsOptions options, CancellationToken cancellationToken) {
            return new TtsStream() {
                @Override
                public void pushText(String text) {
                    if (first.compareAndSet(true, false)) {
                        firstPush.countDown();
                        try {
                            release.await();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new CancellationException("interrupted");
                        }
                    }
                }

                @Override
                public void flush() {
                }

                @Override
                public void endInput() {
                }

                @Override
                public AsyncStream<TtsEvent> events() {
                    return AsyncStream.empty();
                }

                @Override
                public void close() {
                    release.countDown();
                }
            };
        }

        @Override
        public int sampleRate() {
            return 24_000;
        }

        @Override
        public int numChannels() {
            return 1;
        }

        void release() {
            release.countDown();
        }
    }
}
