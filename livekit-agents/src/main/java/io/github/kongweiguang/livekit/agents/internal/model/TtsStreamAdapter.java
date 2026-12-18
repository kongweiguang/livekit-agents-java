/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.model;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.SentenceTokenizer;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/** Turns streamed text deltas into ordered batch-synthesized sentence segments. */
public final class TtsStreamAdapter implements Tts {
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(1);

    private final BatchTts batchTts;
    private final SentenceTokenizer tokenizer;
    private final int sampleRate;
    private final int numChannels;

    /** Validates provider geometry eagerly so every opened stream has deterministic PCM metadata. */
    public TtsStreamAdapter(BatchTts batchTts, SentenceTokenizer tokenizer) {
        this.batchTts = Objects.requireNonNull(batchTts, "batchTts");
        this.tokenizer = Objects.requireNonNull(tokenizer, "tokenizer");
        this.sampleRate = batchTts.sampleRate();
        this.numChannels = batchTts.numChannels();
        if (sampleRate <= 0 || numChannels <= 0) {
            throw new IllegalArgumentException("sampleRate and numChannels must be positive");
        }
    }

    @Override
    public TtsStream openStream(TtsOptions options, CancellationToken cancellationToken) {
        return new AdapterStream(
                batchTts,
                tokenizer,
                Objects.requireNonNull(options, "options"),
                Objects.requireNonNull(cancellationToken, "cancellationToken"),
                sampleRate,
                numChannels);
    }

    @Override
    public int sampleRate() {
        return sampleRate;
    }

    @Override
    public int numChannels() {
        return numChannels;
    }

    @Override
    public Capabilities capabilities() {
        return new Capabilities(true, true);
    }

    private enum InputType {
        TEXT,
        FLUSH,
        END
    }

    private record Input(InputType type, String text) {
        private static Input text(String text) {
            return new Input(InputType.TEXT, Objects.requireNonNull(text, "text"));
        }

        private static Input flush() {
            return new Input(InputType.FLUSH, null);
        }

        private static Input end() {
            return new Input(InputType.END, null);
        }
    }

    /** Owns one tokenizer stream, two virtual threads, and the bounded input/output channels. */
    private static final class AdapterStream implements TtsStream {
        private final BatchTts batchTts;
        private final TtsOptions options;
        private final SentenceTokenizer.Stream tokenizerStream;
        private final int sampleRate;
        private final int numChannels;
        private final AsyncChannel<Input> input = new AsyncChannel<>(64);
        private final AsyncChannel<TtsEvent> output = new AsyncChannel<>(64);
        private final CancellationToken.Source cancellation = CancellationToken.source();
        private final TaskGroup tasks = new TaskGroup("tts-stream-adapter");
        private final ReentrantLock producerLock = new ReentrantLock();
        private final AtomicBoolean closed = new AtomicBoolean();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final AsyncStream<TtsEvent> view = new EventView();
        private final CancellationToken.Registration cancellationRegistration;

        private volatile CancellationToken.Registration parentRegistration;
        private volatile TaskGroup.Task forwardTask;
        private boolean inputEnded;

        private AdapterStream(
                BatchTts batchTts,
                SentenceTokenizer tokenizer,
                TtsOptions options,
                CancellationToken parent,
                int sampleRate,
                int numChannels) {
            this.batchTts = batchTts;
            this.options = options;
            this.sampleRate = sampleRate;
            this.numChannels = numChannels;
            parent.throwIfCancelled();
            this.tokenizerStream = Objects.requireNonNull(
                    tokenizer.openStream(), "tokenizer.openStream() returned null");
            this.cancellationRegistration = cancellation.onCancel(this::abort);
            try {
                parentRegistration = parent.onCancel(cancellation::cancel);
                cancellation.throwIfCancelled();
                forwardTask = tasks.spawn("forward", token -> runGuarded(this::forwardInput));
                tasks.spawn("synthesize", token -> runGuarded(this::synthesize));
            } catch (RuntimeException | Error constructionFailure) {
                if (parentRegistration != null) {
                    parentRegistration.close();
                }
                cancellationRegistration.close();
                cancellation.cancel();
                input.abort();
                output.abort();
                tokenizerStream.close();
                tasks.close();
                throw constructionFailure;
            }
        }

        @Override
        public void pushText(String text) {
            Objects.requireNonNull(text, "text");
            produce(Input.text(text));
        }

        @Override
        public void flush() {
            produce(Input.flush());
        }

        @Override
        public void endInput() {
            producerLock.lock();
            try {
                ensureActive();
                if (inputEnded) {
                    return;
                }
                inputEnded = true;
                input.send(Input.end(), cancellation);
                input.complete();
            } finally {
                producerLock.unlock();
            }
        }

        @Override
        public AsyncStream<TtsEvent> events() {
            return view;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                if (parentRegistration != null) {
                    parentRegistration.close();
                }
                cancellation.cancel();
            }
            input.abort();
            output.abort();
            tokenizerStream.close();
            tasks.close();
            if (!tasks.isOnTaskThread()) {
                tasks.closeAndAwait(CLOSE_TIMEOUT);
            }
        }

        private void produce(Input value) {
            producerLock.lock();
            try {
                ensureActive();
                input.send(value, cancellation);
            } finally {
                producerLock.unlock();
            }
        }

        private void ensureActive() {
            cancellation.throwIfCancelled();
            if (closed.get()) {
                throw new IllegalStateException("TTS stream is closed");
            }
            if (inputEnded) {
                throw new IllegalStateException("TTS input has ended");
            }
        }

        /** Tokenizer calls are serialized on this worker; the synthesis worker drains concurrently. */
        private void forwardInput() {
            while (true) {
                Optional<Input> next = input.next();
                if (next.isEmpty()) {
                    tokenizerStream.endInput();
                    return;
                }
                Input value = next.get();
                switch (value.type()) {
                    case TEXT -> tokenizerStream.pushText(value.text());
                    case FLUSH -> tokenizerStream.flush();
                    case END -> {
                        tokenizerStream.endInput();
                        return;
                    }
                }
            }
        }

        /**
         * Synthesizes strictly in sentence order and derives timed-text ends from real PCM duration.
         * A batch result is one complete segment, so its sole frame is final even before an
         * explicit flush; flush and endInput therefore never leave a non-final tail behind.
         */
        private void synthesize() {
            AsyncStream<String> sentences = tokenizerStream.sentences();
            Duration accumulatedDuration = Duration.ZERO;
            int segmentIndex = 0;
            while (true) {
                Optional<String> next = sentences.next();
                if (next.isEmpty()) {
                    await(forwardTask.completion(), cancellation);
                    output.complete();
                    finishNormally();
                    return;
                }

                String sentence = next.get().strip();
                if (sentence.isEmpty()) {
                    continue;
                }
                cancellation.throwIfCancelled();
                Duration start = accumulatedDuration;
                AudioFrame frame = await(
                        batchTts.synthesize(sentence, options, cancellation), cancellation);
                Objects.requireNonNull(frame, "batchTts returned null AudioFrame");
                validateGeometry(frame);
                Duration end = start.plus(frame.duration());
                int currentSegment = segmentIndex++;

                output.send(new TimedText(sentence, start, end, currentSegment), cancellation);
                output.send(new SynthesizedAudio(frame, currentSegment, true), cancellation);
                accumulatedDuration = end;
            }
        }

        /** Prevents metadata and actual PCM geometry from silently diverging across sentences. */
        private void validateGeometry(AudioFrame frame) {
            if (frame.sampleRate() != sampleRate || frame.numChannels() != numChannels) {
                throw new IllegalArgumentException(
                        "TTS frame geometry " + frame.sampleRate() + "Hz/"
                                + frame.numChannels() + "ch does not match adapter geometry "
                                + sampleRate + "Hz/" + numChannels + "ch");
            }
        }

        private void finishNormally() {
            tokenizerStream.close();
            if (parentRegistration != null) {
                parentRegistration.close();
            }
            cancellationRegistration.close();
        }

        private void fail(Throwable thrown) {
            Throwable cause = unwrap(thrown);
            if (failure.compareAndSet(null, cause)) {
                output.fail(cause);
                cancellation.cancel();
            }
        }

        private void runGuarded(Runnable action) {
            try {
                action.run();
            } catch (Throwable thrown) {
                if (!cancellation.isCancelled() && !closed.get()) {
                    fail(thrown);
                }
            }
        }

        private void abort() {
            input.abort();
            tokenizerStream.close();
            tasks.close();
            if (failure.get() == null) {
                output.abort();
            }
        }

        private static Throwable unwrap(Throwable thrown) {
            if (thrown instanceof CompletionException && thrown.getCause() != null) {
                return thrown.getCause();
            }
            return thrown;
        }

        /** Races provider completion against cancellation instead of blocking uninterruptibly. */
        private static <T> T await(
                CompletableFuture<T> future, CancellationToken cancellationToken) {
            Objects.requireNonNull(future, "future");
            CompletableFuture<T> result = new CompletableFuture<>();
            CancellationToken.Registration registration = cancellationToken.onCancel(() -> {
                result.completeExceptionally(new CancellationException("Stream cancelled"));
                future.cancel(false);
            });
            try {
                cancellationToken.throwIfCancelled();
                future.whenComplete((value, thrown) -> {
                    if (thrown == null) {
                        result.complete(value);
                    } else {
                        result.completeExceptionally(unwrap(thrown));
                    }
                });
                cancellationToken.throwIfCancelled();
                return result.join();
            } finally {
                registration.close();
            }
        }

        private final class EventView implements AsyncStream<TtsEvent> {
            @Override
            public Optional<TtsEvent> next() {
                return output.next();
            }

            @Override
            public Optional<TtsEvent> poll(Duration timeout) {
                return output.poll(timeout);
            }

            @Override
            public boolean isEnded() {
                return output.isEnded();
            }

            @Override
            public void close() {
                AdapterStream.this.close();
            }
        }
    }
}
