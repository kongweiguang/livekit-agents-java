/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.model;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadStream;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/** Adapts batch recognition and VAD events into the streaming STT contract. */
public final class SttStreamAdapter implements Stt {
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(1);

    private final BatchStt batchStt;
    private final Vad vad;

    /** Creates an adapter without opening a stream or starting any threads. */
    public SttStreamAdapter(BatchStt batchStt, Vad vad) {
        this.batchStt = Objects.requireNonNull(batchStt, "batchStt");
        this.vad = Objects.requireNonNull(vad, "vad");
    }

    @Override
    public SttStream openStream(SttOptions options, CancellationToken cancellationToken) {
        return new AdapterStream(
                batchStt,
                vad,
                Objects.requireNonNull(options, "options"),
                Objects.requireNonNull(cancellationToken, "cancellationToken"));
    }

    @Override
    public Capabilities capabilities() {
        return new Capabilities(true, false, true);
    }

    private enum InputType {
        FRAME,
        FLUSH,
        END
    }

    private record Input(InputType type, AudioFrame frame) {
        private static Input frame(AudioFrame frame) {
            return new Input(InputType.FRAME, Objects.requireNonNull(frame, "frame"));
        }

        private static Input flush() {
            return new Input(InputType.FLUSH, null);
        }

        private static Input end() {
            return new Input(InputType.END, null);
        }
    }

    /** Owns one VAD stream, two virtual threads, and all channels for a single recognition. */
    private static final class AdapterStream implements SttStream {
        private final BatchStt batchStt;
        private final SttOptions options;
        private final VadStream vadStream;
        private final AsyncChannel<Input> input = new AsyncChannel<>(64);
        private final AsyncChannel<SpeechEvent> output = new AsyncChannel<>(64);
        private final CancellationToken.Source cancellation = CancellationToken.source();
        private final TaskGroup tasks = new TaskGroup("stt-stream-adapter");
        private final ReentrantLock producerLock = new ReentrantLock();
        private final ReentrantLock audioLock = new ReentrantLock(true);
        private final ArrayDeque<AudioFrame> audioFrames = new ArrayDeque<>();
        private final AtomicBoolean closed = new AtomicBoolean();
        private final AtomicReference<Throwable> failure = new AtomicReference<>();
        private final AsyncStream<SpeechEvent> view = new EventView();
        private final CancellationToken.Registration cancellationRegistration;

        private volatile CancellationToken.Registration parentRegistration;
        private volatile TaskGroup.Task forwardTask;
        private boolean inputEnded;

        private AdapterStream(
                BatchStt batchStt,
                Vad vad,
                SttOptions options,
                CancellationToken parent) {
            this.batchStt = batchStt;
            this.options = options;
            parent.throwIfCancelled();
            this.vadStream = Objects.requireNonNull(
                    vad.openStream(cancellation), "vad.openStream() returned null");
            this.cancellationRegistration = cancellation.onCancel(this::abort);
            try {
                parentRegistration = parent.onCancel(cancellation::cancel);
                cancellation.throwIfCancelled();
                forwardTask = tasks.spawn("forward", token -> runGuarded(this::forwardInput));
                tasks.spawn("recognize", token -> runGuarded(this::recognize));
            } catch (RuntimeException | Error constructionFailure) {
                if (parentRegistration != null) {
                    parentRegistration.close();
                }
                cancellationRegistration.close();
                cancellation.cancel();
                input.abort();
                output.abort();
                vadStream.close();
                tasks.close();
                throw constructionFailure;
            }
        }

        @Override
        public void pushFrame(AudioFrame frame) {
            Objects.requireNonNull(frame, "frame");
            produce(Input.frame(frame));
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
        public AsyncStream<SpeechEvent> events() {
            return view;
        }

        /** Cancellation is non-blocking; only an explicit close waits for owned threads. */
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
            vadStream.close();
            tasks.close();
            if (!tasks.isOnTaskThread() && tasks.closeAndAwait(CLOSE_TIMEOUT)) {
                audioLock.lock();
                try {
                    audioFrames.clear();
                } finally {
                    audioLock.unlock();
                }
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
                throw new IllegalStateException("STT stream is closed");
            }
            if (inputEnded) {
                throw new IllegalStateException("STT input has ended");
            }
        }

        /** Serializes input with VAD calls while leaving cancellation and output consumption free. */
        private void forwardInput() {
            while (true) {
                Optional<Input> next = input.next();
                if (next.isEmpty()) {
                    vadStream.endInput();
                    return;
                }
                Input value = next.get();
                switch (value.type()) {
                    case FRAME -> forwardFrame(value.frame());
                    case FLUSH -> vadStream.flush();
                    case END -> {
                        vadStream.endInput();
                        return;
                    }
                }
            }
        }

        /**
         * Adds a frame before calling VAD so synchronous VAD events cannot overtake its audio.
         * The fair lock lets an END consumer snapshot the utterance before the next producer.
         */
        private void forwardFrame(AudioFrame frame) {
            audioLock.lock();
            try {
                cancellation.throwIfCancelled();
                audioFrames.addLast(frame);
                vadStream.pushFrame(frame);
            } finally {
                audioLock.unlock();
            }
        }

        /** Emits boundaries in VAD order and recognizes one immutable combined utterance at END. */
        private void recognize() {
            AsyncStream<VadEvent> events = vadStream.events();
            while (true) {
                Optional<VadEvent> next = events.next();
                if (next.isEmpty()) {
                    await(forwardTask.completion(), cancellation);
                    output.complete();
                    finishNormally();
                    return;
                }
                VadEvent event = next.get();
                switch (event.type()) {
                    case START_OF_SPEECH -> output.send(SpeechEvent.startOfSpeech(), cancellation);
                    case END_OF_SPEECH -> recognizeUtterance();
                    case INFERENCE_DONE -> {
                        // Batch STT has no inference-progress event to expose.
                    }
                }
            }
        }

        private void recognizeUtterance() {
            List<AudioFrame> frames = drainAudioFrames();
            output.send(SpeechEvent.endOfSpeech(), cancellation);
            if (frames.isEmpty()) {
                return;
            }

            AudioFrame combined = AudioFrame.combine(frames);
            SpeechData data = await(
                    batchStt.transcribe(combined, options, cancellation), cancellation);
            Objects.requireNonNull(data, "batchStt returned null SpeechData");
            if (!data.text().isBlank()) {
                output.send(
                        new SpeechEvent(SpeechEvent.Type.FINAL_TRANSCRIPT, data), cancellation);
            }
        }

        private List<AudioFrame> drainAudioFrames() {
            audioLock.lock();
            try {
                List<AudioFrame> drained = new ArrayList<>(audioFrames);
                audioFrames.clear();
                return drained;
            } finally {
                audioLock.unlock();
            }
        }

        private void finishNormally() {
            vadStream.close();
            if (parentRegistration != null) {
                parentRegistration.close();
            }
            cancellationRegistration.close();
        }

        /** First failure wins; accepted output remains drainable before the terminal cause. */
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

        /** Wakes both workers, the VAD, and consumers without waiting on provider code. */
        private void abort() {
            input.abort();
            vadStream.close();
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

        /**
         * Waits without uninterruptible Future.join() semantics and cancels the provider future.
         * This lets an adapter worker exit even when a non-cooperative future never completes.
         */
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

        /** Closing the public event view also terminates the adapter's owned workers. */
        private final class EventView implements AsyncStream<SpeechEvent> {
            @Override
            public Optional<SpeechEvent> next() {
                return output.next();
            }

            @Override
            public Optional<SpeechEvent> poll(Duration timeout) {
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
