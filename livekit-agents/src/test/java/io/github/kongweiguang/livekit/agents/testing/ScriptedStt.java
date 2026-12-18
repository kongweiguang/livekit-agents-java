/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** Programmable STT with explicit interim/final timing and late-callback observation. */
public final class ScriptedStt implements Stt {
    private final FakeClock clock;
    private final int streamCapacity;
    private final CopyOnWriteArrayList<ScriptedSttStream> streams = new CopyOnWriteArrayList<>();

    public ScriptedStt(FakeClock clock) {
        this(clock, 16);
    }

    public ScriptedStt(FakeClock clock, int streamCapacity) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.streamCapacity = streamCapacity;
    }

    @Override
    public ScriptedSttStream openStream(SttOptions options, CancellationToken cancellationToken) {
        ScriptedSttStream stream = new ScriptedSttStream(
                clock, streamCapacity, options, cancellationToken);
        streams.add(stream);
        return stream;
    }

    @Override
    public Capabilities capabilities() {
        return new Capabilities(true, true, true);
    }

    public ScriptedSttStream latestStream() {
        if (streams.isEmpty()) {
            throw new NoSuchElementException("No STT stream has been opened");
        }
        return streams.getLast();
    }

    public List<ScriptedSttStream> streams() {
        return List.copyOf(streams);
    }

    public static final class ScriptedSttStream implements SttStream {
        private final ScriptedStreamSupport<SpeechEvent> support;
        private final CancellationToken cancellationToken;
        private final SttOptions options;
        private final CopyOnWriteArrayList<AudioFrame> frames = new CopyOnWriteArrayList<>();
        private final AtomicInteger flushCount = new AtomicInteger();
        private final AtomicBoolean inputEnded = new AtomicBoolean();

        private ScriptedSttStream(
                FakeClock clock,
                int capacity,
                SttOptions options,
                CancellationToken cancellationToken) {
            this.cancellationToken = Objects.requireNonNull(cancellationToken, "cancellationToken");
            this.options = Objects.requireNonNull(options, "options");
            this.support = new ScriptedStreamSupport<>(clock, capacity, cancellationToken);
        }

        @Override
        public void pushFrame(AudioFrame frame) {
            ensureActive();
            frames.add(Objects.requireNonNull(frame, "frame"));
        }

        @Override
        public void flush() {
            ensureActive();
            flushCount.incrementAndGet();
        }

        @Override
        public void endInput() {
            ensureActive();
            inputEnded.set(true);
        }

        @Override
        public ScriptedAsyncStream<SpeechEvent> events() {
            return support.stream();
        }

        @Override
        public void close() {
            support.close();
        }

        public void emit(SpeechEvent event) {
            support.emit(Objects.requireNonNull(event, "event"));
        }

        public void emitInterim(String text) {
            emit(SpeechEvent.interim(text));
        }

        public void emitFinal(String text) {
            emit(SpeechEvent.finalTranscript(text));
        }

        public FakeClock.ScheduledTask scheduleEmit(Duration delay, SpeechEvent event) {
            return support.scheduleEmit(delay, Objects.requireNonNull(event, "event"));
        }

        public void fail(Throwable cause) {
            support.fail(cause);
        }

        public FakeClock.ScheduledTask scheduleFailure(Duration delay, Throwable cause) {
            return support.scheduleFailure(delay, cause);
        }

        public void complete() {
            support.complete();
        }

        public SttOptions options() {
            return options;
        }

        public List<AudioFrame> frames() {
            return List.copyOf(frames);
        }

        public int flushCount() {
            return flushCount.get();
        }

        public boolean inputEnded() {
            return inputEnded.get();
        }

        public boolean isCancelled() {
            return support.isCancelled();
        }

        public boolean isClosed() {
            return support.isClosed();
        }

        public int lateCallbackCount() {
            return support.lateCallbackCount();
        }

        public void awaitBlockedProducer() {
            support.awaitBlockedProducer();
        }

        private void ensureActive() {
            cancellationToken.throwIfCancelled();
            if (support.isClosed()) {
                throw new IllegalStateException("STT stream is closed");
            }
        }
    }
}
