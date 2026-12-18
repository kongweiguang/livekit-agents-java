/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** Programmable VAD with manual event timing, failures, cancellation, and bounded backpressure. */
public final class ScriptedVad implements Vad {
    private final FakeClock clock;
    private final int streamCapacity;
    private final CopyOnWriteArrayList<ScriptedVadStream> streams = new CopyOnWriteArrayList<>();

    public ScriptedVad(FakeClock clock) {
        this(clock, 16);
    }

    public ScriptedVad(FakeClock clock, int streamCapacity) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.streamCapacity = streamCapacity;
    }

    @Override
    public ScriptedVadStream openStream(CancellationToken cancellationToken) {
        ScriptedVadStream stream = new ScriptedVadStream(clock, streamCapacity, cancellationToken);
        streams.add(stream);
        return stream;
    }

    @Override
    public Capabilities capabilities() {
        return new Capabilities(true, true);
    }

    public ScriptedVadStream latestStream() {
        if (streams.isEmpty()) {
            throw new NoSuchElementException("No VAD stream has been opened");
        }
        return streams.getLast();
    }

    public List<ScriptedVadStream> streams() {
        return List.copyOf(streams);
    }

    public static final class ScriptedVadStream implements VadStream {
        private final ScriptedStreamSupport<VadEvent> support;
        private final CancellationToken cancellationToken;
        private final CopyOnWriteArrayList<AudioFrame> frames = new CopyOnWriteArrayList<>();
        private final AtomicInteger flushCount = new AtomicInteger();
        private final AtomicBoolean inputEnded = new AtomicBoolean();

        private ScriptedVadStream(
                FakeClock clock, int capacity, CancellationToken cancellationToken) {
            this.cancellationToken = Objects.requireNonNull(cancellationToken, "cancellationToken");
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

        /** Marks input ended; tests call {@link #complete()} when the scripted tail is emitted. */
        @Override
        public void endInput() {
            ensureActive();
            inputEnded.set(true);
        }

        @Override
        public ScriptedAsyncStream<VadEvent> events() {
            return support.stream();
        }

        @Override
        public void close() {
            support.close();
        }

        public void emit(VadEvent event) {
            support.emit(Objects.requireNonNull(event, "event"));
        }

        public FakeClock.ScheduledTask scheduleEmit(Duration delay, VadEvent event) {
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
                throw new IllegalStateException("VAD stream is closed");
            }
        }
    }
}
