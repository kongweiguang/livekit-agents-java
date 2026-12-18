/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** Programmable TTS with timed text/audio events, manual completion, and backpressure. */
public final class ScriptedTts implements Tts {
    private final FakeClock clock;
    private final int streamCapacity;
    private final int sampleRate;
    private final int numChannels;
    private final CopyOnWriteArrayList<ScriptedTtsStream> streams = new CopyOnWriteArrayList<>();

    public ScriptedTts(FakeClock clock) {
        this(clock, 24_000, 1, 16);
    }

    public ScriptedTts(FakeClock clock, int sampleRate, int numChannels, int streamCapacity) {
        this.clock = Objects.requireNonNull(clock, "clock");
        if (sampleRate <= 0 || numChannels <= 0) {
            throw new IllegalArgumentException("sampleRate and numChannels must be positive");
        }
        this.sampleRate = sampleRate;
        this.numChannels = numChannels;
        this.streamCapacity = streamCapacity;
    }

    @Override
    public ScriptedTtsStream openStream(TtsOptions options, CancellationToken cancellationToken) {
        ScriptedTtsStream stream = new ScriptedTtsStream(
                clock, streamCapacity, options, cancellationToken);
        streams.add(stream);
        return stream;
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

    public ScriptedTtsStream latestStream() {
        if (streams.isEmpty()) {
            throw new NoSuchElementException("No TTS stream has been opened");
        }
        return streams.getLast();
    }

    public List<ScriptedTtsStream> streams() {
        return List.copyOf(streams);
    }

    public static final class ScriptedTtsStream implements TtsStream {
        private final ScriptedStreamSupport<TtsEvent> support;
        private final CancellationToken cancellationToken;
        private final TtsOptions options;
        private final CopyOnWriteArrayList<String> texts = new CopyOnWriteArrayList<>();
        private final AtomicInteger flushCount = new AtomicInteger();
        private final AtomicBoolean inputEnded = new AtomicBoolean();

        private ScriptedTtsStream(
                FakeClock clock,
                int capacity,
                TtsOptions options,
                CancellationToken cancellationToken) {
            this.cancellationToken = Objects.requireNonNull(cancellationToken, "cancellationToken");
            this.options = Objects.requireNonNull(options, "options");
            this.support = new ScriptedStreamSupport<>(clock, capacity, cancellationToken);
        }

        @Override
        public void pushText(String text) {
            ensureActive();
            texts.add(Objects.requireNonNull(text, "text"));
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
        public ScriptedAsyncStream<TtsEvent> events() {
            return support.stream();
        }

        @Override
        public void close() {
            support.close();
        }

        public void emit(TtsEvent event) {
            support.emit(Objects.requireNonNull(event, "event"));
        }

        public void emitAudio(AudioFrame frame, int segmentIndex, boolean lastFrame) {
            emit(new SynthesizedAudio(frame, segmentIndex, lastFrame));
        }

        public void emitTimedText(TimedText timedText) {
            emit(timedText);
        }

        public FakeClock.ScheduledTask scheduleEmit(Duration delay, TtsEvent event) {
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

        public TtsOptions options() {
            return options;
        }

        public List<String> texts() {
            return List.copyOf(texts);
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
                throw new IllegalStateException("TTS stream is closed");
            }
        }
    }
}
