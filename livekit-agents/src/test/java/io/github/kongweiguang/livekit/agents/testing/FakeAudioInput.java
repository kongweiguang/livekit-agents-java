/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

/** Single-consumer fake PCM input with scheduled frames and observable backpressure. */
public final class FakeAudioInput implements AudioInput {
    private final FakeClock clock;
    private final int sampleRate;
    private final int numChannels;
    private final ScriptedStreamSupport<AudioFrame> support;
    private final CopyOnWriteArrayList<AudioFrame> emittedFrames = new CopyOnWriteArrayList<>();
    private final AtomicBoolean inputEnded = new AtomicBoolean();

    public FakeAudioInput(FakeClock clock, int sampleRate, int numChannels) {
        this(clock, sampleRate, numChannels, 16, CancellationToken.none());
    }

    public FakeAudioInput(
            FakeClock clock,
            int sampleRate,
            int numChannels,
            int streamCapacity,
            CancellationToken cancellationToken) {
        this.clock = Objects.requireNonNull(clock, "clock");
        if (sampleRate <= 0 || numChannels <= 0) {
            throw new IllegalArgumentException("sampleRate and numChannels must be positive");
        }
        this.sampleRate = sampleRate;
        this.numChannels = numChannels;
        this.support = new ScriptedStreamSupport<>(clock, streamCapacity, cancellationToken);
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
    public ScriptedAsyncStream<AudioFrame> frames() {
        return support.stream();
    }

    @Override
    public void close() {
        support.close();
    }

    public void emit(AudioFrame frame) {
        validateGeometry(frame);
        if (support.emit(frame)) {
            emittedFrames.add(frame);
        }
    }

    public FakeClock.ScheduledTask scheduleEmit(Duration delay, AudioFrame frame) {
        validateGeometry(frame);
        return clock.schedule(delay, () -> emit(frame));
    }

    public void endInput() {
        inputEnded.set(true);
        support.complete();
    }

    public void fail(Throwable cause) {
        support.fail(cause);
    }

    public List<AudioFrame> emittedFrames() {
        return List.copyOf(emittedFrames);
    }

    public boolean inputEnded() {
        return inputEnded.get();
    }

    public boolean isCancelled() {
        return support.isCancelled();
    }

    public int lateCallbackCount() {
        return support.lateCallbackCount();
    }

    public void awaitBlockedProducer() {
        support.awaitBlockedProducer();
    }

    private void validateGeometry(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        if (frame.sampleRate() != sampleRate || frame.numChannels() != numChannels) {
            throw new IllegalArgumentException("Audio frame geometry does not match this input");
        }
    }
}
