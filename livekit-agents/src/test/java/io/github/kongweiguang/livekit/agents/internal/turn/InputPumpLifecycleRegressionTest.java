/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Stt.SttStream;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedStt;
import io.github.kongweiguang.livekit.agents.testing.ScriptedVad;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Regression tests for InputPump slot handoff, loop close, manual switch, and retry draining. */
@Timeout(10)
class InputPumpLifecycleRegressionTest {
    private FakeClock clock;
    private SessionLoop loop;
    private TaskGroup tasks;
    private InputPump pump;
    private List<Throwable> errors;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
        loop = new SessionLoop("input-pump-regression", fakeTimers(clock));
        tasks = new TaskGroup("input-pump-regression-tasks");
        errors = new CopyOnWriteArrayList<>();
    }

    @AfterEach
    void tearDown() {
        try {
            if (pump != null) {
                pump.close();
            }
        } finally {
            tasks.closeAndAwait(Duration.ofSeconds(1));
            loop.close();
            loop.awaitTermination(Duration.ofSeconds(1));
        }
    }

    @Test
    void reconfigureDuringBlockingOpenClosesLateOldStreamAndOpensReplacement()
            throws Exception {
        BlockingOpenStt oldStt = new BlockingOpenStt();
        ScriptedStt replacementStt = new ScriptedStt(clock);
        CountingAudioInput input = new CountingAudioInput();
        pump = new InputPump(
                loop, tasks, input, event -> { }, (event, language) -> { },
                errors::add);
        Agent plain = Agent.builder().build();
        loop.submit(() -> {
            pump.start(plain, providers(TurnMode.STT, null, oldStt));
            return null;
        }).join();
        assertThat(oldStt.openEntered.await(1, TimeUnit.SECONDS)).isTrue();

        loop.submit(() -> {
            pump.reconfigure(plain, providers(TurnMode.STT, null, replacementStt));
            return null;
        }).join();
        oldStt.releaseOpen.countDown();

        awaitCondition(() -> oldStt.lateStream != null && oldStt.lateStream.closed.get());
        awaitCondition(() -> replacementStt.streams().size() == 1);
        assertThat(oldStt.lateStream.closed).isTrue();
        assertThat(errors).isEmpty();
    }

    @Test
    void reconfigureWithBlockedEventWorkersDoesNotDeadlockAndClosesOldStreams()
            throws Exception {
        ScriptedStt oldStt = new ScriptedStt(clock);
        ScriptedVad oldVad = new ScriptedVad(clock);
        ScriptedStt newStt = new ScriptedStt(clock);
        ScriptedVad newVad = new ScriptedVad(clock);
        CountingAudioInput input = new CountingAudioInput();
        pump = new InputPump(
                loop, tasks, input, event -> { }, (event, language) -> { },
                errors::add);
        Agent plain = Agent.builder().build();
        loop.submit(() -> {
            pump.start(plain, providers(TurnMode.VAD, oldVad, oldStt));
            return null;
        }).join();
        awaitCondition(() -> oldStt.streams().size() == 1 && oldVad.streams().size() == 1);

        loop.submit(() -> {
            pump.reconfigure(plain, providers(TurnMode.VAD, newVad, newStt));
            return null;
        }).join();
        awaitCondition(() -> newStt.streams().size() == 1 && newVad.streams().size() == 1);
        assertThat(oldStt.latestStream().isClosed()).isTrue();
        assertThat(oldVad.latestStream().isClosed()).isTrue();
        assertThat(errors).isEmpty();
    }

    @Test
    void reconfigureToManualStopsAudioPollingAndBackRestartsInput() throws Exception {
        ScriptedStt oldStt = new ScriptedStt(clock);
        ScriptedVad oldVad = new ScriptedVad(clock);
        CountingAudioInput input = new CountingAudioInput();
        pump = new InputPump(
                loop, tasks, input, event -> { }, (event, language) -> { },
                errors::add);
        Agent plain = Agent.builder().build();
        loop.submit(() -> {
            pump.start(plain, providers(TurnMode.VAD, oldVad, oldStt));
            return null;
        }).join();
        awaitCondition(() -> oldStt.streams().size() == 1 && oldVad.streams().size() == 1);
        awaitCondition(() -> input.framesCalls.get() == 1);

        loop.submit(() -> {
            pump.reconfigure(plain, providers(TurnMode.MANUAL, null, null));
            return null;
        }).join();
        awaitCondition(() -> oldStt.latestStream().isClosed()
                && oldVad.latestStream().isClosed());

        ScriptedStt newStt = new ScriptedStt(clock);
        ScriptedVad newVad = new ScriptedVad(clock);
        loop.submit(() -> {
            pump.reconfigure(plain, providers(TurnMode.VAD, newVad, newStt));
            return null;
        }).join();
        awaitCondition(() -> newStt.streams().size() == 1 && newVad.streams().size() == 1);
        awaitCondition(() -> input.framesCalls.get() == 2);

        AudioFrame frame = AudioFrame.fromPcm16(new short[160], 16_000, 1);
        input.emit(frame);
        awaitCondition(() -> newStt.latestStream().frames().size() == 1
                && newVad.latestStream().frames().size() == 1);
        assertThat(newStt.latestStream().frames()).containsExactly(frame);
        assertThat(newVad.latestStream().frames()).containsExactly(frame);
        assertThat(errors).isEmpty();
    }

    @Test
    void failAttemptDrainsOldAttemptAndBacksOffExponentially() throws Exception {
        ScriptedStt stt = new ScriptedStt(clock);
        CountingAudioInput input = new CountingAudioInput();
        CountDownLatch firstError = new CountDownLatch(1);
        CountDownLatch secondError = new CountDownLatch(1);
        AtomicInteger errorCount = new AtomicInteger();
        pump = new InputPump(
                loop, tasks, input, event -> { }, (event, language) -> { },
                failure -> {
                    errors.add(failure);
                    if (errorCount.incrementAndGet() == 1) {
                        firstError.countDown();
                    } else {
                        secondError.countDown();
                    }
                });
        Agent plain = Agent.builder().build();
        loop.submit(() -> {
            pump.start(plain, providers(TurnMode.STT, null, stt));
            return null;
        }).join();
        awaitCondition(() -> stt.streams().size() == 1);
        awaitCondition(() -> input.activePolls.get() == 1);

        stt.latestStream().fail(new IllegalStateException("first failure"));
        assertThat(firstError.await(1, TimeUnit.SECONDS)).isTrue();
        awaitCondition(() -> stt.latestStream().isClosed());
        awaitCondition(() -> clock.pendingTaskCount() == 1);
        advance(Duration.ofMillis(99));
        assertThat(stt.streams()).hasSize(1);
        assertThat(input.maxActivePolls.get()).isLessThanOrEqualTo(1);

        advance(Duration.ofMillis(1));
        awaitCondition(() -> stt.streams().size() == 2);
        assertThat(stt.streams().get(0).isClosed()).isTrue();
        awaitCondition(() -> input.activePolls.get() == 1);

        stt.latestStream().fail(new IllegalStateException("second failure"));
        assertThat(secondError.await(1, TimeUnit.SECONDS)).isTrue();
        awaitCondition(() -> stt.latestStream().isClosed());
        awaitCondition(() -> clock.pendingTaskCount() == 1);
        advance(Duration.ofMillis(199));
        assertThat(stt.streams()).hasSize(2);
        assertThat(input.maxActivePolls.get()).isLessThanOrEqualTo(1);

        advance(Duration.ofMillis(1));
        awaitCondition(() -> stt.streams().size() == 3);
        assertThat(stt.streams().get(1).isClosed()).isTrue();
        assertThat(input.maxActivePolls.get()).isLessThanOrEqualTo(1);
        assertThat(errors).hasSize(2);
    }

    @Test
    void closeCancelsPendingRetryWithoutRestartingZombieAttempt() throws Exception {
        ScriptedStt stt = new ScriptedStt(clock);
        CountingAudioInput input = new CountingAudioInput();
        pump = new InputPump(
                loop, tasks, input, event -> { }, (event, language) -> { },
                errors::add);
        Agent plain = Agent.builder().build();
        loop.submit(() -> {
            pump.start(plain, providers(TurnMode.STT, null, stt));
            return null;
        }).join();
        awaitCondition(() -> stt.streams().size() == 1);
        awaitCondition(() -> input.activePolls.get() == 1);
        stt.latestStream().fail(new IllegalStateException("retry close failure"));
        awaitCondition(() -> errors.size() == 1);
        awaitCondition(() -> stt.latestStream().isClosed());
        awaitCondition(() -> clock.pendingTaskCount() == 1);

        pump.close();
        advance(Duration.ofSeconds(10));

        assertThat(stt.streams()).hasSize(1);
        assertThat(errors).hasSize(1);
        awaitCondition(() -> input.activePolls.get() == 0);
    }

    @Test
    void reconfigureWhileFailedDrainIsBlockedStartsFreshProviderAfterDrain() throws Exception {
        FailingCloseStt oldStt = new FailingCloseStt();
        ScriptedStt newStt = new ScriptedStt(clock);
        CountingAudioInput input = new CountingAudioInput();
        pump = new InputPump(
                loop, tasks, input, event -> { }, (event, language) -> { },
                errors::add);
        Agent plain = Agent.builder().build();
        loop.submit(() -> {
            pump.start(plain, providers(TurnMode.STT, null, oldStt));
            return null;
        }).join();
        awaitCondition(() -> oldStt.stream.closeEntered.getCount() == 0);
        awaitCondition(() -> errors.size() == 1);

        loop.submit(() -> {
            pump.reconfigure(plain, providers(TurnMode.STT, null, newStt));
            return null;
        }).join();
        assertThat(newStt.streams()).isEmpty();

        oldStt.stream.releaseClose.countDown();
        awaitCondition(() -> newStt.streams().size() == 1);
        assertThat(oldStt.stream.closed).isTrue();
        assertThat(errors).hasSize(1);
        awaitCondition(() -> input.activePolls.get() == 1);
        assertThat(input.maxActivePolls.get()).isLessThanOrEqualTo(1);
    }

    private void advance(Duration duration) {
        clock.advance(duration);
        for (int i = 0; i < 4; i++) {
            loop.submit(() -> null).join();
            clock.runDueTasks();
        }
        loop.submit(() -> null).join();
    }

    private static ProviderSet providers(TurnMode mode, Vad vad, Stt stt) {
        return new ProviderSet(
                vad,
                stt,
                null,
                null,
                TurnHandlingOptions.builder().turnMode(mode).build(),
                mode,
                EndpointingOptions.defaults(),
                InterruptionOptions.defaults(),
                SttOptions.defaults(),
                TtsOptions.defaults(),
                null);
    }

    private static TimerScheduler fakeTimers(FakeClock clock) {
        return new TimerScheduler() {
            @Override
            public Cancellable schedule(Duration delay, Runnable action) {
                FakeClock.ScheduledTask task = clock.schedule(delay, action);
                return task::cancel;
            }

            @Override
            public void close() {
            }
        };
    }

    private static void awaitCondition(Condition condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.evaluate() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(condition.evaluate()).isTrue();
    }

    @FunctionalInterface
    private interface Condition {
        boolean evaluate();
    }

    /** STT whose first openStream blocks until released, then reports the late stream close. */
    private static final class BlockingOpenStt implements Stt {
        private final CountDownLatch openEntered = new CountDownLatch(1);
        private final CountDownLatch releaseOpen = new CountDownLatch(1);
        private volatile TrackedSttStream lateStream;

        @Override
        public SttStream openStream(SttOptions options, CancellationToken cancellationToken) {
            openEntered.countDown();
            awaitUninterruptibly(releaseOpen);
            TrackedSttStream stream = new TrackedSttStream();
            lateStream = stream;
            return stream;
        }
    }

    /** Minimal STT stream with an observable close flag. */
    private static final class TrackedSttStream implements SttStream {
        private final AtomicBoolean closed = new AtomicBoolean();
        private final AsyncChannel<SpeechEvent> events = new AsyncChannel<>(1);

        @Override
        public void pushFrame(AudioFrame frame) {
        }

        @Override
        public void flush() {
        }

        @Override
        public void endInput() {
        }

        @Override
        public AsyncStream<SpeechEvent> events() {
            return events;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                events.abort();
            }
        }
    }

    /** STT whose event stream fails immediately and whose close blocks until the test releases it. */
    private static final class FailingCloseStt implements Stt {
        private final FailingCloseStream stream = new FailingCloseStream();

        @Override
        public SttStream openStream(SttOptions options, CancellationToken cancellationToken) {
            return stream;
        }
    }

    /** Stream failing on event read with a controllable close barrier. */
    private static final class FailingCloseStream implements SttStream {
        private final CountDownLatch closeEntered = new CountDownLatch(1);
        private final CountDownLatch releaseClose = new CountDownLatch(1);
        private final AtomicBoolean closed = new AtomicBoolean();
        private final AsyncStream<SpeechEvent> failingEvents = new AsyncStream<>() {
            @Override
            public Optional<SpeechEvent> next() {
                throw new IllegalStateException("stt event failure");
            }

            @Override
            public Optional<SpeechEvent> poll(Duration timeout) {
                throw new IllegalStateException("stt event failure");
            }

            @Override
            public boolean isEnded() {
                return false;
            }

            @Override
            public void close() {
            }
        };

        @Override
        public void pushFrame(AudioFrame frame) {
        }

        @Override
        public void flush() {
        }

        @Override
        public void endInput() {
        }

        @Override
        public AsyncStream<SpeechEvent> events() {
            return failingEvents;
        }

        @Override
        public void close() {
            closed.set(true);
            closeEntered.countDown();
            awaitUninterruptibly(releaseClose);
        }
    }

    /** Input whose frames stream exposes frame-pull counts and concurrent reader bounds. */
    private static final class CountingAudioInput implements AudioInput {
        private final AtomicInteger framesCalls = new AtomicInteger();
        private final AtomicInteger activePolls = new AtomicInteger();
        private final AtomicInteger maxActivePolls = new AtomicInteger();
        private final TrackingFrames frames = new TrackingFrames();

        @Override
        public int sampleRate() {
            return 16_000;
        }

        @Override
        public int numChannels() {
            return 1;
        }

        @Override
        public AsyncStream<AudioFrame> frames() {
            framesCalls.incrementAndGet();
            return frames;
        }

        void emit(AudioFrame frame) {
            frames.emit(frame);
        }

        @Override
        public void close() {
            frames.close();
        }

        /** Bounded single-consumer frame stream with interruptible poll and active-reader tracking. */
        private final class TrackingFrames implements AsyncStream<AudioFrame> {
            private final ReentrantLock lock = new ReentrantLock();
            private final java.util.concurrent.locks.Condition changed = lock.newCondition();
            private AudioFrame next;
            private boolean closed;

            void emit(AudioFrame frame) {
                lock.lock();
                try {
                    next = frame;
                    changed.signalAll();
                } finally {
                    lock.unlock();
                }
            }

            @Override
            public Optional<AudioFrame> next() {
                lock.lock();
                try {
                    while (next == null && !closed) {
                        changed.await();
                    }
                    return takeOrEmpty();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new java.util.concurrent.CancellationException("Interrupted");
                } finally {
                    lock.unlock();
                }
            }

            @Override
            public Optional<AudioFrame> poll(Duration timeout) {
                int active = activePolls.incrementAndGet();
                maxActivePolls.accumulateAndGet(active, Math::max);
                lock.lock();
                try {
                    long remaining = timeout.toNanos();
                    while (next == null && !closed && remaining > 0) {
                        remaining = changed.awaitNanos(remaining);
                    }
                    return takeOrEmpty();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new java.util.concurrent.CancellationException("Interrupted");
                } finally {
                    lock.unlock();
                    activePolls.decrementAndGet();
                }
            }

            private Optional<AudioFrame> takeOrEmpty() {
                if (next == null) {
                    return Optional.empty();
                }
                AudioFrame frame = next;
                next = null;
                return Optional.of(frame);
            }

            @Override
            public boolean isEnded() {
                lock.lock();
                try {
                    return closed && next == null;
                } finally {
                    lock.unlock();
                }
            }

            @Override
            public void close() {
                lock.lock();
                try {
                    closed = true;
                    changed.signalAll();
                } finally {
                    lock.unlock();
                }
            }
        }
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean waiting = true;
        while (waiting) {
            try {
                latch.await();
                waiting = false;
            } catch (InterruptedException interrupted) {
                // The fake provider deliberately ignores task cancellation until released.
            }
        }
    }
}
