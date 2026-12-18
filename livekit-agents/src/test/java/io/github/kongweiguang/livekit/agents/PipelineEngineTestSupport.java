/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SttStream;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsStream;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadStream;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/** Shared deterministic fixtures for pipeline tests; no production type depends on this class. */
final class PipelineEngineTestSupport {
    private PipelineEngineTestSupport() {
    }

    static AgentSession session(
            SessionOptions options, FakeClock clock, List<AgentSession> sessions) {
        AgentSession session = new AgentSession(options, fakeTimers(clock));
        sessions.add(session);
        return session;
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

    static Agent.TtsNode observeTts(CountDownLatch opened, CountDownLatch pushed) {
        return (delegate, options, token) -> {
            TtsStream stream = delegate.openStream(options, token);
            opened.countDown();
            return new TtsStream() {
                @Override
                public void pushText(String text) {
                    stream.pushText(text);
                    pushed.countDown();
                }

                @Override
                public void flush() {
                    stream.flush();
                }

                @Override
                public void endInput() {
                    stream.endInput();
                }

                @Override
                public AsyncStream<Tts.TtsEvent> events() {
                    return stream.events();
                }

                @Override
                public void close() {
                    stream.close();
                }
            };
        };
    }

    static Agent.SttNode observeStt(CountDownLatch opened, CountDownLatch pushed) {
        return (delegate, options, token) -> {
            SttStream stream = delegate.openStream(options, token);
            opened.countDown();
            return new SttStream() {
                @Override
                public void pushFrame(AudioFrame frame) {
                    stream.pushFrame(frame);
                    pushed.countDown();
                }

                @Override
                public void flush() {
                    stream.flush();
                }

                @Override
                public void endInput() {
                    stream.endInput();
                }

                @Override
                public AsyncStream<Stt.SpeechEvent> events() {
                    return stream.events();
                }

                @Override
                public void close() {
                    stream.close();
                }
            };
        };
    }

    static Vad observeVad(Vad delegate, CountDownLatch opened, CountDownLatch pushed) {
        return token -> {
            VadStream stream = delegate.openStream(token);
            opened.countDown();
            return new VadStream() {
                @Override
                public void pushFrame(AudioFrame frame) {
                    stream.pushFrame(frame);
                    pushed.countDown();
                }

                @Override
                public void flush() {
                    stream.flush();
                }

                @Override
                public void endInput() {
                    stream.endInput();
                }

                @Override
                public AsyncStream<VadEvent> events() {
                    return stream.events();
                }

                @Override
                public void close() {
                    stream.close();
                }
            };
        };
    }

    static AudioFrame audioFrame() {
        return AudioFrame.fromPcm16(new short[240], 24_000, 1);
    }

    static List<ChatMessage> messages(AgentSession session) {
        return session.chatContext().items().stream().map(ChatMessage.class::cast).toList();
    }

    static void await(CountDownLatch latch) throws InterruptedException {
        assertThatLatch(latch.await(3, TimeUnit.SECONDS));
    }

    static void await(BooleanCondition condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThatLatch(condition.getAsBoolean());
    }

    private static void assertThatLatch(boolean value) {
        if (!value) {
            throw new AssertionError("Timed out waiting for deterministic condition");
        }
    }

    @FunctionalInterface
    interface BooleanCondition {
        boolean getAsBoolean();
    }

    record Transcription(String text, boolean finalTranscript) {
    }

    static final class EventRecorder implements Consumer<SessionEvent> {
        final List<SessionEvent> all = new CopyOnWriteArrayList<>();
        private final LinkedBlockingQueue<SessionEvent> delivery = new LinkedBlockingQueue<>();

        @Override
        public void accept(SessionEvent event) {
            all.add(event);
            delivery.add(event);
        }

        <T extends SessionEvent> T await(Class<T> type) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (System.nanoTime() < deadline) {
                SessionEvent event = delivery.poll(
                        Math.max(1, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
                if (type.isInstance(event)) {
                    return type.cast(event);
                }
            }
            throw new AssertionError("Timed out waiting for " + type.getSimpleName());
        }

        SessionEvent.UserInputTranscribed awaitFinalTranscript() throws InterruptedException {
            while (true) {
                SessionEvent.UserInputTranscribed event =
                        await(SessionEvent.UserInputTranscribed.class);
                if (event.finalTranscript()) {
                    return event;
                }
            }
        }
    }

    static class ImmediateTextOutput implements TextOutput {
        final List<String> texts = new CopyOnWriteArrayList<>();
        final List<Transcription> transcriptions = new CopyOnWriteArrayList<>();
        final AtomicInteger flushCount = new AtomicInteger();

        @Override
        public CompletableFuture<Void> sendText(String text) {
            texts.add(text);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
            transcriptions.add(new Transcription(text, finalTranscript));
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> flush() {
            flushCount.incrementAndGet();
            return sendTranscription("", true);
        }

        @Override
        public void close() {
        }
    }

    static final class ImmediateAudioOutput implements AudioOutput {
        final List<AudioFrame> frames = new CopyOnWriteArrayList<>();
        final AtomicInteger flushCount = new AtomicInteger();
        final AtomicInteger clearCount = new AtomicInteger();
        private long samples;

        @Override
        public int sampleRate() {
            return 24_000;
        }

        /** This Phase 3 immediate fake intentionally retains direct-text behavior. */
        @Override
        public boolean supportsPlayheadReporting() {
            return false;
        }

        @Override
        public int numChannels() {
            return 1;
        }

        @Override
        public CompletableFuture<Void> captureFrame(AudioFrame frame) {
            frames.add(frame);
            samples += frame.samplesPerChannel();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> flush() {
            flushCount.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> clearQueue() {
            clearCount.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
            return CompletableFuture.completedFuture(new PlaybackFinishedEvent(
                    samples, Duration.ofNanos(samples * 1_000_000_000L / 24_000), false));
        }

        @Override
        public void close() {
        }
    }
}
