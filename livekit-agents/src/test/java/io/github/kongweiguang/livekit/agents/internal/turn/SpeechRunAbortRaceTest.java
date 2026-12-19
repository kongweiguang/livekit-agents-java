/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Deterministic races between abort/close and late provider stream publication. */
@Timeout(10)
class SpeechRunAbortRaceTest {
    private TaskGroup tasks;
    private List<Throwable> errors;

    @BeforeEach
    void setUp() {
        tasks = new TaskGroup("speech-run-abort-race");
        errors = new CopyOnWriteArrayList<>();
    }

    @AfterEach
    void tearDown() {
        tasks.closeAndAwait(Duration.ofSeconds(1));
    }

    @Test
    void abortWhileTtsOpenStreamInFlightClosesLateStreamWithoutWorkers() throws Exception {
        BlockingTts tts = new BlockingTts();
        SpeechRun run = newRun(Agent.builder().tts(tts).build(), "tts");
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread speech = Thread.ofVirtual().start(() -> {
            try {
                run.say();
            } catch (Throwable thrown) {
                failure.set(thrown);
            }
        });
        assertThat(tts.openEntered.await(1, TimeUnit.SECONDS)).isTrue();

        run.abort();
        run.close();
        tts.releaseOpen.countDown();
        speech.join(3_000);

        assertThat(speech.isAlive()).isFalse();
        assertThat(failure.get()).isInstanceOf(java.util.concurrent.CancellationException.class);
        assertThat(tts.lateStream).isNotNull();
        assertThat(tts.lateStream.closed).isTrue();
        assertThat(errors).isEmpty();
    }

    @Test
    void closeWhileTtsOpenStreamInFlightClosesLateStreamWithoutHanging() throws Exception {
        BlockingTts tts = new BlockingTts();
        SpeechRun run = newRun(Agent.builder().tts(tts).build(), "close-tts");
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread speech = Thread.ofVirtual().start(() -> {
            try {
                run.say();
            } catch (Throwable thrown) {
                failure.set(thrown);
            }
        });
        assertThat(tts.openEntered.await(1, TimeUnit.SECONDS)).isTrue();

        run.close();
        tts.releaseOpen.countDown();
        speech.join(3_000);

        assertThat(speech.isAlive()).isFalse();
        assertThat(failure.get()).isInstanceOf(java.util.concurrent.CancellationException.class);
        assertThat(tts.lateStream).isNotNull();
        assertThat(tts.lateStream.closed).isTrue();
        assertThat(errors).isEmpty();
    }

    @Test
    void abortWhileLlmOpenStreamInFlightClosesLateStreamWithoutHangingClose() throws Exception {
        BlockingLlm llm = new BlockingLlm();
        SpeechRun run = newRun(Agent.builder().llm(llm).build(), "llm");
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread speech = Thread.ofVirtual().start(() -> {
            try {
                run.generateReply();
            } catch (Throwable thrown) {
                failure.set(thrown);
            }
        });
        assertThat(llm.openEntered.await(1, TimeUnit.SECONDS)).isTrue();

        run.abort();
        run.close();
        llm.releaseOpen.countDown();
        speech.join(3_000);

        assertThat(speech.isAlive()).isFalse();
        assertThat(failure.get()).isInstanceOf(java.util.concurrent.CancellationException.class);
        assertThat(llm.lateStream).isNotNull();
        assertThat(llm.lateStream.closed).isTrue();
        assertThat(errors).isEmpty();
    }

    private SpeechRun newRun(Agent agent, String text) {
        SessionOptions options = SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .stt(agent.stt().orElse(null))
                .llm(agent.llm().orElse(null))
                .tts(agent.tts().orElse(null))
                .build();
        SpeechRun.Environment environment = new SpeechRun.Environment(
                options,
                tasks,
                new MinimalAudioOutput(),
                null,
                (handle, request, token, state) -> true,
                errors::add);
        DefaultSpeechHandle handle = new DefaultSpeechHandle("run-" + text, 0, true);
        assertThat(handle.accept()).isTrue();
        assertThat(handle.authorize()).isTrue();
        assertThat(handle.markRunning()).isTrue();
        SpeechRequest request = new SpeechRequest(text, 0, true);
        return new SpeechRun(
                environment, handle, request, CancellationToken.none(),
                agent, ChatContext.empty());
    }

    /** TTS whose openStream returns only after the test releases its latch. */
    private static final class BlockingTts implements Tts {
        private final CountDownLatch openEntered = new CountDownLatch(1);
        private final CountDownLatch releaseOpen = new CountDownLatch(1);
        private volatile TrackedTtsStream lateStream;

        @Override
        public TtsStream openStream(TtsOptions options, CancellationToken cancellationToken) {
            openEntered.countDown();
            awaitUninterruptibly(releaseOpen);
            TrackedTtsStream stream = new TrackedTtsStream();
            lateStream = stream;
            return stream;
        }

        @Override
        public int sampleRate() {
            return 24_000;
        }

        @Override
        public int numChannels() {
            return 1;
        }
    }

    /** Minimal TTS stream with observable close state and an empty event stream. */
    private static final class TrackedTtsStream implements Tts.TtsStream {
        private final AtomicBoolean closed = new AtomicBoolean();
        private final AsyncChannel<Tts.TtsEvent> events = new AsyncChannel<>(1);

        @Override
        public void pushText(String text) {
        }

        @Override
        public void flush() {
        }

        @Override
        public void endInput() {
        }

        @Override
        public AsyncStream<Tts.TtsEvent> events() {
            return events;
        }

        @Override
        public void close() {
            if (closed.compareAndSet(false, true)) {
                events.abort();
            }
        }
    }

    /** LLM whose chat stream returns only after the test releases its latch. */
    private static final class BlockingLlm implements Llm {
        private final CountDownLatch openEntered = new CountDownLatch(1);
        private final CountDownLatch releaseOpen = new CountDownLatch(1);
        private volatile TrackedLlmStream lateStream;

        @Override
        public AsyncStream<LlmChunk> chat(
                LlmRequest request, CancellationToken cancellationToken) {
            openEntered.countDown();
            awaitUninterruptibly(releaseOpen);
            TrackedLlmStream stream = new TrackedLlmStream();
            lateStream = stream;
            return stream;
        }
    }

    /** Minimal LLM stream with observable close state and no chunks. */
    private static final class TrackedLlmStream implements AsyncStream<LlmChunk> {
        private final AtomicBoolean closed = new AtomicBoolean();

        @Override
        public Optional<LlmChunk> next() {
            return Optional.empty();
        }

        @Override
        public Optional<LlmChunk> poll(Duration timeout) {
            return Optional.empty();
        }

        @Override
        public boolean isEnded() {
            return true;
        }

        @Override
        public void close() {
            closed.set(true);
        }
    }

    /** Headless audio output that satisfies ttsEnabled without adding a playhead barrier. */
    private static final class MinimalAudioOutput implements AudioOutput {
        @Override
        public int sampleRate() {
            return 24_000;
        }

        @Override
        public int numChannels() {
            return 1;
        }

        @Override
        public CompletableFuture<Void> captureFrame(AudioFrame frame) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> clearQueue() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
            return CompletableFuture.completedFuture(
                    new PlaybackFinishedEvent(0, Duration.ZERO, false));
        }

        @Override
        public boolean supportsPlayheadReporting() {
            return false;
        }

        @Override
        public void close() {
        }
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean waiting = true;
        while (waiting) {
            try {
                latch.await();
                waiting = false;
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
        }
    }
}
