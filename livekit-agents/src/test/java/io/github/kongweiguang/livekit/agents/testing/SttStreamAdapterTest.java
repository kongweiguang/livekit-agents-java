/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechData;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Stt.SttStream;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadStream;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class SttStreamAdapterTest {

    @Test
    void multipleTurnsCombineOnlyTheirOwnFramesAndPreserveEventOrder() throws Exception {
        FakeClock clock = new FakeClock();
        ScriptedVad vad = new ScriptedVad(clock);
        RecordingBatchStt batch = new RecordingBatchStt();
        SttOptions options = new SttOptions("en", false);

        try (SttStream stream = Stt.adaptWithVad(batch, vad).openStream(
                options, CancellationToken.none())) {
            ScriptedVad.ScriptedVadStream vadStream = vad.latestStream();
            stream.pushFrame(frame(1));
            stream.pushFrame(frame(2, 3));
            awaitCondition(() -> vadStream.frames().size() == 2);
            vadStream.emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
            vadStream.emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));

            RecordingBatchStt.Call first = batch.awaitCall();
            assertThat(first.audio.pcm16())
                    .containsExactly((short) 1, (short) 2, (short) 3);
            assertThat(first.options).isSameAs(options);
            assertThat(first.worker.isVirtual()).isTrue();
            first.future.complete(new SpeechData("first", 0.75));

            stream.pushFrame(frame(4, 5));
            awaitCondition(() -> vadStream.frames().size() == 3);
            vadStream.emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
            vadStream.emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));

            RecordingBatchStt.Call second = batch.awaitCall();
            assertThat(second.audio.pcm16()).containsExactly((short) 4, (short) 5);
            second.future.complete(new SpeechData("second", 0.5));

            stream.endInput();
            awaitCondition(vadStream::inputEnded);
            vadStream.complete();

            List<SpeechEvent> events = drain(stream);
            assertThat(events).extracting(SpeechEvent::type)
                    .containsExactly(
                            SpeechEvent.Type.START_OF_SPEECH,
                            SpeechEvent.Type.END_OF_SPEECH,
                            SpeechEvent.Type.FINAL_TRANSCRIPT,
                            SpeechEvent.Type.START_OF_SPEECH,
                            SpeechEvent.Type.END_OF_SPEECH,
                            SpeechEvent.Type.FINAL_TRANSCRIPT);
            assertThat(events)
                    .filteredOn(event -> event.type() == SpeechEvent.Type.FINAL_TRANSCRIPT)
                    .extracting(event -> event.data().text())
                    .containsExactly("first", "second");
        }
    }

    @Test
    void blankTranscriptIsSkippedButSpeechBoundariesRemain() throws Exception {
        ScriptedVad vad = new ScriptedVad(new FakeClock());
        RecordingBatchStt batch = new RecordingBatchStt();

        try (SttStream stream = Stt.adaptWithVad(batch, vad).openStream(
                SttOptions.defaults(), CancellationToken.none())) {
            ScriptedVad.ScriptedVadStream vadStream = vad.latestStream();
            stream.pushFrame(frame(8));
            awaitCondition(() -> vadStream.frames().size() == 1);
            vadStream.emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
            vadStream.emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
            RecordingBatchStt.Call call = batch.awaitCall();
            call.future.complete(new SpeechData(" \t", 0.25));

            stream.endInput();
            awaitCondition(vadStream::inputEnded);
            vadStream.complete();

            List<SpeechEvent> events = drain(stream);
            assertThat(events).extracting(SpeechEvent::type)
                    .containsExactly(
                            SpeechEvent.Type.START_OF_SPEECH, SpeechEvent.Type.END_OF_SPEECH);
            assertThat(events).allMatch(event -> event.data().text().isEmpty());
        }
    }

    @Test
    void flushAndEndInputAreForwardedInOrder() throws Exception {
        ScriptedVad vad = new ScriptedVad(new FakeClock());
        RecordingBatchStt batch = new RecordingBatchStt();

        try (SttStream stream = Stt.adaptWithVad(batch, vad).openStream(
                SttOptions.defaults(), CancellationToken.none())) {
            ScriptedVad.ScriptedVadStream vadStream = vad.latestStream();
            stream.pushFrame(frame(1));
            stream.flush();
            awaitCondition(() -> vadStream.frames().size() == 1 && vadStream.flushCount() == 1);

            stream.endInput();
            awaitCondition(vadStream::inputEnded);
            vadStream.complete();

            assertThat(stream.events().next()).isEmpty();
            assertThat(stream.events().isEnded()).isTrue();
            assertThat(batch.calls).isEmpty();
            assertThat(vadStream.frames()).hasSize(1);
        }
    }

    @Test
    void batchFailurePropagatesAfterAcceptedBoundaryEvents() throws Exception {
        ScriptedVad vad = new ScriptedVad(new FakeClock());
        RecordingBatchStt batch = new RecordingBatchStt();
        IllegalStateException failure = new IllegalStateException("recognition failed");

        try (SttStream stream = Stt.adaptWithVad(batch, vad).openStream(
                SttOptions.defaults(), CancellationToken.none())) {
            ScriptedVad.ScriptedVadStream vadStream = vad.latestStream();
            stream.pushFrame(frame(1));
            awaitCondition(() -> vadStream.frames().size() == 1);
            vadStream.emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
            vadStream.emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
            RecordingBatchStt.Call call = batch.awaitCall();

            call.future.completeExceptionally(failure);

            assertThat(next(stream).type()).isEqualTo(SpeechEvent.Type.START_OF_SPEECH);
            assertThat(next(stream).type()).isEqualTo(SpeechEvent.Type.END_OF_SPEECH);
            assertThatThrownBy(() -> stream.events().next())
                    .isInstanceOf(CompletionException.class)
                    .hasRootCause(failure);
        }
    }

    @Test
    void cancellationInterruptsBlockedBatchWaitAndJoinsEveryOwnedThread() throws Exception {
        ThreadRecordingVad vad = new ThreadRecordingVad();
        RecordingBatchStt batch = new RecordingBatchStt();
        CancellationToken.Source parent = CancellationToken.source();

        try (SttStream stream = Stt.adaptWithVad(batch, vad).openStream(
                SttOptions.defaults(), parent.token())) {
            ScriptedVad.ScriptedVadStream vadStream = vad.latestStream();
            stream.pushFrame(frame(1));
            awaitCondition(() -> vadStream.frames().size() == 1);
            vadStream.emit(new VadEvent(VadEvent.Type.START_OF_SPEECH));
            vadStream.emit(new VadEvent(VadEvent.Type.END_OF_SPEECH));
            RecordingBatchStt.Call call = batch.awaitCall();
            List<Thread> workers = List.of(vad.forwardWorker, call.worker);
            assertThat(workers).allMatch(thread -> thread.getName().startsWith("stt-stream-adapter-"));
            assertThat(next(stream).type()).isEqualTo(SpeechEvent.Type.START_OF_SPEECH);
            assertThat(next(stream).type()).isEqualTo(SpeechEvent.Type.END_OF_SPEECH);

            parent.cancel();

            assertThat(call.token.isCancelled()).isTrue();
            assertThat(call.future.isCancelled()).isTrue();
            for (Thread worker : workers) {
                worker.join(Duration.ofSeconds(1));
                assertThat(worker.isAlive()).as("worker %s leaked", worker.getName()).isFalse();
            }
            assertThatThrownBy(() -> stream.events().next())
                    .isInstanceOf(java.util.concurrent.CancellationException.class);
            assertThatThrownBy(() -> stream.pushFrame(frame(2)))
                    .isInstanceOf(java.util.concurrent.CancellationException.class);
        }
    }

    private static AudioFrame frame(int... samples) {
        short[] pcm = new short[samples.length];
        for (int index = 0; index < samples.length; index++) {
            pcm[index] = (short) samples[index];
        }
        return AudioFrame.fromPcm16(pcm, 16_000, 1);
    }

    private static SpeechEvent next(SttStream stream) {
        Optional<SpeechEvent> next = stream.events().poll(Duration.ofSeconds(1));
        assertThat(next).as("timed out waiting for STT event").isPresent();
        return next.get();
    }

    private static List<SpeechEvent> drain(SttStream stream) {
        List<SpeechEvent> result = new ArrayList<>();
        while (true) {
            Optional<SpeechEvent> next = stream.events().poll(Duration.ofSeconds(1));
            if (next.isPresent()) {
                result.add(next.get());
                continue;
            }
            assertThat(stream.events().isEnded()).as("STT stream did not reach EOS").isTrue();
            return result;
        }
    }

    /** Spin/timeout is only a failure detector for scripted handoffs; no timing sleeps are used. */
    private static void awaitCondition(BooleanSupplier condition) {
        long deadline = System.nanoTime() + Duration.ofSeconds(1).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("Condition was not met within one second");
            }
            Thread.onSpinWait();
        }
    }

    /** Delegates scripting to ScriptedVad while capturing the exact input-forwarding worker. */
    private static final class ThreadRecordingVad implements Vad {
        private final ScriptedVad delegate = new ScriptedVad(new FakeClock());
        private volatile Thread forwardWorker;

        @Override
        public VadStream openStream(CancellationToken cancellationToken) {
            VadStream stream = delegate.openStream(cancellationToken);
            return new VadStream() {
                @Override
                public void pushFrame(AudioFrame frame) {
                    forwardWorker = Thread.currentThread();
                    stream.pushFrame(frame);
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
        }

        private ScriptedVad.ScriptedVadStream latestStream() {
            return delegate.latestStream();
        }
    }

    private static final class RecordingBatchStt implements Stt.BatchStt {
        private final LinkedBlockingQueue<Call> calls = new LinkedBlockingQueue<>();

        @Override
        public CompletableFuture<SpeechData> transcribe(
                AudioFrame audio, SttOptions options, CancellationToken cancellationToken) {
            Call call = new Call(audio, options, cancellationToken, Thread.currentThread());
            calls.add(call);
            return call.future;
        }

        private Call awaitCall() throws InterruptedException {
            Call call = calls.poll(1, TimeUnit.SECONDS);
            assertThat(call).as("timed out waiting for batch STT call").isNotNull();
            return call;
        }

        private static final class Call {
            private final AudioFrame audio;
            private final SttOptions options;
            private final CancellationToken token;
            private final Thread worker;
            private final CompletableFuture<SpeechData> future = new CompletableFuture<>();

            private Call(
                    AudioFrame audio,
                    SttOptions options,
                    CancellationToken token,
                    Thread worker) {
                this.audio = audio;
                this.options = options;
                this.token = token;
                this.worker = worker;
            }
        }
    }
}
