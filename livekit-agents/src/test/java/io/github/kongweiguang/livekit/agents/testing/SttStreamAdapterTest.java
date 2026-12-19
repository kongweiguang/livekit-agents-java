/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.audio.PcmRingBuffer;
import io.github.kongweiguang.livekit.agents.internal.model.SttStreamAdapter;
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
import java.util.concurrent.CountDownLatch;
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

    @Test
    void hourLongIdleSilenceBoundsMemoryToPreRollOnly() throws Exception {
        ScriptedVad vad = new ScriptedVad(new FakeClock());
        RecordingBatchStt batch = new RecordingBatchStt();
        // 1 hour of 16kHz silence pushed as 1s chunks (3600 frames = 57,600,000 samples)
        AudioFrame oneSecondSilence = AudioFrame.create(16_000, 1, 16_000);

        try (SttStream stream = Stt.adaptWithVad(batch, vad).openStream(
                SttOptions.defaults(), CancellationToken.none())) {
            ScriptedVad.ScriptedVadStream vadStream = vad.latestStream();
            for (int second = 0; second < 3600; second++) {
                stream.pushFrame(oneSecondSilence);
            }
            awaitCondition(() -> vadStream.frames().size() == 3600);

            // Push 100ms speech after 1h silence -> only 2s pre-roll + 100ms speech retained
            short[] speech = new short[1600];
            for (int i = 0; i < speech.length; i++) {
                speech[i] = 777;
            }
            stream.pushFrame(AudioFrame.fromPcm16(speech, 16_000, 1));
            awaitCondition(() -> vadStream.frames().size() == 3601);

            long totalSamples = 3600L * 16_000L + 1600L;
            vadStream.emit(vadEvent(VadEvent.Type.START_OF_SPEECH, totalSamples, 100));
            vadStream.emit(vadEvent(VadEvent.Type.END_OF_SPEECH, totalSamples, 100));

            RecordingBatchStt.Call call = batch.awaitCall();
            assertThat(call.audio.samplesPerChannel()).isLessThanOrEqualTo(2 * 16_000 + 1600);
            assertThat(call.audio.pcm16()[call.audio.samplesPerChannel() - 1]).isEqualTo((short) 777);
            call.future.complete(new SpeechData("after-silence"));

            stream.endInput();
            awaitCondition(vadStream::inputEnded);
            vadStream.complete();
            drain(stream);
        }
    }

    @Test
    void slowBatchAsrNeverSwallowsNextUtteranceFrames() throws Exception {
        ScriptedVad vad = new ScriptedVad(new FakeClock());
        RecordingBatchStt batch = new RecordingBatchStt();

        try (SttStream stream = Stt.adaptWithVad(batch, vad).openStream(
                SttOptions.defaults(), CancellationToken.none())) {
            ScriptedVad.ScriptedVadStream vadStream = vad.latestStream();

            // Utterance 1: samples [0, 3) with values [1, 2, 3]
            stream.pushFrame(frame(1, 2, 3));
            awaitCondition(() -> vadStream.frames().size() == 1);
            vadStream.emit(vadEvent(VadEvent.Type.START_OF_SPEECH, 3L, 0));
            vadStream.emit(vadEvent(VadEvent.Type.END_OF_SPEECH, 3L, 0));

            RecordingBatchStt.Call first = batch.awaitCall();
            assertThat(first.audio.pcm16()).containsExactly((short) 1, (short) 2, (short) 3);

            // While Utterance 1 ASR is still blocked, forward thread pushes Utterance 2 [4, 5, 6]
            stream.pushFrame(frame(4, 5, 6));
            awaitCondition(() -> vadStream.frames().size() == 2);
            vadStream.emit(vadEvent(VadEvent.Type.START_OF_SPEECH, 6L, 0));
            vadStream.emit(vadEvent(VadEvent.Type.END_OF_SPEECH, 6L, 0));

            // Complete Utterance 1 late; Utterance 2 must still receive strictly [4, 5, 6]
            first.future.complete(new SpeechData("one"));
            RecordingBatchStt.Call second = batch.awaitCall();
            assertThat(second.audio.pcm16()).containsExactly((short) 4, (short) 5, (short) 6);
            second.future.complete(new SpeechData("two"));

            stream.endInput();
            awaitCondition(vadStream::inputEnded);
            vadStream.complete();

            List<SpeechEvent> events = drain(stream);
            assertThat(events)
                    .filteredOn(e -> e.type() == SpeechEvent.Type.FINAL_TRANSCRIPT)
                    .extracting(e -> e.data().text())
                    .containsExactly("one", "two");
        }
    }

    /**
     * P0-03 (B08): blocking batch ASR for utterance A while 4+ seconds of PCM stream for utterance
     * B must never drop or trim B's beginning samples, even when ASR A completes before B's queued
     * START_OF_SPEECH is processed.
     */
    @Test
    void slowBatchAsrNeverDiscardsFourSecondNextUtteranceBeforeQueuedStart() throws Exception {
        ScriptedVad vad = new ScriptedVad(new FakeClock());
        RecordingBatchStt batch = new RecordingBatchStt();
        int fourSeconds = 16_000 * 4;
        short[] bSamples = new short[fourSeconds];
        for (int i = 0; i < fourSeconds; i++) {
            bSamples[i] = (short) ((i % 1000) + 1);
        }

        try (SttStream stream = Stt.adaptWithVad(batch, vad).openStream(
                SttOptions.defaults(), CancellationToken.none())) {
            ScriptedVad.ScriptedVadStream vadStream = vad.latestStream();

            // Utterance A: [0, 3)
            stream.pushFrame(frame(1, 2, 3));
            awaitCondition(() -> vadStream.frames().size() == 1);
            vadStream.emit(vadEvent(VadEvent.Type.START_OF_SPEECH, 3L, 0));
            vadStream.emit(vadEvent(VadEvent.Type.END_OF_SPEECH, 3L, 0));
            RecordingBatchStt.Call callA = batch.awaitCall();
            assertThat(callA.audio.pcm16()).containsExactly((short) 1, (short) 2, (short) 3);

            // While ASR A is blocked, push 4 full seconds of B BEFORE emitting B's START_OF_SPEECH.
            int chunkSize = 1600;
            for (int offset = 0; offset < fourSeconds; offset += chunkSize) {
                short[] chunk = new short[chunkSize];
                System.arraycopy(bSamples, offset, chunk, 0, chunkSize);
                stream.pushFrame(AudioFrame.fromPcm16(chunk, 16_000, 1));
            }
            int expectedFrames = 1 + fourSeconds / chunkSize;
            awaitCondition(() -> vadStream.frames().size() == expectedFrames);

            // Complete ASR A BEFORE B's START_OF_SPEECH arrives (worst-case trim window).
            callA.future.complete(new SpeechData("A"));
            assertThat(next(stream).type()).isEqualTo(SpeechEvent.Type.START_OF_SPEECH);
            assertThat(next(stream).type()).isEqualTo(SpeechEvent.Type.END_OF_SPEECH);
            assertThat(next(stream).data().text()).isEqualTo("A");

            // Now emit B's START and END; all 64,000 samples must be retained intact.
            long totalSamples = 3L + fourSeconds;
            vadStream.emit(vadEvent(VadEvent.Type.START_OF_SPEECH, totalSamples, 4_000));
            vadStream.emit(vadEvent(VadEvent.Type.END_OF_SPEECH, totalSamples, 4_000));
            RecordingBatchStt.Call callB = batch.awaitCall();
            assertThat(callB.audio.samplesPerChannel()).isEqualTo(fourSeconds);
            assertThat(callB.audio.pcm16()).isEqualTo(bSamples);
            callB.future.complete(new SpeechData("B"));

            stream.endInput();
            awaitCondition(vadStream::inputEnded);
            vadStream.complete();

            List<SpeechEvent> rest = drain(stream);
            assertThat(rest)
                    .filteredOn(e -> e.type() == SpeechEvent.Type.FINAL_TRANSCRIPT)
                    .extracting(e -> e.data().text())
                    .containsExactly("B");
        }
    }

    /**
     * P0-03 (B08): decoupled segmentation emits B's boundaries and freezes its 4s segment even
     * while ASR A remains blocked.
     */
    @Test
    void decoupledSegmentationFreezesFourSecondUtteranceBWhileAsrABlocked() throws Exception {
        ScriptedVad vad = new ScriptedVad(new FakeClock());
        RecordingBatchStt batch = new RecordingBatchStt();
        int fourSeconds = 16_000 * 4;
        short[] bSamples = new short[fourSeconds];
        for (int i = 0; i < fourSeconds; i++) {
            bSamples[i] = (short) ((i % 700) + 10);
        }

        try (SttStream stream = Stt.adaptWithVad(batch, vad).openStream(
                SttOptions.defaults(), CancellationToken.none())) {
            ScriptedVad.ScriptedVadStream vadStream = vad.latestStream();

            stream.pushFrame(frame(1, 2, 3));
            awaitCondition(() -> vadStream.frames().size() == 1);
            vadStream.emit(vadEvent(VadEvent.Type.START_OF_SPEECH, 3L, 0));
            vadStream.emit(vadEvent(VadEvent.Type.END_OF_SPEECH, 3L, 0));
            RecordingBatchStt.Call callA = batch.awaitCall();

            int chunkSize = 1600;
            for (int offset = 0; offset < fourSeconds; offset += chunkSize) {
                short[] chunk = new short[chunkSize];
                System.arraycopy(bSamples, offset, chunk, 0, chunkSize);
                stream.pushFrame(AudioFrame.fromPcm16(chunk, 16_000, 1));
            }
            int expectedFrames = 1 + fourSeconds / chunkSize;
            awaitCondition(() -> vadStream.frames().size() == expectedFrames);
            long totalSamples = 3L + fourSeconds;
            vadStream.emit(vadEvent(VadEvent.Type.START_OF_SPEECH, totalSamples, 4_000));
            vadStream.emit(vadEvent(VadEvent.Type.END_OF_SPEECH, totalSamples, 4_000));

            // Push trailing silence (> preRoll) while ASR A is still blocked to prove B is frozen.
            stream.pushFrame(AudioFrame.create(16_000, 1, 16_000 * 3));
            awaitCondition(() -> vadStream.frames().size() == expectedFrames + 1);

            callA.future.complete(new SpeechData("A"));
            RecordingBatchStt.Call callB = batch.awaitCall();
            assertThat(callB.audio.samplesPerChannel()).isEqualTo(fourSeconds);
            assertThat(callB.audio.pcm16()).isEqualTo(bSamples);
            callB.future.complete(new SpeechData("B"));

            stream.endInput();
            awaitCondition(vadStream::inputEnded);
            vadStream.complete();

            List<SpeechEvent> events = drain(stream);
            assertThat(events)
                    .filteredOn(e -> e.type() == SpeechEvent.Type.FINAL_TRANSCRIPT)
                    .extracting(e -> e.data().text())
                    .containsExactly("A", "B");
        }
    }

    @Test
    void blockedVadPushDoesNotDeadlockRecognitionLock() throws Exception {
        CountDownLatch pushEntered = new CountDownLatch(1);
        CountDownLatch releasePush = new CountDownLatch(1);
        ScriptedVad backing = new ScriptedVad(new FakeClock());
        Vad blockingOnSecondPush = new Vad() {
            private int pushCount;

            @Override
            public VadStream openStream(CancellationToken cancellationToken) {
                ScriptedVad.ScriptedVadStream delegate = backing.openStream(cancellationToken);
                return new VadStream() {
                    @Override
                    public void pushFrame(AudioFrame frame) {
                        delegate.pushFrame(frame);
                        if (++pushCount == 2) {
                            pushEntered.countDown();
                            try {
                                releasePush.await(2, TimeUnit.SECONDS);
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                            }
                        }
                    }

                    @Override
                    public void flush() {
                        delegate.flush();
                    }

                    @Override
                    public void endInput() {
                        delegate.endInput();
                    }

                    @Override
                    public AsyncStream<VadEvent> events() {
                        return delegate.events();
                    }

                    @Override
                    public void close() {
                        delegate.close();
                    }
                };
            }
        };
        RecordingBatchStt batch = new RecordingBatchStt();

        try (SttStream stream = Stt.adaptWithVad(batch, blockingOnSecondPush).openStream(
                SttOptions.defaults(), CancellationToken.none())) {
            ScriptedVad.ScriptedVadStream vadStream = backing.latestStream();
            stream.pushFrame(frame(10, 20));
            awaitCondition(() -> vadStream.frames().size() == 1);

            // Second frame blocks inside vadStream.pushFrame; audioLock must NOT be held across it
            stream.pushFrame(frame(30, 40));
            assertThat(pushEntered.await(1, TimeUnit.SECONDS)).isTrue();

            vadStream.emit(vadEvent(VadEvent.Type.START_OF_SPEECH, 2L, 0));
            vadStream.emit(vadEvent(VadEvent.Type.END_OF_SPEECH, 2L, 0));

            RecordingBatchStt.Call call = batch.awaitCall();
            assertThat(call.audio.pcm16()).containsExactly((short) 10, (short) 20);
            call.future.complete(new SpeechData("non-blocking"));

            releasePush.countDown();
            stream.endInput();
            awaitCondition(vadStream::inputEnded);
            vadStream.complete();
            drain(stream);
        }
    }

    @Test
    void endInputClosesActiveUtteranceWithoutEndOfSpeechEvent() throws Exception {
        ScriptedVad vad = new ScriptedVad(new FakeClock());
        RecordingBatchStt batch = new RecordingBatchStt();

        try (SttStream stream = Stt.adaptWithVad(batch, vad).openStream(
                SttOptions.defaults(), CancellationToken.none())) {
            ScriptedVad.ScriptedVadStream vadStream = vad.latestStream();
            stream.pushFrame(frame(7, 8, 9));
            awaitCondition(() -> vadStream.frames().size() == 1);
            vadStream.emit(vadEvent(VadEvent.Type.START_OF_SPEECH, 3L, 0));

            stream.endInput();
            awaitCondition(vadStream::inputEnded);
            vadStream.complete();

            RecordingBatchStt.Call call = batch.awaitCall();
            assertThat(call.audio.pcm16()).containsExactly((short) 7, (short) 8, (short) 9);
            call.future.complete(new SpeechData("eof-tail"));

            List<SpeechEvent> events = drain(stream);
            assertThat(events).extracting(SpeechEvent::type)
                    .containsExactly(
                            SpeechEvent.Type.START_OF_SPEECH,
                            SpeechEvent.Type.END_OF_SPEECH,
                            SpeechEvent.Type.FINAL_TRANSCRIPT);
        }
    }

    @Test
    void sharedVadModeReusesUpstreamVadEventsWithoutOpeningPrivateVadStream() throws Exception {
        ScriptedVad vad = new ScriptedVad(new FakeClock());
        RecordingBatchStt batch = new RecordingBatchStt();
        SttStreamAdapter adapter = new SttStreamAdapter(batch, vad);

        try (SttStreamAdapter.SharedVadStream stream = adapter.openSharedStream(
                SttOptions.defaults(), CancellationToken.none())) {
            assertThat(vad.streams()).isEmpty();
            stream.pushFrame(frame(11, 12, 13));
            stream.onVadEvent(vadEvent(VadEvent.Type.START_OF_SPEECH, 3L, 0));
            stream.onVadEvent(vadEvent(VadEvent.Type.END_OF_SPEECH, 3L, 0));

            RecordingBatchStt.Call call = batch.awaitCall();
            assertThat(call.audio.pcm16()).containsExactly((short) 11, (short) 12, (short) 13);
            call.future.complete(new SpeechData("shared"));

            stream.endInput();
            stream.completeVadEvents();
            List<SpeechEvent> events = drain(stream);
            assertThat(events)
                    .filteredOn(e -> e.type() == SpeechEvent.Type.FINAL_TRANSCRIPT)
                    .extracting(e -> e.data().text())
                    .containsExactly("shared");
            assertThat(events)
                    .filteredOn(e -> e.type() == SpeechEvent.Type.FINAL_TRANSCRIPT)
                    .extracting(SpeechEvent::audioEndSample)
                    .containsExactly(3L);
            assertThat(vad.streams()).isEmpty();
        }
    }

    /** P0-B / P0-C: replacement shared-VAD stream retains non-zero origin and stamps endSample. */
    @Test
    void sharedVadStreamWithNonZeroInitialSampleIndexPreservesUtteranceAndEndSample()
            throws Exception {
        PcmRingBuffer ring = new PcmRingBuffer(16_000, 16_000, 480_000L);
        assertThat(ring.oldestSampleIndex()).isEqualTo(480_000L);
        assertThat(ring.nextSampleIndex()).isEqualTo(480_000L);
        ring.append(AudioFrame.create(16_000, 1, 160));
        ring.clear();
        assertThat(ring.oldestSampleIndex()).isEqualTo(480_160L);
        assertThat(ring.nextSampleIndex()).isEqualTo(480_160L);

        ScriptedVad vad = new ScriptedVad(new FakeClock());
        RecordingBatchStt batch = new RecordingBatchStt();
        SttStreamAdapter adapter = new SttStreamAdapter(batch, vad);
        long initialSample = 30L * 16_000L; // 30s handoff origin = 480,000 samples
        short[] speech = new short[16_000];
        for (int i = 0; i < speech.length; i++) {
            speech[i] = (short) ((i % 500) + 1);
        }

        try (SttStreamAdapter.SharedVadStream stream = adapter.openSharedStream(
                SttOptions.defaults(), CancellationToken.none(), initialSample)) {
            stream.pushFrame(AudioFrame.fromPcm16(speech, 16_000, 1));
            long endSample = initialSample + speech.length; // 496,000
            stream.onVadEvent(vadEvent(VadEvent.Type.START_OF_SPEECH, endSample, 1_000));
            stream.onVadEvent(vadEvent(VadEvent.Type.END_OF_SPEECH, endSample, 1_000));

            RecordingBatchStt.Call call = batch.awaitCall();
            assertThat(call.audio.samplesPerChannel()).isEqualTo(speech.length);
            assertThat(call.audio.pcm16()).isEqualTo(speech);
            call.future.complete(new SpeechData("handoff-ok", 0.9));

            stream.endInput();
            stream.completeVadEvents();
            List<SpeechEvent> events = drain(stream);
            assertThat(events)
                    .filteredOn(e -> e.type() == SpeechEvent.Type.FINAL_TRANSCRIPT)
                    .singleElement()
                    .satisfies(event -> {
                        assertThat(event.data().text()).isEqualTo("handoff-ok");
                        assertThat(event.audioEndSample()).isEqualTo(endSample);
                    });
        }
    }

    /**
     * P1-D: when ASR A finishes and more PCM arrives before utterance B's START is consumed, the
     * segmentation watermark must protect B's full audio from idle trimming.
     */
    @Test
    void segmentationWatermarkPreservesUtteranceBAfterAsrAFinishesAndMorePcmArrives()
            throws Exception {
        ScriptedVad vad = new ScriptedVad(new FakeClock());
        RecordingBatchStt batch = new RecordingBatchStt();
        SttStreamAdapter adapter = new SttStreamAdapter(batch, vad);
        int sixSeconds = 16_000 * 6;
        short[] bSamples = new short[sixSeconds];
        for (int i = 0; i < sixSeconds; i++) {
            bSamples[i] = (short) ((i % 900) + 1);
        }

        try (SttStreamAdapter.SharedVadStream stream = adapter.openSharedStream(
                SttOptions.defaults(), CancellationToken.none())) {
            // Utterance A: [0, 3)
            stream.pushFrame(frame(1, 2, 3));
            stream.onVadEvent(vadEvent(VadEvent.Type.START_OF_SPEECH, 3L, 0));
            stream.onVadEvent(vadEvent(VadEvent.Type.END_OF_SPEECH, 3L, 0));
            RecordingBatchStt.Call callA = batch.awaitCall();
            assertThat(callA.audio.pcm16()).containsExactly((short) 1, (short) 2, (short) 3);

            // Push first 3s of B while ASR A is blocked.
            int chunkSize = 1600;
            int half = 16_000 * 3;
            for (int offset = 0; offset < half; offset += chunkSize) {
                short[] chunk = new short[chunkSize];
                System.arraycopy(bSamples, offset, chunk, 0, chunkSize);
                stream.pushFrame(AudioFrame.fromPcm16(chunk, 16_000, 1));
            }

            // Finish ASR A and wait until A's FINAL_TRANSCRIPT is emitted (activeSegmentCount == 0).
            callA.future.complete(new SpeechData("A"));
            assertThat(next(stream).type()).isEqualTo(SpeechEvent.Type.START_OF_SPEECH);
            assertThat(next(stream).type()).isEqualTo(SpeechEvent.Type.END_OF_SPEECH);
            SpeechEvent finalA = next(stream);
            assertThat(finalA.data().text()).isEqualTo("A");
            assertThat(finalA.audioEndSample()).isEqualTo(3L);

            // Push remaining 3s of B (> preRoll) BEFORE B's START_OF_SPEECH is delivered.
            for (int offset = half; offset < sixSeconds; offset += chunkSize) {
                short[] chunk = new short[chunkSize];
                System.arraycopy(bSamples, offset, chunk, 0, chunkSize);
                stream.pushFrame(AudioFrame.fromPcm16(chunk, 16_000, 1));
            }

            long totalSamples = 3L + sixSeconds;
            stream.onVadEvent(vadEvent(VadEvent.Type.START_OF_SPEECH, totalSamples, 6_000));
            stream.onVadEvent(vadEvent(VadEvent.Type.END_OF_SPEECH, totalSamples, 6_000));
            RecordingBatchStt.Call callB = batch.awaitCall();
            assertThat(callB.audio.samplesPerChannel()).isEqualTo(sixSeconds);
            assertThat(callB.audio.pcm16()).isEqualTo(bSamples);
            callB.future.complete(new SpeechData("B"));

            stream.endInput();
            stream.completeVadEvents();
            List<SpeechEvent> rest = drain(stream);
            assertThat(rest)
                    .filteredOn(e -> e.type() == SpeechEvent.Type.FINAL_TRANSCRIPT)
                    .singleElement()
                    .satisfies(event -> {
                        assertThat(event.data().text()).isEqualTo("B");
                        assertThat(event.audioEndSample()).isEqualTo(totalSamples);
                    });
        }
    }

    private static VadEvent vadEvent(VadEvent.Type type, long sampleIndex, long speechMillis) {
        return new VadEvent(
                type,
                sampleIndex,
                Duration.ZERO,
                1.0,
                type != VadEvent.Type.END_OF_SPEECH,
                Duration.ofMillis(speechMillis),
                Duration.ZERO,
                Duration.ofMillis(speechMillis),
                Duration.ZERO,
                Duration.ZERO);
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
