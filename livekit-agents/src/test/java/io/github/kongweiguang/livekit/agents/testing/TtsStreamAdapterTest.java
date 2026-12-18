/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.SentenceTokenizer;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.SynthesizedAudio;
import io.github.kongweiguang.livekit.agents.model.Tts.TimedText;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsEvent;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsStream;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class TtsStreamAdapterTest {

    @Test
    void streamingDeltasPreserveAudioOrderAndCumulativeTimedTextOffsets() {
        RecordingBatchTts batch = RecordingBatchTts.auto(text -> switch (text) {
            case "First sentence." -> frame(24_000, 1, 240, (short) 1);
            case "Second sentence!" -> frame(24_000, 1, 480, (short) 2);
            case "Tail" -> frame(24_000, 1, 120, (short) 3);
            default -> throw new AssertionError("Unexpected sentence: " + text);
        });

        try (TtsStream stream = Tts.adaptWithTokenizer(
                        batch, SentenceTokenizer.defaultTokenizer(1))
                .openStream(TtsOptions.defaults(), CancellationToken.none())) {
            stream.pushText("First ");
            stream.pushText("sentence. Sec");
            stream.pushText("ond sentence! Tail");
            stream.flush();
            stream.endInput();

            List<TtsEvent> events = drain(stream);
            assertThat(batch.calls()).extracting(call -> call.text)
                    .containsExactly("First sentence.", "Second sentence!", "Tail");
            assertThat(events).hasSize(6);
            assertSegment(events, 0, "First sentence.", 0, 10, 240, (short) 1);
            assertSegment(events, 1, "Second sentence!", 10, 30, 480, (short) 2);
            assertSegment(events, 2, "Tail", 30, 35, 120, (short) 3);
        }
    }

    @Test
    void flushEmitsTailBeforeEosAndMarksItsOnlyFrameFinal() {
        RecordingBatchTts batch = RecordingBatchTts.auto(
                text -> frame(24_000, 1, 240, (short) 7));

        try (TtsStream stream = Tts.adaptWithTokenizer(batch).openStream(
                TtsOptions.defaults(), CancellationToken.none())) {
            stream.pushText("Tail without punctuation");
            stream.flush();

            TimedText timedText = (TimedText) next(stream);
            SynthesizedAudio audio = (SynthesizedAudio) next(stream);
            assertThat(timedText.text()).isEqualTo("Tail without punctuation");
            assertThat(timedText.startTime()).isEqualTo(Duration.ZERO);
            assertThat(timedText.endTime()).isEqualTo(Duration.ofMillis(10));
            assertThat(audio.lastFrame()).isTrue();
            assertThat(audio.segmentIndex()).isZero();
            assertThat(stream.events().isEnded()).isFalse();

            stream.endInput();
            assertThat(drain(stream)).isEmpty();
        }
    }

    @Test
    void endInputSynthesizesAnUnpunctuatedRemainingTail() {
        RecordingBatchTts batch = RecordingBatchTts.auto(
                text -> frame(24_000, 1, 120, (short) 4));

        try (TtsStream stream = Tts.adaptWithTokenizer(batch).openStream(
                TtsOptions.defaults(), CancellationToken.none())) {
            stream.pushText("Remaining tail");
            stream.endInput();

            List<TtsEvent> events = drain(stream);
            assertThat(batch.calls()).extracting(call -> call.text)
                    .containsExactly("Remaining tail");
            assertSegment(events, 0, "Remaining tail", 0, 5, 120, (short) 4);
        }
    }

    @Test
    void customTokenizerBlankSentencesAreSkipped() {
        ScriptedTokenizer tokenizer = new ScriptedTokenizer(
                List.of(" ", "\t", "Real sentence."), List.of());
        RecordingBatchTts batch = RecordingBatchTts.auto(
                text -> frame(24_000, 1, 240, (short) 5));

        try (TtsStream stream = Tts.adaptWithTokenizer(batch, tokenizer).openStream(
                TtsOptions.defaults(), CancellationToken.none())) {
            stream.pushText("go");
            stream.endInput();

            List<TtsEvent> events = drain(stream);
            assertThat(batch.calls()).extracting(call -> call.text)
                    .containsExactly("Real sentence.");
            assertThat(events).hasSize(2);
            assertSegment(events, 0, "Real sentence.", 0, 10, 240, (short) 5);
            assertThat(tokenizer.pushedTexts).containsExactly("go");
            assertThat(tokenizer.inputEnded).isTrue();
        }
    }

    @Test
    void batchFailurePropagatesAfterPreviouslyCompletedSegments() throws Exception {
        RecordingBatchTts batch = new RecordingBatchTts(
                24_000,
                1,
                text -> frame(24_000, 1, 240, (short) 1),
                false);
        IllegalStateException failure = new IllegalStateException("synthesis failed");

        try (TtsStream stream = Tts.adaptWithTokenizer(
                        batch, SentenceTokenizer.defaultTokenizer(1))
                .openStream(TtsOptions.defaults(), CancellationToken.none())) {
            stream.pushText("First. ");
            RecordingBatchTts.Call first = batch.awaitCall();
            first.future.complete(first.frame);
            assertThat(next(stream)).isInstanceOf(TimedText.class);
            assertThat(next(stream)).isInstanceOf(SynthesizedAudio.class);

            stream.pushText("Second. ");
            RecordingBatchTts.Call second = batch.awaitCall();
            second.future.completeExceptionally(failure);

            assertThatThrownBy(() -> stream.events().next())
                    .isInstanceOf(CompletionException.class)
                    .hasRootCause(failure);
        }
    }

    @Test
    void cancellationReleasesBlockedSynthesisAndJoinsBothOwnedThreads() throws Exception {
        ScriptedTokenizer tokenizer = new ScriptedTokenizer(
                List.of("Blocked sentence."), List.of());
        RecordingBatchTts batch = new RecordingBatchTts(
                24_000,
                1,
                text -> frame(24_000, 1, 240, (short) 1),
                false);
        CancellationToken.Source parent = CancellationToken.source();

        try (TtsStream stream = Tts.adaptWithTokenizer(batch, tokenizer).openStream(
                TtsOptions.defaults(), parent.token())) {
            stream.pushText("go");
            RecordingBatchTts.Call call = batch.awaitCall();
            List<Thread> workers = List.of(tokenizer.pushWorker, call.worker);
            assertThat(workers).allMatch(thread -> thread.getName().startsWith("tts-stream-adapter-"));

            parent.cancel();

            assertThat(call.token.isCancelled()).isTrue();
            assertThat(call.future.isCancelled()).isTrue();
            for (Thread worker : workers) {
                worker.join(Duration.ofSeconds(1));
                assertThat(worker.isAlive()).as("worker %s leaked", worker.getName()).isFalse();
            }
            assertThatThrownBy(() -> stream.events().next())
                    .isInstanceOf(java.util.concurrent.CancellationException.class);
            assertThatThrownBy(() -> stream.pushText("late"))
                    .isInstanceOf(java.util.concurrent.CancellationException.class);
        }
    }

    @Test
    void customBatchGeometryIsHonored() {
        RecordingBatchTts stereoBatch = new RecordingBatchTts(
                16_000,
                2,
                text -> frame(16_000, 2, 160, (short) 9),
                true);
        Tts stereoTts = Tts.adaptWithTokenizer(stereoBatch);
        assertThat(stereoTts.sampleRate()).isEqualTo(16_000);
        assertThat(stereoTts.numChannels()).isEqualTo(2);

        try (TtsStream stream = stereoTts.openStream(
                TtsOptions.defaults(), CancellationToken.none())) {
            stream.pushText("Stereo. ");
            stream.endInput();
            List<TtsEvent> events = drain(stream);
            TimedText timedText = (TimedText) events.getFirst();
            SynthesizedAudio audio = (SynthesizedAudio) events.get(1);
            assertThat(timedText.endTime()).isEqualTo(Duration.ofMillis(10));
            assertThat(audio.frame().sampleRate()).isEqualTo(16_000);
            assertThat(audio.frame().numChannels()).isEqualTo(2);
        }
    }

    private static AudioFrame frame(
            int sampleRate, int numChannels, int samplesPerChannel, short marker) {
        short[] samples = new short[samplesPerChannel * numChannels];
        Arrays.fill(samples, marker);
        return AudioFrame.fromPcm16(samples, sampleRate, numChannels);
    }

    private static void assertSegment(
            List<TtsEvent> events,
            int segmentIndex,
            String text,
            long startMillis,
            long endMillis,
            int samplesPerChannel,
            short marker) {
        TimedText timedText = (TimedText) events.get(segmentIndex * 2);
        SynthesizedAudio audio = (SynthesizedAudio) events.get(segmentIndex * 2 + 1);
        assertThat(timedText.text()).isEqualTo(text);
        assertThat(timedText.startTime()).isEqualTo(Duration.ofMillis(startMillis));
        assertThat(timedText.endTime()).isEqualTo(Duration.ofMillis(endMillis));
        assertThat(timedText.segmentIndex()).isEqualTo(segmentIndex);
        assertThat(audio.segmentIndex()).isEqualTo(segmentIndex);
        assertThat(audio.lastFrame()).isTrue();
        assertThat(audio.frame().samplesPerChannel()).isEqualTo(samplesPerChannel);
        assertThat(audio.frame().pcm16()).containsOnly(marker);
    }

    private static TtsEvent next(TtsStream stream) {
        Optional<TtsEvent> next = stream.events().poll(Duration.ofSeconds(1));
        assertThat(next).as("timed out waiting for TTS event").isPresent();
        return next.get();
    }

    private static List<TtsEvent> drain(TtsStream stream) {
        List<TtsEvent> result = new ArrayList<>();
        while (true) {
            Optional<TtsEvent> next = stream.events().poll(Duration.ofSeconds(1));
            if (next.isPresent()) {
                result.add(next.get());
                continue;
            }
            assertThat(stream.events().isEnded()).as("TTS stream did not reach EOS").isTrue();
            return result;
        }
    }

    /** Programmatic tokenizer with bounded output and exact input-thread observation. */
    private static final class ScriptedTokenizer implements SentenceTokenizer {
        private final List<String> onPush;
        private final List<String> onFlush;
        private final List<String> pushedTexts = new CopyOnWriteArrayList<>();
        private volatile Thread pushWorker;
        private volatile boolean inputEnded;

        private ScriptedTokenizer(List<String> onPush, List<String> onFlush) {
            this.onPush = List.copyOf(onPush);
            this.onFlush = List.copyOf(onFlush);
        }

        @Override
        public Stream openStream() {
            return new ScriptedStream();
        }

        private final class ScriptedStream implements Stream {
            private final AsyncChannel<String> sentences = new AsyncChannel<>(16);

            @Override
            public void pushText(String text) {
                pushedTexts.add(text);
                pushWorker = Thread.currentThread();
                emitAll(onPush);
            }

            @Override
            public void flush() {
                emitAll(onFlush);
            }

            @Override
            public void endInput() {
                if (!inputEnded) {
                    inputEnded = true;
                    sentences.complete();
                }
            }

            @Override
            public AsyncStream<String> sentences() {
                return sentences;
            }

            @Override
            public void close() {
                sentences.abort();
            }

            private void emitAll(List<String> values) {
                for (String value : values) {
                    sentences.send(value, CancellationToken.none());
                }
            }
        }
    }

    private static final class RecordingBatchTts implements Tts.BatchTts {
        private final int sampleRate;
        private final int numChannels;
        private final Function<String, AudioFrame> frameFactory;
        private final boolean autoComplete;
        private final List<Call> calls = new CopyOnWriteArrayList<>();
        private final LinkedBlockingQueue<Call> pending = new LinkedBlockingQueue<>();

        private RecordingBatchTts(
                int sampleRate,
                int numChannels,
                Function<String, AudioFrame> frameFactory,
                boolean autoComplete) {
            this.sampleRate = sampleRate;
            this.numChannels = numChannels;
            this.frameFactory = frameFactory;
            this.autoComplete = autoComplete;
        }

        private static RecordingBatchTts auto(Function<String, AudioFrame> frameFactory) {
            return new RecordingBatchTts(24_000, 1, frameFactory, true);
        }

        @Override
        public CompletableFuture<AudioFrame> synthesize(
                String text, TtsOptions options, CancellationToken cancellationToken) {
            Call call = new Call(
                    text,
                    options,
                    cancellationToken,
                    Thread.currentThread(),
                    frameFactory.apply(text));
            calls.add(call);
            pending.add(call);
            if (autoComplete) {
                call.future.complete(call.frame);
            }
            return call.future;
        }

        @Override
        public int sampleRate() {
            return sampleRate;
        }

        @Override
        public int numChannels() {
            return numChannels;
        }

        private List<Call> calls() {
            return List.copyOf(calls);
        }

        private Call awaitCall() throws InterruptedException {
            Call call = pending.poll(1, TimeUnit.SECONDS);
            assertThat(call).as("timed out waiting for batch TTS call").isNotNull();
            return call;
        }

        private static final class Call {
            private final String text;
            private final TtsOptions options;
            private final CancellationToken token;
            private final Thread worker;
            private final AudioFrame frame;
            private final CompletableFuture<AudioFrame> future = new CompletableFuture<>();

            private Call(
                    String text,
                    TtsOptions options,
                    CancellationToken token,
                    Thread worker,
                    AudioFrame frame) {
                this.text = text;
                this.options = options;
                this.token = token;
                this.worker = worker;
                this.frame = frame;
            }
        }
    }
}
