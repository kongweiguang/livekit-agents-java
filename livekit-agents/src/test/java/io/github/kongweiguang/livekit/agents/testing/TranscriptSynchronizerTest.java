/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptSynchronizer;
import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptSynchronizer.SynchronizationResult;
import io.github.kongweiguang.livekit.agents.internal.speech.PlaybackResult;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class TranscriptSynchronizerTest {

    @Test
    void normalCompletionFlushesRemainingTextIdenticallyToOutputAndResult() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("Hello world");
        fixture.synchronizer().endText();
        fixture.synchronizer().pushAudioDuration(Duration.ofSeconds(2));
        fixture.synchronizer().endAudio();
        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(1));
        fixture.synchronizer().awaitOutput();
        assertThat(fixture.output().emittedText()).isEqualTo("Hello");

        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofSeconds(2), false);
        fixture.synchronizer().awaitOutput();

        assertThat(result.committedText()).isEqualTo("Hello world");
        assertThat(result.interrupted()).isFalse();
        assertThat(result.playedPosition()).isEqualTo(Duration.ofSeconds(2));
        assertThat(fixture.output().emittedText()).isEqualTo(result.committedText());
        assertThat(fixture.output().finalizedSegments()).containsExactly("Hello world");
        assertThat(fixture.output().events()).containsExactly(
                new Caption("Hello", false),
                new Caption(" world", false),
                new Caption("", true));
    }

    @Test
    void interruptionBeforeFirstFrameReturnsEmptyAndEmitsNothing() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("not spoken");
        fixture.synchronizer().pushTimedText(timed("not spoken", 0, 1_000));
        fixture.synchronizer().advancePlayhead(Duration.ZERO);

        SynchronizationResult result = fixture.synchronizer().finish(Duration.ZERO, true);
        fixture.synchronizer().awaitOutput();

        assertThat(result.committedText()).isEmpty();
        assertThat(result.interrupted()).isTrue();
        assertThat(result.playedPosition()).isZero();
        assertThat(fixture.output().events()).isEmpty();
        assertThat(fixture.output().emittedText()).isEmpty();
    }

    @Test
    void wordLevelTimedTextInterruptionNeverEmitsPartialWord() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("Hello world!");
        fixture.synchronizer().pushTimedText(timed("Hello ", 0, 1_000));
        fixture.synchronizer().pushTimedText(timed("world ", 1_000, 2_000));
        fixture.synchronizer().pushTimedText(timed("!", 2_000, 3_000));
        fixture.synchronizer().endText();
        fixture.synchronizer().endAudio();
        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(1));
        fixture.synchronizer().advancePlayhead(Duration.ofMillis(1_500));
        fixture.synchronizer().awaitOutput();
        assertThat(fixture.output().emittedText()).isEqualTo("Hello ");

        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofMillis(1_500), true);
        fixture.synchronizer().awaitOutput();

        assertThat(result.committedText()).isEqualTo("Hello ");
        assertThat(fixture.output().emittedText()).isEqualTo(result.committedText());
        assertThat(fixture.output().finalizedSegments()).containsExactly("Hello ");
    }

    @Test
    void sentenceLevelTimedTextInterpolatesAtCleanWordBoundary() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("one two three four");
        fixture.synchronizer().pushTimedText(timed("one two three four", 0, 4_000));
        fixture.synchronizer().endText();
        fixture.synchronizer().endAudio();

        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(2));
        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofSeconds(2), true);
        fixture.synchronizer().awaitOutput();

        assertThat(result.committedText()).isEqualTo("one two ");
        assertThat(fixture.output().emittedText()).isEqualTo("one two ");
        assertThat(fixture.output().emittedText()).isEqualTo(result.committedText());
    }

    @Test
    void durationFallbackProducesConservativeEnglishPrefixFromAudioSamples() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("one two three four");
        fixture.synchronizer().endText();
        fixture.synchronizer().pushAudioSamples(96_000, 24_000);
        fixture.synchronizer().endAudio();

        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(2));
        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofSeconds(2), true);
        fixture.synchronizer().awaitOutput();

        assertThat(result.committedText()).isEqualTo("one two ");
        assertThat(fixture.output().emittedText()).isEqualTo(result.committedText());
    }

    @Test
    void durationFallbackProducesConservativeChinesePrefix() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("你好世界，欢迎使用");
        fixture.synchronizer().endText();
        fixture.synchronizer().pushAudioDuration(Duration.ofSeconds(8));
        fixture.synchronizer().endAudio();

        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(4));
        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofSeconds(4), true);
        fixture.synchronizer().awaitOutput();

        assertThat(result.committedText()).isEqualTo("你好世界");
        assertThat(fixture.output().emittedText()).isEqualTo(result.committedText());
    }

    @Test
    void streamingFallbackUsesFourteenLatinCharactersPerSecond() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("aa bb cc dd");
        fixture.synchronizer().endText();
        fixture.synchronizer().pushAudioDuration(Duration.ofSeconds(10));
        /* Audio is intentionally still streaming, so total pushed duration is not the denominator. */

        fixture.synchronizer().advancePlayhead(Duration.ofMillis(500));
        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofMillis(500), true);
        fixture.synchronizer().awaitOutput();

        assertThat(result.committedText()).isEqualTo("aa bb ");
        assertThat(fixture.output().emittedText()).isEqualTo(result.committedText());
    }

    @Test
    void streamingFallbackUsesFourPointFiveCjkCharactersPerSecond() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("你好世界欢迎");
        fixture.synchronizer().endText();

        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(1));
        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofSeconds(1), true);
        fixture.synchronizer().awaitOutput();

        assertThat(result.committedText()).isEqualTo("你好世界");
        assertThat(fixture.output().emittedText()).isEqualTo(result.committedText());
    }

    @Test
    void timedTextNeverSplitsSurrogatePairsAtAnyMillisecondPosition() {
        String text = "A😀B𠀀C";
        int previousLength = 0;
        for (int millis = 0; millis <= 4_000; millis++) {
            Fixture fixture = fixture();
            fixture.synchronizer().pushText(text);
            fixture.synchronizer().pushTimedText(timed(text, 0, 4_000));
            fixture.synchronizer().endText();
            fixture.synchronizer().endAudio();

            SynchronizationResult result = fixture.synchronizer()
                    .finish(Duration.ofMillis(millis), true);
            fixture.synchronizer().awaitOutput();

            assertValidPrefix(text, result.committedText(), millis);
            assertThat(result.committedText().length())
                    .as("monotonic timed prefix at %sms", millis)
                    .isGreaterThanOrEqualTo(previousLength);
            assertThat(fixture.output().emittedText()).isEqualTo(result.committedText());
            previousLength = result.committedText().length();
        }
    }

    @Test
    void durationFallbackNeverSplitsSurrogatePairsAtAnyMillisecondPosition() {
        String text = "A😀B𠀀C";
        int previousLength = 0;
        for (int millis = 0; millis <= 4_000; millis++) {
            Fixture fixture = fixture();
            fixture.synchronizer().pushText(text);
            fixture.synchronizer().endText();
            fixture.synchronizer().pushAudioDuration(Duration.ofSeconds(4));
            fixture.synchronizer().endAudio();

            SynchronizationResult result = fixture.synchronizer()
                    .finish(Duration.ofMillis(millis), true);
            fixture.synchronizer().awaitOutput();

            assertValidPrefix(text, result.committedText(), millis);
            assertThat(result.committedText().length())
                    .as("monotonic fallback prefix at %sms", millis)
                    .isGreaterThanOrEqualTo(previousLength);
            assertThat(fixture.output().emittedText()).isEqualTo(result.committedText());
            previousLength = result.committedText().length();
        }
    }

    @Test
    void stalePlayheadAndFinishPositionNeverRewindOrDuplicateEmittedText() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("one two three four");
        fixture.synchronizer().pushTimedText(timed("one two three four", 0, 4_000));
        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(2));
        fixture.synchronizer().awaitOutput();
        String emitted = fixture.output().emittedText();
        List<Caption> events = List.copyOf(fixture.output().events());

        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(1));
        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(2));
        fixture.synchronizer().awaitOutput();
        assertThat(fixture.output().emittedText()).isEqualTo(emitted);
        assertThat(fixture.output().events()).isEqualTo(events);

        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofSeconds(1), true);
        fixture.synchronizer().awaitOutput();
        assertThat(result.committedText()).isEqualTo(emitted);
        assertThat(result.playedPosition()).isEqualTo(Duration.ofSeconds(1));
        assertThat(fixture.output().emittedText()).isEqualTo(emitted);
        assertThat(fixture.output().events()).hasSize(events.size() + 1);
        assertThat(fixture.output().events().getLast()).isEqualTo(new Caption("", true));
    }

    @Test
    void lateInputsAndRepeatedFinishAreIgnoredAfterInterruption() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("one two three four");
        fixture.synchronizer().pushTimedText(timed("one two three four", 0, 4_000));
        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(2));
        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofSeconds(2), true);
        fixture.synchronizer().awaitOutput();
        List<Caption> events = List.copyOf(fixture.output().events());
        String emitted = fixture.output().emittedText();

        fixture.synchronizer().pushText(" late");
        fixture.synchronizer().pushTimedText(timed("late", 4_000, 5_000));
        fixture.synchronizer().pushAudioDuration(Duration.ofSeconds(10));
        fixture.synchronizer().pushAudioSamples(24_000, 24_000);
        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(30));
        fixture.synchronizer().endText();
        fixture.synchronizer().endAudio();

        assertThat(fixture.output().events()).isEqualTo(events);
        assertThat(fixture.output().emittedText()).isEqualTo(emitted);
        assertThat(fixture.synchronizer().finish(Duration.ofSeconds(99), false)).isSameAs(result);
        assertThat(fixture.output().events()).isEqualTo(events);
    }

    @Test
    void timedAnnotationMayArriveBeforeItsGeneratedText() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushTimedText(timed("hello", 0, 1_000));
        fixture.synchronizer().pushText("hello");
        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(1));

        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofSeconds(1), true);
        fixture.synchronizer().awaitOutput();

        assertThat(result.committedText()).isEqualTo("hello");
        assertThat(fixture.output().emittedText()).isEqualTo("hello");
    }

    @Test
    void multipleSegmentsHaveIndependentTimelinesAndFinalizedText() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("first");
        SynchronizationResult first = fixture.synchronizer().finish(Duration.ZERO, false);
        fixture.synchronizer().awaitOutput();

        fixture.synchronizer().beginSegment();
        fixture.synchronizer().pushText("second");
        SynchronizationResult second = fixture.synchronizer().finish(Duration.ZERO, false);
        fixture.synchronizer().awaitOutput();

        assertThat(first.committedText()).isEqualTo("first");
        assertThat(second.committedText()).isEqualTo("second");
        assertThat(fixture.output().emittedText()).isEqualTo("firstsecond");
        assertThat(fixture.output().finalizedSegments()).containsExactly("first", "second");
    }

    @Test
    void surrogatePairSplitAcrossTextDeltasIsHeldUntilComplete() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("A\uD83D");
        fixture.synchronizer().pushAudioDuration(Duration.ofSeconds(1));
        fixture.synchronizer().endAudio();
        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(1));
        fixture.synchronizer().awaitOutput();
        assertThat(fixture.output().emittedText()).isEqualTo("A");

        fixture.synchronizer().pushText("\uDE00B");
        fixture.synchronizer().endText();
        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofSeconds(1), true);
        fixture.synchronizer().awaitOutput();

        assertThat(result.committedText()).isEqualTo("A😀B");
        assertThat(fixture.output().emittedText()).isEqualTo("A😀B");
        assertValidPrefix("A😀B", fixture.output().emittedText(), 1_000);
    }

    @Test
    void concurrentPlayheadsAreSerializedWithoutDuplicateDeltas() throws Exception {
        Fixture fixture = fixture();
        String text = "one two three four";
        fixture.synchronizer().pushText(text);
        fixture.synchronizer().pushTimedText(timed(text, 0, 4_000));
        int workers = 8;
        ExecutorService executor = Executors.newFixedThreadPool(workers);
        CountDownLatch ready = new CountDownLatch(workers);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int index = 0; index < workers; index++) {
                long positionMillis = index % 5 * 1_000L;
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    start.await();
                    for (int repetition = 0; repetition < 50; repetition++) {
                        fixture.synchronizer().advancePlayhead(Duration.ofMillis(positionMillis));
                    }
                    return null;
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            for (Future<?> future : futures) {
                future.get(5, TimeUnit.SECONDS);
            }
        } finally {
            start.countDown();
            executor.shutdownNow();
        }

        fixture.synchronizer().awaitOutput();
        assertThat(fixture.output().emittedText()).isEqualTo(text);
        SynchronizationResult result = fixture.synchronizer().finish(Duration.ZERO, true);
        fixture.synchronizer().awaitOutput();
        assertThat(result.committedText()).isEqualTo(text);
        assertThat(fixture.output().emittedText()).isEqualTo(text);
    }

    @Test
    void whitespaceNormalizationMapsTimedSpansAndPreservesInterruptedPrefix() {
        Fixture fixture = fixture();
        String generated = "alpha\n\tbeta  gamma";
        fixture.synchronizer().pushText(generated);
        fixture.synchronizer().pushTimedText(timed("alpha beta gamma", 0, 3_000));
        fixture.synchronizer().endText();
        fixture.synchronizer().endAudio();

        fixture.synchronizer().advancePlayhead(Duration.ofMillis(1_500));
        fixture.synchronizer().awaitOutput();
        assertThat(fixture.output().emittedText()).isEqualTo("alpha\n\t");

        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofMillis(1_500), true);
        fixture.synchronizer().awaitOutput();

        assertThat(result.committedText()).isEqualTo("alpha\n\t");
        assertThat(generated.startsWith(result.committedText())).isTrue();
        assertThat(fixture.output().emittedText()).isEqualTo(result.committedText());
    }

    @Test
    void timedWhitespaceVariantsMapOntoGeneratedTextOffsets() {
        Fixture fixture = fixture();
        String generated = "Hello world\nagain";
        fixture.synchronizer().pushText(generated);
        fixture.synchronizer().pushTimedText(timed("Hello   world\tagain", 0, 3_000));
        fixture.synchronizer().endText();
        fixture.synchronizer().endAudio();

        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(3));
        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofSeconds(3), true);
        fixture.synchronizer().awaitOutput();

        assertThat(result.committedText()).isEqualTo(generated);
        assertThat(fixture.output().emittedText()).isEqualTo(generated);
    }

    @Test
    void unmatchedTimedSpanFallsBackToDurationPacingInsteadOfFreezing() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("one two three four");
        fixture.synchronizer().pushTimedText(timed("completely different", 0, 4_000));
        fixture.synchronizer().endText();
        fixture.synchronizer().pushAudioDuration(Duration.ofSeconds(4));
        fixture.synchronizer().endAudio();

        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(2));
        fixture.synchronizer().awaitOutput();
        assertThat(fixture.output().emittedText()).isEqualTo("one two ");
        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofSeconds(2), true);
        fixture.synchronizer().awaitOutput();
        assertThat(result.committedText()).isEqualTo("one two ");
    }

    /** B18: caption failures are isolated and cleared on reuse without dropping committed results. */
    @Test
    void reusingSynchronizerClearsPriorOutputTailFailureWithoutDroppingResult() {
        FlakyTextOutput output = new FlakyTextOutput();
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        TranscriptSynchronizer synchronizer = new TranscriptSynchronizer(output, errors::add);
        synchronizer.beginSegment();
        output.fail = true;
        synchronizer.pushText("first");
        PlaybackResult first = synchronizer.finishPlayback(Duration.ofSeconds(1), 48_000L, false);
        assertThat(first.committedText()).isEqualTo("first");
        assertThat(first.normalCompletion()).isTrue();
        assertThat(synchronizer.lastOutputError()).isPresent();
        assertThat(errors).hasSize(1);

        synchronizer.beginSegment();
        assertThat(synchronizer.lastOutputError()).isEmpty();
        output.fail = false;
        synchronizer.pushText("second");
        SynchronizationResult second = synchronizer.finish(Duration.ZERO, false);
        synchronizer.awaitOutput();

        assertThat(second.committedText()).isEqualTo("second");
        assertThat(synchronizer.lastOutputError()).isEmpty();
        assertThat(output.emittedText()).isEqualTo("second");
    }

    /** B18: hung TextOutput times out boundedly and preserves authoritative PlaybackResult. */
    @Test
    void outputTimeoutIsBoundedAndPreservesCommittedPlaybackResult() {
        TextOutput hangingOutput = new TextOutput() {
            @Override
            public CompletableFuture<Void> sendText(String text) {
                return new CompletableFuture<>();
            }

            @Override
            public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
                return new CompletableFuture<>();
            }

            @Override
            public void close() {
            }
        };
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        TranscriptSynchronizer synchronizer = new TranscriptSynchronizer(
                hangingOutput, Duration.ofMillis(50), errors::add);
        synchronizer.beginSegment();
        synchronizer.pushText("authoritative reply");

        PlaybackResult result = synchronizer.finishPlayback(
                Duration.ofSeconds(2), 96_000L, false);

        assertThat(result.committedText()).isEqualTo("authoritative reply");
        assertThat(result.normalCompletion()).isTrue();
        assertThat(result.playedSamples()).isEqualTo(96_000L);
        assertThat(synchronizer.lastOutputError()).containsInstanceOf(TimeoutException.class);
        assertThat(errors).singleElement().isInstanceOf(TimeoutException.class);
    }

    /**
     * B19: an unmapped/skipped span in the middle only uses local gap estimation and never jumps
     * past a subsequent known {@link Tts.TimedText}'s start offset or timestamp.
     */
    @Test
    void localUnmappedSpanNeverCrossesFutureKnownTimedSpanBoundary() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("alpha beta gamma delta");
        fixture.synchronizer().pushTimedText(timed("alpha ", 0, 1_000));
        fixture.synchronizer().pushTimedText(timed("unmapped-token ", 1_000, 2_000));
        fixture.synchronizer().pushTimedText(timed("delta", 6_000, 7_000));
        fixture.synchronizer().endText();
        fixture.synchronizer().pushAudioDuration(Duration.ofSeconds(7));
        fixture.synchronizer().endAudio();

        /* At 3.5s, fallback must stay within "beta gamma " and never emit "delta" (starts at 6s). */
        fixture.synchronizer().advancePlayhead(Duration.ofMillis(3_500));
        fixture.synchronizer().awaitOutput();
        assertThat(fixture.output().emittedText()).startsWith("alpha ");
        assertThat(fixture.output().emittedText()).doesNotContain("delta");

        /* At 6.0s (start of "delta"), the full gap before "delta" is released, still excluding "delta". */
        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(6));
        fixture.synchronizer().awaitOutput();
        assertThat(fixture.output().emittedText()).isEqualTo("alpha beta gamma ");

        /* At 7.0s (end of "delta"), "delta" is released cleanly. */
        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(7));
        fixture.synchronizer().awaitOutput();
        assertThat(fixture.output().emittedText()).isEqualTo("alpha beta gamma delta");
    }

    /**
     * P1-10 (B19): even BEFORE endText() is called, an unmapped timed span must not hide a later
     * matchable timed span ("delta" at 6-7s), preventing premature streaming emission at 3.5s.
     */
    @Test
    void unmappedTimedSpanBeforeEndTextStillWithholdsFutureKnownTimedText() {
        Fixture fixture = fixture();
        fixture.synchronizer().pushText("alpha beta gamma delta");
        fixture.synchronizer().pushTimedText(timed("alpha ", 0, 1_000));
        fixture.synchronizer().pushTimedText(timed("unmapped-token ", 1_000, 2_000));
        fixture.synchronizer().pushTimedText(timed("delta", 6_000, 7_000));

        // Intentionally DO NOT call endText() before advancing playhead to 3.5s!
        fixture.synchronizer().advancePlayhead(Duration.ofMillis(3_500));
        fixture.synchronizer().awaitOutput();
        assertThat(fixture.output().emittedText()).startsWith("alpha ");
        assertThat(fixture.output().emittedText()).doesNotContain("delta");

        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(6));
        fixture.synchronizer().awaitOutput();
        assertThat(fixture.output().emittedText()).isEqualTo("alpha beta gamma ");

        fixture.synchronizer().advancePlayhead(Duration.ofSeconds(7));
        fixture.synchronizer().awaitOutput();
        assertThat(fixture.output().emittedText()).isEqualTo("alpha beta gamma delta");
    }

    /** P1-09: synchronously hanging startSegment() and close() are bounded and isolated off-thread. */
    @Test
    void hangingStartSegmentAndCloseAreBoundedAndIsolated() {
        CountDownLatch releaseBlock = new CountDownLatch(1);
        AtomicBoolean closeCalled = new AtomicBoolean();
        TextOutput blockingOutput = new TextOutput() {
            @Override
            public CompletableFuture<Void> startSegment() {
                try {
                    releaseBlock.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> sendText(String text) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public void close() {
                closeCalled.set(true);
                throw new IllegalStateException("close failed");
            }
        };
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        TranscriptSynchronizer synchronizer = new TranscriptSynchronizer(
                blockingOutput, Duration.ofMillis(60), errors::add);
        synchronizer.beginSegment();

        CompletableFuture<Void> started = synchronizer.startOutputSegment();
        assertThat(started.handle((v, t) -> t).join()).isInstanceOf(TimeoutException.class);
        assertThat(synchronizer.lastOutputError()).containsInstanceOf(TimeoutException.class);
        assertThat(errors).singleElement().isInstanceOf(TimeoutException.class);

        synchronizer.finish(Duration.ZERO, false);
        synchronizer.beginSegment();
        synchronizer.closeOutput();
        synchronizer.awaitOutput();
        assertThat(closeCalled).isTrue();
        assertThat(synchronizer.lastOutputError()).containsInstanceOf(IllegalStateException.class);
        releaseBlock.countDown();
    }

    /** P1-09: synchronous throwing sendTranscription() never propagates or drops committed text. */
    @Test
    void synchronousThrowingSendTranscriptionIsIsolatedAndPreservesPlaybackResult() {
        AtomicInteger calls = new AtomicInteger();
        TextOutput throwingOutput = new TextOutput() {
            @Override
            public CompletableFuture<Void> sendText(String text) {
                throw new IllegalStateException("sync sendText boom");
            }

            @Override
            public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
                calls.incrementAndGet();
                throw new IllegalStateException("sync sendTranscription boom");
            }

            @Override
            public void close() {
            }
        };
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        TranscriptSynchronizer synchronizer = new TranscriptSynchronizer(
                throwingOutput, Duration.ofSeconds(1), errors::add);
        synchronizer.beginSegment();
        synchronizer.pushText("spoken reply");
        synchronizer.pushTimedText(timed("spoken reply", 0, 1_000));
        synchronizer.advancePlayhead(Duration.ofSeconds(1));

        PlaybackResult result = synchronizer.finishPlayback(Duration.ofSeconds(1), 48_000L, false);
        assertThat(result.committedText()).isEqualTo("spoken reply");
        assertThat(result.normalCompletion()).isTrue();
        assertThat(calls.get()).isGreaterThanOrEqualTo(1);
        assertThat(synchronizer.lastOutputError()).containsInstanceOf(IllegalStateException.class);
        assertThat(errors).singleElement().isInstanceOf(IllegalStateException.class);
    }

    /**
     * P1-09 / B30: when syncTranscription=false, captions emit immediately as text is pushed while
     * playhead-based committedText truncation remains exact on barge-in.
     */
    @Test
    void unsynchronizedModeEmitsImmediatelyWhilePreservingBargeInTruncation() {
        RecordingTextOutput output = new RecordingTextOutput();
        TranscriptSynchronizer synchronizer = new TranscriptSynchronizer(
                output, Duration.ofSeconds(1), null, false);
        assertThat(synchronizer.syncTranscription()).isFalse();
        synchronizer.beginSegment();
        synchronizer.pushText("one two three four");
        synchronizer.pushTimedText(timed("one two three four", 0, 4_000));
        synchronizer.awaitOutput();
        assertThat(output.emittedText()).isEqualTo("one two three four");

        synchronizer.advancePlayhead(Duration.ofSeconds(1));
        SynchronizationResult interrupted = synchronizer.finish(Duration.ofSeconds(1), true);
        synchronizer.awaitOutput();

        assertThat(interrupted.committedText()).isEqualTo("one ");
        assertThat(interrupted.interrupted()).isTrue();
        assertThat(output.emittedText()).isEqualTo("one two three four");
        assertThat(output.finalizedSegments()).containsExactly("one two three four");
    }

    /** B19: monotonic span cursor scales cleanly across hundreds of word-level timed spans. */
    @Test
    void monotonicSpanCursorAdvancesAccuratelyAcrossManyWordSpans() {
        Fixture fixture = fixture();
        StringBuilder full = new StringBuilder();
        for (int i = 0; i < 400; i++) {
            String word = "w" + i + " ";
            full.append(word);
        }
        fixture.synchronizer().pushText(full.toString());
        for (int i = 0; i < 400; i++) {
            fixture.synchronizer().pushTimedText(
                    timed("w" + i + " ", i * 100L, (i + 1) * 100L));
        }
        fixture.synchronizer().endText();
        fixture.synchronizer().endAudio();

        fixture.synchronizer().advancePlayhead(Duration.ofMillis(20_000));
        SynchronizationResult result = fixture.synchronizer()
                .finish(Duration.ofMillis(20_000), true);
        fixture.synchronizer().awaitOutput();

        assertThat(result.committedText()).endsWith("w199 ");
        assertThat(result.committedText()).doesNotContain("w200 ");
        assertThat(fixture.output().emittedText()).isEqualTo(result.committedText());
    }

    @Test
    void outputCallbacksRunWithoutHoldingSynchronizerLock() {
        TranscriptSynchronizer[] holder = new TranscriptSynchronizer[1];
        java.util.concurrent.atomic.AtomicBoolean heldDuringCallback =
                new java.util.concurrent.atomic.AtomicBoolean();
        List<String> writes = new ArrayList<>();
        TextOutput output = new TextOutput() {
            @Override
            public CompletableFuture<Void> sendText(String text) {
                return sendTranscription(text, true);
            }

            @Override
            public CompletableFuture<Void> sendTranscription(
                    String text, boolean finalTranscript) {
                if (mainLock().isHeldByCurrentThread()) {
                    heldDuringCallback.set(true);
                }
                writes.add(text);
                return CompletableFuture.completedFuture(null);
            }

            private java.util.concurrent.locks.ReentrantLock mainLock() {
                try {
                    java.lang.reflect.Field field =
                            TranscriptSynchronizer.class.getDeclaredField("lock");
                    field.setAccessible(true);
                    return (java.util.concurrent.locks.ReentrantLock) field.get(holder[0]);
                } catch (ReflectiveOperationException failure) {
                    throw new AssertionError(failure);
                }
            }

            @Override
            public void close() {
            }
        };
        TranscriptSynchronizer synchronizer = new TranscriptSynchronizer(output);
        holder[0] = synchronizer;
        synchronizer.beginSegment();
        synchronizer.pushText("hello world");
        synchronizer.pushTimedText(timed("hello world", 0, 2_000));
        synchronizer.advancePlayhead(Duration.ofSeconds(1));
        synchronizer.finish(Duration.ofSeconds(1), true);
        synchronizer.awaitOutput();

        assertThat(heldDuringCallback).isFalse();
        assertThat(writes).isNotEmpty();
    }

    @Test
    void silentNormalTurnFinishEmitsNoTranscriptOperation() {
        Fixture fixture = fixture();
        SynchronizationResult result =
                fixture.synchronizer().finish(Duration.ofMillis(100), false);

        assertThat(result.committedText()).isEmpty();
        assertThat(result.interrupted()).isFalse();
        assertThat(fixture.output().events()).isEmpty();
        assertThat(fixture.output().finalizedSegments()).isEmpty();
        fixture.synchronizer().awaitOutput();
    }

    /** Creates an active segment with an output that records exact delta/final boundaries. */
    private static Fixture fixture() {
        RecordingTextOutput output = new RecordingTextOutput();
        TranscriptSynchronizer synchronizer = new TranscriptSynchronizer(output);
        synchronizer.beginSegment();
        return new Fixture(synchronizer, output);
    }

    /** Builds one provider annotation on the deterministic test timeline. */
    private static Tts.TimedText timed(String text, long startMillis, long endMillis) {
        return new Tts.TimedText(
                text,
                Duration.ofMillis(startMillis),
                Duration.ofMillis(endMillis),
                0);
    }

    /** Checks both original-text prefix ownership and well-formed UTF-16 at the cut. */
    private static void assertValidPrefix(String original, String prefix, int millis) {
        assertThat(original.startsWith(prefix))
                .as("prefix at %sms must belong to the generated text", millis)
                .isTrue();
        int index = 0;
        while (index < prefix.length()) {
            char current = prefix.charAt(index);
            if (Character.isHighSurrogate(current)) {
                assertThat(index + 1)
                        .as("unpaired high surrogate at %sms", millis)
                        .isLessThan(prefix.length());
                assertThat(Character.isLowSurrogate(prefix.charAt(index + 1)))
                        .as("unpaired high surrogate at %sms", millis)
                        .isTrue();
                index += 2;
            } else {
                assertThat(Character.isLowSurrogate(current))
                        .as("unpaired low surrogate at %sms", millis)
                        .isFalse();
                index++;
            }
        }
    }

    private record Fixture(TranscriptSynchronizer synchronizer, RecordingTextOutput output) {
    }

    private record Caption(String text, boolean finalTranscript) {
    }

    /** TextOutput whose native writes can be toggled to fail for segment-reset tests. */
    private static final class FlakyTextOutput implements TextOutput {
        private volatile boolean fail;
        private final StringBuilder emitted = new StringBuilder();

        @Override
        public CompletableFuture<Void> sendText(String text) {
            return sendTranscription(text, true);
        }

        @Override
        public CompletableFuture<Void> sendTranscription(
                String text, boolean finalTranscript) {
            if (fail) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("caption write failed"));
            }
            emitted.append(text);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {
        }

        private String emittedText() {
            return emitted.toString();
        }
    }

    /** Accumulates non-final deltas and records the existing final-transcription flush boundary. */
    private static final class RecordingTextOutput implements TextOutput {
        private final List<Caption> events = new CopyOnWriteArrayList<>();
        private final List<String> finalizedSegments = new CopyOnWriteArrayList<>();
        private final StringBuilder currentSegment = new StringBuilder();

        @Override
        public CompletableFuture<Void> sendText(String text) {
            throw new AssertionError("Captions must use sendTranscription");
        }

        @Override
        public synchronized CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
            Objects.requireNonNull(text, "text");
            events.add(new Caption(text, finalTranscript));
            currentSegment.append(text);
            if (finalTranscript) {
                finalizedSegments.add(currentSegment.toString());
                currentSegment.setLength(0);
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {
            // No resources are owned by this deterministic recording fake.
        }

        private List<Caption> events() {
            return List.copyOf(events);
        }

        private List<String> finalizedSegments() {
            return List.copyOf(finalizedSegments);
        }

        private synchronized String emittedText() {
            StringBuilder text = new StringBuilder();
            events.forEach(event -> text.append(event.text()));
            return text.toString();
        }
    }
}
