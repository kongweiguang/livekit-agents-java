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
import io.github.kongweiguang.livekit.agents.internal.model.SttStreamAdapter;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechData;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Stt.SttStream;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadStream;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioInput;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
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
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Deterministic (zero {@code Thread.sleep}) audit regression tests for {@link InputPump} covering
 * P0-02 (lossless EOF on saturated queues), P0-07 (handoff STT epoch isolation &amp; AUTO EOT
 * fallback), P0-10 (dedicated non-blocking EOT actor), P1-01 (ordered VAD coalescing), and P2-06
 * (no configured-language substitution).
 */
@Timeout(10)
class InputPumpAuditRegressionTest {

    @Test
    void p002SaturatedVadAndSttQueuesDrainAllFramesAndEndInputOnceWithoutHanging() throws Exception {
        FakeClock clock = new FakeClock();
        SessionLoop loop = new SessionLoop("p002-loop");
        TaskGroup tasks = new TaskGroup("p002-tasks");
        int totalFrames = 300; // Exceeds BRANCH_CAPACITY (256)
        FakeAudioInput input = new FakeAudioInput(
                clock, 16_000, 1, totalFrames + 8, CancellationToken.none());

        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch vadFirstFrame = new CountDownLatch(1);
        AtomicInteger vadFrames = new AtomicInteger();
        AtomicInteger vadFlushes = new AtomicInteger();
        AtomicInteger vadEnds = new AtomicInteger();
        CountDownLatch vadEnded = new CountDownLatch(1);
        AtomicInteger sttFlushes = new AtomicInteger();
        AtomicInteger sttEnds = new AtomicInteger();
        CountDownLatch sttEnded = new CountDownLatch(1);

        Vad vad = token -> new VadStream() {
            private final AsyncChannel<VadEvent> events = new AsyncChannel<>(16);

            @Override
            public void pushFrame(AudioFrame frame) {
                if (vadFrames.incrementAndGet() == 1) {
                    vadFirstFrame.countDown();
                    await(gate);
                }
            }

            @Override
            public void flush() {
                vadFlushes.incrementAndGet();
            }

            @Override
            public void endInput() {
                vadEnds.incrementAndGet();
                events.complete();
                vadEnded.countDown();
            }

            @Override
            public void reset() {
            }

            @Override
            public AsyncStream<VadEvent> events() {
                return events;
            }

            @Override
            public void close() {
                events.abort();
            }
        };

        Stt stt = (options, token) -> new SttStream() {
            private final AsyncChannel<SpeechEvent> events = new AsyncChannel<>(16);

            @Override
            public void pushFrame(AudioFrame frame) {
                await(gate);
            }

            @Override
            public void flush() {
                sttFlushes.incrementAndGet();
            }

            @Override
            public void endInput() {
                sttEnds.incrementAndGet();
                events.complete();
                sttEnded.countDown();
            }

            @Override
            public AsyncStream<SpeechEvent> events() {
                return events;
            }

            @Override
            public void close() {
                events.abort();
            }
        };

        Agent agent = Agent.builder().id("a").build();
        SessionOptions options = SessionOptions.builder().vad(vad).stt(stt).build();
        ProviderSet providers = ProviderSet.from(agent, options);
        List<Throwable> errors = new CopyOnWriteArrayList<>();

        InputPump pump = new InputPump(
                loop, tasks, input, ignored -> { }, (event, lang) -> { }, errors::add);
        try {
            loop.submit(() -> {
                pump.start(agent, providers);
                return null;
            }).join();

            for (int i = 0; i < totalFrames; i++) {
                input.emit(AudioFrame.create(16_000, 1, 160));
            }
            assertThat(vadFirstFrame.await(5, TimeUnit.SECONDS)).isTrue();
            input.endInput();

            // Release both blocked consumers while queues are completely saturated.
            gate.countDown();

            assertThat(vadEnded.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(sttEnded.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(vadFrames.get()).isEqualTo(totalFrames);
            assertThat(vadFlushes.get()).isEqualTo(1);
            assertThat(vadEnds.get()).isEqualTo(1);
            assertThat(sttFlushes.get()).isEqualTo(1);
            assertThat(sttEnds.get()).isEqualTo(1);
            assertThat(errors).isEmpty();
        } finally {
            pump.close();
            tasks.close();
            loop.close();
        }
    }

    @Test
    void p007SameInstanceHandoffWithBlockedOldAsrDeliversZeroStaleFinalsToNewAgent()
            throws Exception {
        SessionLoop loop = new SessionLoop("p007-loop");
        TaskGroup tasks = new TaskGroup("p007-tasks");
        FakeAudioInput input = new FakeAudioInput(new FakeClock(), 16_000, 1);

        AtomicInteger openCount = new AtomicInteger();
        CountDownLatch streamAOpened = new CountDownLatch(1);
        CountDownLatch streamBOpened = new CountDownLatch(1);
        CountDownLatch allowStreamAStaleEmit = new CountDownLatch(1);
        AsyncChannel<SpeechEvent> streamAEvents = new AsyncChannel<>(8);
        List<String> deliveredTranscripts = new CopyOnWriteArrayList<>();

        Stt sharedSttInstance = (options, token) -> {
            int idx = openCount.incrementAndGet();
            if (idx == 1) {
                streamAOpened.countDown();
                return new SttStream() {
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
                        return new AsyncStream<>() {
                            @Override
                            public Optional<SpeechEvent> next() {
                                await(allowStreamAStaleEmit);
                                return streamAEvents.next();
                            }

                            @Override
                            public Optional<SpeechEvent> poll(Duration timeout) {
                                return streamAEvents.poll(timeout);
                            }

                            @Override
                            public boolean isEnded() {
                                return streamAEvents.isEnded();
                            }

                            @Override
                            public void close() {
                                streamAEvents.abort();
                            }
                        };
                    }

                    @Override
                    public void close() {
                        streamAEvents.abort();
                    }
                };
            }
            AsyncChannel<SpeechEvent> streamBEvents = new AsyncChannel<>(8);
            streamBEvents.trySend(SpeechEvent.finalTranscript("fresh-from-B"));
            streamBOpened.countDown();
            return new SttStream() {
                @Override
                public void pushFrame(AudioFrame frame) {
                }

                @Override
                public void flush() {
                }

                @Override
                public void endInput() {
                    streamBEvents.complete();
                }

                @Override
                public AsyncStream<SpeechEvent> events() {
                    return streamBEvents;
                }

                @Override
                public void close() {
                    streamBEvents.abort();
                }
            };
        };

        Agent agentA = Agent.builder().id("agent-A").build();
        Agent agentB = Agent.builder().id("agent-B").build();
        SessionOptions options = SessionOptions.builder().stt(sharedSttInstance).build();
        ProviderSet providersA = ProviderSet.from(agentA, options);
        ProviderSet providersB = ProviderSet.from(agentB, options);

        CountDownLatch gotB = new CountDownLatch(1);
        InputPump pump = new InputPump(
                loop,
                tasks,
                input,
                ignored -> { },
                (event, lang) -> {
                    deliveredTranscripts.add(event.data().text());
                    if ("fresh-from-B".equals(event.data().text())) {
                        gotB.countDown();
                    }
                },
                ignored -> { });
        try {
            loop.submit(() -> {
                pump.start(agentA, providersA);
                return null;
            }).join();
            assertThat(streamAOpened.await(5, TimeUnit.SECONDS)).isTrue();

            // Queue a stale final in A before handoff, then hand off to B using same STT instance.
            streamAEvents.trySend(SpeechEvent.finalTranscript("stale-from-A"));
            loop.submit(() -> {
                pump.reconfigure(agentB, providersB);
                return null;
            }).join();
            assertThat(streamBOpened.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(openCount.get()).isEqualTo(2);

            // Release blocked ASR A AFTER handoff completed.
            allowStreamAStaleEmit.countDown();
            assertThat(gotB.await(5, TimeUnit.SECONDS)).isTrue();
            loop.submit(() -> null).join();

            assertThat(deliveredTranscripts).containsExactly("fresh-from-B");
            assertThat(deliveredTranscripts).doesNotContain("stale-from-A");
        } finally {
            allowStreamAStaleEmit.countDown();
            pump.close();
            tasks.close();
            loop.close();
        }
    }

    @Test
    void p007AutoModeDegradesGracefullyToVadWhenTurnDetectorOpenStreamFails() throws Exception {
        SessionLoop loop = new SessionLoop("p007-fallback-loop");
        TaskGroup tasks = new TaskGroup("p007-fallback-tasks");
        FakeAudioInput input = new FakeAudioInput(new FakeClock(), 16_000, 1);

        AtomicInteger detectorOpens = new AtomicInteger();
        CountDownLatch degraded = new CountDownLatch(1);
        CountDownLatch errorReported = new CountDownLatch(1);
        List<Throwable> errors = new CopyOnWriteArrayList<>();

        Vad vad = token -> new VadStream() {
            private final AsyncChannel<VadEvent> events = new AsyncChannel<>(8);

            @Override
            public void pushFrame(AudioFrame frame) {
            }

            @Override
            public void flush() {
            }

            @Override
            public void endInput() {
                events.complete();
            }

            @Override
            public void reset() {
            }

            @Override
            public AsyncStream<VadEvent> events() {
                return events;
            }

            @Override
            public void close() {
                events.abort();
            }
        };

        TurnDetector failingDetector = new TurnDetector() {
            @Override
            public Capabilities capabilities() {
                return new Capabilities(true, false, false, 16_000);
            }

            @Override
            public Stream openStream(StreamOptions opts, CancellationToken token) {
                detectorOpens.incrementAndGet();
                throw new IllegalStateException("detector unavailable");
            }
        };

        Agent agent = Agent.builder().id("auto-agent").build();
        SessionOptions options = SessionOptions.builder()
                .vad(vad)
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.AUTO)
                        .turnDetector(failingDetector)
                        .build())
                .build();
        ProviderSet providers = ProviderSet.from(agent, options);

        InputPump pump = new InputPump(
                loop,
                tasks,
                input,
                ignored -> { },
                (event, lang) -> { },
                err -> {
                    errors.add(err);
                    errorReported.countDown();
                },
                () -> false,
                new FakeClock(),
                degraded::countDown);
        try {
            loop.submit(() -> {
                pump.start(agent, providers);
                return null;
            }).join();
            assertThat(errorReported.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(degraded.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(detectorOpens.get()).isEqualTo(1);
            assertThat(errors).hasSize(1);
            assertThat(errors.getFirst()).hasMessageContaining("detector unavailable");
        } finally {
            input.endInput();
            pump.close();
            tasks.close();
            loop.close();
        }
    }

    @Test
    void p010StalledEotPushAudioDoesNotBlockSessionLoopCancellationOrClose() throws Exception {
        SessionLoop loop = new SessionLoop("p010-loop");
        TaskGroup tasks = new TaskGroup("p010-tasks");
        FakeAudioInput input = new FakeAudioInput(new FakeClock(), 16_000, 1);

        CountDownLatch insidePushAudio = new CountDownLatch(1);
        CountDownLatch releasePushAudio = new CountDownLatch(1);
        CountDownLatch streamOpened = new CountDownLatch(1);

        TurnDetector stallingDetector = new TurnDetector() {
            @Override
            public Capabilities capabilities() {
                return new Capabilities(true, false, false, 16_000);
            }

            @Override
            public Stream openStream(StreamOptions opts, CancellationToken token) {
                streamOpened.countDown();
                return new Stream() {
                    @Override
                    public void pushAudio(AudioFrame frame) {
                        insidePushAudio.countDown();
                        await(releasePushAudio);
                    }

                    @Override
                    public void onUserSpeechStart(SpeechBoundary boundary) {
                    }

                    @Override
                    public void onUserSpeechEnd(SpeechBoundary boundary) {
                    }

                    @Override
                    public CompletableFuture<Prediction> predict(
                            PredictionRequest request, CancellationToken token) {
                        return new CompletableFuture<>();
                    }

                    @Override
                    public void cancelPrediction(long requestId) {
                    }

                    @Override
                    public void reset(long turnId) {
                    }

                    @Override
                    public void close() {
                    }
                };
            }
        };

        Agent agent = Agent.builder().id("eot-agent").build();
        SessionOptions options = SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.EOT)
                        .turnDetector(stallingDetector)
                        .build())
                .build();
        ProviderSet providers = ProviderSet.from(agent, options);

        InputPump pump = new InputPump(
                loop, tasks, input, ignored -> { }, (event, lang) -> { }, ignored -> { });
        try {
            loop.submit(() -> {
                pump.start(agent, providers);
                return null;
            }).join();
            assertThat(streamOpened.await(5, TimeUnit.SECONDS)).isTrue();

            input.emit(AudioFrame.create(16_000, 1, 160));
            assertThat(insidePushAudio.await(5, TimeUnit.SECONDS)).isTrue();

            // While pushAudio is completely stalled, SessionLoop calls MUST return immediately.
            CancellationToken.Source predToken = CancellationToken.source();
            CompletableFuture<TurnDetector.Prediction> predFuture = loop.submit(() -> {
                pump.onUserSpeechStart(new TurnDetector.SpeechBoundary(1, 0, 0, Duration.ZERO));
                pump.onUserSpeechEnd(new TurnDetector.SpeechBoundary(
                        1, 0, 160, Duration.ofMillis(10)));
                return pump.predictEot(new TurnDetector.PredictionRequest(
                        42, 1, 0, 160, "en", null), predToken);
            }).get(2, TimeUnit.SECONDS);

            // Immediate off-lock cancellation fails the future without waiting on pushAudio.
            pump.cancelEotPrediction(42);
            assertThat(predFuture).isCompletedExceptionally();

            // Close must NOT hang on stalled pushAudio.
            CompletableFuture<Void> closeFuture = CompletableFuture.runAsync(pump::close);
            closeFuture.get(2, TimeUnit.SECONDS);
        } finally {
            releasePushAudio.countDown();
            pump.close();
            tasks.close();
            loop.close();
        }
    }

    @Test
    void p101BlockedSessionLoopPreservesProgressEosProgressOrder() throws Exception {
        SessionLoop loop = new SessionLoop("p101-loop");
        TaskGroup tasks = new TaskGroup("p101-tasks");
        FakeAudioInput input = new FakeAudioInput(new FakeClock(), 16_000, 1);

        CountDownLatch loopBlocked = new CountDownLatch(1);
        CountDownLatch unblockLoop = new CountDownLatch(1);
        CountDownLatch vadOpened = new CountDownLatch(1);
        CountDownLatch fifthReadEntered = new CountDownLatch(1);
        AtomicInteger reads = new AtomicInteger();
        AsyncChannel<VadEvent> vadEvents = new AsyncChannel<>(16);
        List<String> observed = new CopyOnWriteArrayList<>();
        CountDownLatch allDelivered = new CountDownLatch(3);

        Vad vad = token -> new VadStream() {
            @Override
            public void pushFrame(AudioFrame frame) {
            }

            @Override
            public void flush() {
            }

            @Override
            public void endInput() {
                vadEvents.complete();
            }

            @Override
            public void reset() {
            }

            @Override
            public AsyncStream<VadEvent> events() {
                vadOpened.countDown();
                return new AsyncStream<>() {
                    @Override
                    public Optional<VadEvent> next() {
                        if (reads.incrementAndGet() == 5) {
                            fifthReadEntered.countDown();
                        }
                        return vadEvents.next();
                    }

                    @Override
                    public Optional<VadEvent> poll(Duration timeout) {
                        return vadEvents.poll(timeout);
                    }

                    @Override
                    public boolean isEnded() {
                        return vadEvents.isEnded();
                    }

                    @Override
                    public void close() {
                        vadEvents.abort();
                    }
                };
            }

            @Override
            public void close() {
                vadEvents.abort();
            }
        };

        Agent agent = Agent.builder().id("vad-order").build();
        SessionOptions options = SessionOptions.builder().vad(vad).build();
        ProviderSet providers = ProviderSet.from(agent, options);

        InputPump pump = new InputPump(
                loop,
                tasks,
                input,
                event -> {
                    observed.add(event.type().name() + "@" + event.sampleIndex());
                    allDelivered.countDown();
                },
                (event, lang) -> { },
                ignored -> { });
        try {
            loop.submit(() -> {
                pump.start(agent, providers);
                return null;
            }).join();
            assertThat(vadOpened.await(5, TimeUnit.SECONDS)).isTrue();

            // Block the session loop to force batching P1 -> EOS -> P2 -> P3.
            loop.execute(() -> {
                loopBlocked.countDown();
                await(unblockLoop);
            });
            assertThat(loopBlocked.await(5, TimeUnit.SECONDS)).isTrue();

            vadEvents.trySend(progressEvent(100));
            vadEvents.trySend(eosEvent(200));
            vadEvents.trySend(progressEvent(300));
            vadEvents.trySend(progressEvent(400));

            // Wait deterministically until drainVad has processed all 4 events before unblocking.
            assertThat(fifthReadEntered.await(5, TimeUnit.SECONDS)).isTrue();
            unblockLoop.countDown();
            assertThat(allDelivered.await(5, TimeUnit.SECONDS)).isTrue();
            loop.submit(() -> null).join();

            assertThat(observed).containsExactly(
                    "INFERENCE_DONE@100",
                    "END_OF_SPEECH@200",
                    "INFERENCE_DONE@400");
        } finally {
            unblockLoop.countDown();
            input.endInput();
            pump.close();
            tasks.close();
            loop.close();
        }
    }

    @Test
    void p206DrainSttDoesNotSubstituteConfiguredLanguageWhenDetectedLanguageIsBlank()
            throws Exception {
        SessionLoop loop = new SessionLoop("p206-loop");
        TaskGroup tasks = new TaskGroup("p206-tasks");
        FakeAudioInput input = new FakeAudioInput(new FakeClock(), 16_000, 1);

        List<String> observedLanguages = new CopyOnWriteArrayList<>();
        CountDownLatch received = new CountDownLatch(1);

        Stt stt = (options, token) -> {
            AsyncChannel<SpeechEvent> events = new AsyncChannel<>(4);
            events.trySend(new SpeechEvent(
                    SpeechEvent.Type.FINAL_TRANSCRIPT,
                    new SpeechData("hello", 0.9, "  ")));
            events.complete();
            return new SttStream() {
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
                    events.abort();
                }
            };
        };

        Agent agent = Agent.builder()
                .id("lang-agent")
                .sttOptions(new SttOptions("fr", true))
                .build();
        SessionOptions options = SessionOptions.builder().stt(stt).build();
        ProviderSet providers = ProviderSet.from(agent, options);

        InputPump pump = new InputPump(
                loop,
                tasks,
                input,
                ignored -> { },
                (event, lang) -> {
                    observedLanguages.add(lang == null ? "<null>" : lang);
                    received.countDown();
                },
                ignored -> { });
        try {
            loop.submit(() -> {
                pump.start(agent, providers);
                return null;
            }).join();
            input.endInput();
            assertThat(received.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(observedLanguages).containsExactly("<null>");
        } finally {
            pump.close();
            tasks.close();
            loop.close();
        }
    }

    @Test
    void p0bSharedVadHandoffAfter30SecondsTranscribesNextUtterance() throws Exception {
        SessionLoop loop = new SessionLoop("p0b-loop");
        TaskGroup tasks = new TaskGroup("p0b-tasks");
        FakeAudioInput input = new FakeAudioInput(new FakeClock(), 16_000, 1, 4_096, CancellationToken.none());

        AsyncChannel<VadEvent> vadEvents = new AsyncChannel<>(16);
        AtomicInteger vadOpens = new AtomicInteger();
        AtomicInteger vadFramesPushed = new AtomicInteger();
        Vad sharedVad = token -> {
            vadOpens.incrementAndGet();
            return new VadStream() {
                @Override
                public void pushFrame(AudioFrame frame) {
                    vadFramesPushed.incrementAndGet();
                }

                @Override
                public void flush() {
                }

                @Override
                public void endInput() {
                    vadEvents.complete();
                }

                @Override
                public void reset() {
                }

                @Override
                public AsyncStream<VadEvent> events() {
                    return vadEvents;
                }

                @Override
                public void close() {
                    vadEvents.abort();
                }
            };
        };

        AtomicInteger capturedSamples = new AtomicInteger();
        Stt adapter = new SttStreamAdapter(
                (audio, opts, token) -> {
                    capturedSamples.set(audio.samplesPerChannel());
                    return CompletableFuture.completedFuture(new SpeechData("after-handoff", 1.0, "en"));
                },
                sharedVad);

        Agent agentA = Agent.builder().id("agent-A").build();
        Agent agentB = Agent.builder().id("agent-B").build();
        SessionOptions options = SessionOptions.builder().vad(sharedVad).stt(adapter).build();
        ProviderSet providersA = ProviderSet.from(agentA, options);
        ProviderSet providersB = ProviderSet.from(agentB, options);

        List<String> transcripts = new CopyOnWriteArrayList<>();
        CountDownLatch gotTranscript = new CountDownLatch(1);
        InputPump pump = new InputPump(
                loop, tasks, input, ignored -> { },
                (event, lang) -> {
                    if (event.type() == SpeechEvent.Type.FINAL_TRANSCRIPT) {
                        transcripts.add(event.data().text());
                        gotTranscript.countDown();
                    }
                },
                ignored -> { });
        try {
            loop.submit(() -> {
                pump.start(agentA, providersA);
                return null;
            }).join();
            // Emit 30 seconds of 16 kHz audio (3000 * 160 = 480_000 samples).
            for (int i = 0; i < 300; i++) {
                input.emit(AudioFrame.create(16_000, 1, 1_600));
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while ((pump.currentSampleIndex() < 480_000L || vadFramesPushed.get() < 300)
                    && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertThat(pump.currentSampleIndex()).isEqualTo(480_000L);
            assertThat(vadFramesPushed.get()).isEqualTo(300);

            // Handoff keeping shared VadStream while reopening SharedVadStream at origin 480_000.
            loop.submit(() -> {
                pump.reconfigure(agentB, providersB);
                return null;
            }).join();

            // Emit 1 second (16_000 samples) after handoff and trigger reused-VAD events at 480_000+.
            for (int i = 0; i < 10; i++) {
                input.emit(AudioFrame.create(16_000, 1, 1_600));
            }
            long postHandoffDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while ((pump.currentSampleIndex() < 496_000L || vadFramesPushed.get() < 310)
                    && System.nanoTime() < postHandoffDeadline) {
                Thread.onSpinWait();
            }
            assertThat(pump.currentSampleIndex()).isEqualTo(496_000L);
            assertThat(vadFramesPushed.get()).isEqualTo(310);
            assertThat(vadEvents.trySend(new VadEvent(
                    VadEvent.Type.START_OF_SPEECH, 480_512L, Duration.ofMillis(30_032),
                    0.9, true, Duration.ofMillis(32), Duration.ZERO,
                    Duration.ofMillis(32), Duration.ZERO, Duration.ZERO))).isTrue();
            assertThat(vadEvents.trySend(new VadEvent(
                    VadEvent.Type.END_OF_SPEECH, 496_000L, Duration.ofSeconds(31),
                    0.1, false, Duration.ofMillis(968), Duration.ofMillis(250),
                    Duration.ZERO, Duration.ofMillis(250), Duration.ZERO))).isTrue();

            assertThat(gotTranscript.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(transcripts).containsExactly("after-handoff");
            assertThat(capturedSamples.get()).isGreaterThan(0);
            assertThat(vadOpens.get()).isEqualTo(1);
        } finally {
            input.endInput();
            pump.close();
            tasks.close();
            loop.close();
        }
    }

    @Test
    void p0fBlockingCancellationTokenListenerDoesNotBlockSessionLoopOrClose() throws Exception {
        SessionLoop loop = new SessionLoop("p0f-loop");
        TaskGroup tasks = new TaskGroup("p0f-tasks");
        FakeAudioInput input = new FakeAudioInput(new FakeClock(), 16_000, 1);

        CountDownLatch actorReady = new CountDownLatch(1);
        CountDownLatch predictEntered = new CountDownLatch(1);
        CountDownLatch listenerEntered = new CountDownLatch(1);
        CountDownLatch releaseListener = new CountDownLatch(1);

        TurnDetector detector = new TurnDetector() {
            @Override
            public Capabilities capabilities() {
                return new Capabilities(true, false, false, 16_000);
            }

            @Override
            public Stream openStream(StreamOptions opts, CancellationToken token) {
                return new Stream() {
                    @Override
                    public void pushAudio(AudioFrame frame) {
                        actorReady.countDown();
                    }

                    @Override
                    public void onUserSpeechStart(SpeechBoundary boundary) {
                    }

                    @Override
                    public void onUserSpeechEnd(SpeechBoundary boundary) {
                    }

                    @Override
                    public CompletableFuture<Prediction> predict(
                            PredictionRequest request, CancellationToken predToken) {
                        predToken.onCancel(() -> {
                            listenerEntered.countDown();
                            await(releaseListener);
                        });
                        predictEntered.countDown();
                        return new CompletableFuture<>();
                    }

                    @Override
                    public void cancelPrediction(long requestId) {
                    }

                    @Override
                    public void reset(long turnId) {
                    }

                    @Override
                    public void close() {
                    }
                };
            }
        };

        Agent agent = Agent.builder().id("p0f-agent").build();
        SessionOptions options = SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.EOT)
                        .turnDetector(detector)
                        .build())
                .build();
        InputPump pump = new InputPump(
                loop, tasks, input, ignored -> { }, (event, lang) -> { }, ignored -> { });
        try {
            loop.submit(() -> {
                pump.start(agent, ProviderSet.from(agent, options));
                return null;
            }).join();
            input.emit(AudioFrame.create(16_000, 1, 160));
            assertThat(actorReady.await(5, TimeUnit.SECONDS)).isTrue();
            CompletableFuture<TurnDetector.Prediction> pred = loop.submit(() ->
                    pump.predictEot(new TurnDetector.PredictionRequest(
                            99L, 1L, 0L, 160L, "en", null), CancellationToken.none()))
                    .get(2, TimeUnit.SECONDS);
            assertThat(predictEntered.await(5, TimeUnit.SECONDS)).isTrue();

            // Must return immediately on SessionLoop even though listener blocks indefinitely.
            loop.submit(() -> {
                pump.cancelEotPrediction(99L);
                return null;
            }).get(2, TimeUnit.SECONDS);
            assertThat(pred).isCompletedExceptionally();
            assertThat(listenerEntered.await(5, TimeUnit.SECONDS)).isTrue();

            CompletableFuture.runAsync(pump::close).get(2, TimeUnit.SECONDS);
        } finally {
            releaseListener.countDown();
            pump.close();
            tasks.close();
            loop.close();
        }
    }

    @Test
    void p1aPredictNeverOvertakesQueuedAudioInEotActor() throws Exception {
        SessionLoop loop = new SessionLoop("p1a-loop");
        TaskGroup tasks = new TaskGroup("p1a-tasks");
        FakeAudioInput input = new FakeAudioInput(new FakeClock(), 16_000, 1);

        CountDownLatch streamOpened = new CountDownLatch(1);
        CountDownLatch firstAudioEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstAudio = new CountDownLatch(1);
        CountDownLatch predictDone = new CountDownLatch(1);
        List<String> order = new CopyOnWriteArrayList<>();

        TurnDetector detector = new TurnDetector() {
            @Override
            public Capabilities capabilities() {
                return new Capabilities(true, false, false, 16_000);
            }

            @Override
            public Stream openStream(StreamOptions opts, CancellationToken token) {
                streamOpened.countDown();
                return new Stream() {
                    private final AtomicInteger audioCount = new AtomicInteger();

                    @Override
                    public void pushAudio(AudioFrame frame) {
                        int n = audioCount.incrementAndGet();
                        order.add("AUDIO-" + n);
                        if (n == 1) {
                            firstAudioEntered.countDown();
                            await(releaseFirstAudio);
                        }
                    }

                    @Override
                    public void onUserSpeechStart(SpeechBoundary boundary) {
                    }

                    @Override
                    public void onUserSpeechEnd(SpeechBoundary boundary) {
                    }

                    @Override
                    public CompletableFuture<Prediction> predict(
                            PredictionRequest request, CancellationToken predToken) {
                        order.add("PREDICT");
                        predictDone.countDown();
                        return CompletableFuture.completedFuture(new Prediction(
                                request.requestId(), request.turnId(), request.speechRevision(),
                                0.9, java.util.OptionalDouble.empty(), 0.5, Duration.ZERO, "test"));
                    }

                    @Override
                    public void cancelPrediction(long requestId) {
                    }

                    @Override
                    public void reset(long turnId) {
                    }

                    @Override
                    public void close() {
                    }
                };
            }
        };

        Agent agent = Agent.builder().id("p1a-agent").build();
        SessionOptions options = SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.EOT)
                        .turnDetector(detector)
                        .build())
                .build();
        InputPump pump = new InputPump(
                loop, tasks, input, ignored -> { }, (event, lang) -> { }, ignored -> { });
        try {
            loop.submit(() -> {
                pump.start(agent, ProviderSet.from(agent, options));
                return null;
            }).join();
            assertThat(streamOpened.await(5, TimeUnit.SECONDS)).isTrue();

            input.emit(AudioFrame.create(16_000, 1, 160));
            assertThat(firstAudioEntered.await(5, TimeUnit.SECONDS)).isTrue();

            input.emit(AudioFrame.create(16_000, 1, 160));
            input.emit(AudioFrame.create(16_000, 1, 160));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (pump.eotQueuedAudioCountForTest() < 2 && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertThat(pump.eotQueuedAudioCountForTest()).isEqualTo(2);

            pump.predictEot(new TurnDetector.PredictionRequest(
                    1L, 1L, 0L, 480L, "en", null), CancellationToken.none());
            releaseFirstAudio.countDown();
            assertThat(predictDone.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(order).containsExactly("AUDIO-1", "AUDIO-2", "AUDIO-3", "PREDICT");
        } finally {
            releaseFirstAudio.countDown();
            pump.close();
            tasks.close();
            loop.close();
        }
    }

    @Test
    void p1cCanonical8kVadEventNormalizationAndDiscontinuityAnchor() throws Exception {
        VadEvent event8k = new VadEvent(
                VadEvent.Type.END_OF_SPEECH, 8_000L, Duration.ofSeconds(1),
                0.1, false, Duration.ofMillis(500), Duration.ofMillis(250),
                Duration.ZERO, Duration.ofMillis(250), Duration.ZERO);
        VadEvent canonical = InputPump.normalizeVadEvent(event8k, 0L);
        assertThat(canonical.sampleIndex()).isEqualTo(16_000L);
        assertThat(canonical.timestamp()).isEqualTo(Duration.ofSeconds(1));

        VadEvent shifted = InputPump.normalizeVadEvent(event8k, 480_000L);
        assertThat(shifted.sampleIndex()).isEqualTo(496_000L);
        assertThat(shifted.timestamp()).isEqualTo(Duration.ofSeconds(31));

        // Discontinuity anchor across discarded audio keeps sampleToInstant aligned with wall clock.
        FakeClock clock = new FakeClock();
        SessionLoop loop = new SessionLoop("p1c-loop");
        TaskGroup tasks = new TaskGroup("p1c-tasks");
        FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);
        java.util.concurrent.atomic.AtomicBoolean discard =
                new java.util.concurrent.atomic.AtomicBoolean();
        CountDownLatch frameDiscarded = new CountDownLatch(1);
        Vad noopVad = token -> new VadStream() {
            private final AsyncChannel<VadEvent> ch = new AsyncChannel<>(4);

            @Override
            public void pushFrame(AudioFrame frame) {
            }

            @Override
            public void flush() {
            }

            @Override
            public void endInput() {
                ch.complete();
            }

            @Override
            public void reset() {
            }

            @Override
            public AsyncStream<VadEvent> events() {
                return ch;
            }

            @Override
            public void close() {
                ch.abort();
            }
        };
        Agent agent = Agent.builder().id("p1c-agent").build();
        SessionOptions options = SessionOptions.builder().vad(noopVad).build();
        InputPump pump = new InputPump(
                loop, tasks, input, ignored -> { }, (event, lang) -> { }, ignored -> { },
                () -> {
                    if (discard.compareAndSet(true, false)) {
                        frameDiscarded.countDown();
                        return true;
                    }
                    return false;
                },
                clock, () -> { });
        try {
            loop.submit(() -> {
                pump.start(agent, ProviderSet.from(agent, options));
                return null;
            }).join();
            java.time.Instant t0 = clock.instant();
            input.emit(AudioFrame.create(16_000, 1, 1_600)); // 100ms
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (pump.currentSampleIndex() < 1_600L && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertThat(pump.sampleToInstant(1_600L)).isEqualTo(t0);

            // Simulate 5-second wall-clock jump while exactly one frame is discarded.
            discard.set(true);
            clock.advance(Duration.ofSeconds(5));
            input.emit(AudioFrame.create(16_000, 1, 1_600));
            assertThat(frameDiscarded.await(5, TimeUnit.SECONDS)).isTrue();
            clock.advance(Duration.ofMillis(100));
            input.emit(AudioFrame.create(16_000, 1, 1_600));
            while (pump.currentSampleIndex() < 3_200L && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
            assertThat(pump.sampleToInstant(3_200L)).isEqualTo(t0.plusMillis(5_100));
        } finally {
            input.endInput();
            pump.close();
            tasks.close();
            loop.close();
        }
    }

    private static VadEvent progressEvent(long sampleIndex) {
        return new VadEvent(
                VadEvent.Type.INFERENCE_DONE,
                sampleIndex,
                Duration.ofMillis(sampleIndex / 16),
                0.5,
                true,
                Duration.ofMillis(50),
                Duration.ZERO,
                Duration.ofMillis(50),
                Duration.ZERO,
                Duration.ZERO);
    }

    private static VadEvent eosEvent(long sampleIndex) {
        return new VadEvent(
                VadEvent.Type.END_OF_SPEECH,
                sampleIndex,
                Duration.ofMillis(sampleIndex / 16),
                0.1,
                false,
                Duration.ofMillis(100),
                Duration.ofMillis(250),
                Duration.ZERO,
                Duration.ofMillis(250),
                Duration.ZERO);
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
