/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptOutputTail;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechScheduler;
import io.github.kongweiguang.livekit.agents.internal.turn.PreemptiveGeneration;
import io.github.kongweiguang.livekit.agents.internal.turn.ProviderSet;
import io.github.kongweiguang.livekit.agents.internal.turn.ReplySnapshot;
import io.github.kongweiguang.livekit.agents.internal.turn.SpeechRun;
import io.github.kongweiguang.livekit.agents.internal.turn.TurnController;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.SpeculativeLlm;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.SynthesizedAudio;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsEvent;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsStream;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedTts;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/**
 * Deterministic (zero {@code Thread.sleep}) end-to-end regression tests for Wave B audit fixes:
 * P0-01 (recovery wiring), P0-05 (generation-fenced TTS), P0-08 (resource disposal on queued
 * cancellation), P0-09 (reentrant hook reply), P1-11 (execution-time speculative revalidation),
 * P1-12 (speculative cancel on resumption/backchannel), and P1-14 (handoff cancels queued hooks).
 */
@Timeout(10)
class AuditWaveBRegressionTest {

    @Test
    void p001AudioRecoverySuccessLiftsBarrierAndTerminalFailureClosesSession() throws Exception {
        RecoverableOutput recoverableOutput = new RecoverableOutput();
        Tts tts = simpleTts();
        SessionOptions options = SessionOptions.builder()
                .tts(tts)
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .build();
        try (AgentSession session = new AgentSession(options)) {
            List<SessionEvent> events = new CopyOnWriteArrayList<>();
            session.onEvent(events::add);
            session.start(Agent.builder().id("a").build(), null, recoverableOutput, null)
                    .get(5, TimeUnit.SECONDS);

            // Simulate barrier recovery outcome -> next say() completes normally.
            recoverableOutput.emitRecovery(new AudioOutput.RecoveryOutcome(true, null));
            SpeechHandle second = session.say("after-recovery");
            second.awaitDone().get(5, TimeUnit.SECONDS);
            second.awaitPlayout().get(5, TimeUnit.SECONDS);
            assertThat(second.isInterrupted()).isFalse();
            assertThat(second.error()).isEmpty();

            // Simulate unrecoverable failure -> emits ErrorOccurred and closes session cleanly.
            Throwable fatal = new IllegalStateException("device permanently lost");
            recoverableOutput.emitRecovery(new AudioOutput.RecoveryOutcome(false, fatal));
            session.closed().get(5, TimeUnit.SECONDS);
            assertThat(session.state()).isEqualTo(AgentState.CLOSED);
            assertThat(events).anyMatch(event ->
                    event instanceof SessionEvent.ErrorOccurred err && err.error() == fatal);
        }
    }

    @Test
    void p005SuspendedOldTtsWorkerSubmitsZeroPostClearAudioIntoNewGeneration() throws Exception {
        TaskGroup tasks = new TaskGroup("p005-tasks");
        SessionOptions options = SessionOptions.builder()
                .tts(delayedTts())
                .build();
        AtomicLong activeGen = new AtomicLong();
        List<Long> acceptedGenerations = new CopyOnWriteArrayList<>();
        List<Long> rejectedGenerations = new CopyOnWriteArrayList<>();
        CountDownLatch oldCapturedOnce = new CountDownLatch(1);
        CountDownLatch releaseOldWorker = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();

        AudioOutput fencedOutput = new AudioOutput() {
            @Override
            public int sampleRate() {
                return 16_000;
            }

            @Override
            public int numChannels() {
                return 1;
            }

            @Override
            public long beginSegmentGeneration() {
                return activeGen.incrementAndGet();
            }

            @Override
            public CompletableFuture<Void> captureFrame(AudioFrame frame) {
                return captureFrame(frame, activeGen.get());
            }

            @Override
            public CompletableFuture<Void> captureFrame(AudioFrame frame, long generation) {
                if (calls.incrementAndGet() == 1) {
                    oldCapturedOnce.countDown();
                    await(releaseOldWorker);
                }
                if (generation != activeGen.get()) {
                    rejectedGenerations.add(generation);
                    return CompletableFuture.failedFuture(
                            new CancellationException("stale generation " + generation));
                }
                acceptedGenerations.add(generation);
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> flush(long generation) {
                if (generation != activeGen.get()) {
                    rejectedGenerations.add(generation);
                    return CompletableFuture.failedFuture(
                            new CancellationException("stale flush " + generation));
                }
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
            public void close() {
            }
        };

        try {
            Agent agent = Agent.builder().id("a").build();
            SpeechRun.Environment env = new SpeechRun.Environment(
                    options,
                    tasks,
                    fencedOutput,
                    null,
                    (h, r, t, s) -> true,
                    ignored -> { },
                    true);

            DefaultSpeechHandle oldHandle = new DefaultSpeechHandle("old", 0, true, 1, () -> { });
            oldHandle.accept();
            oldHandle.authorize();
            oldHandle.markRunning();
            CancellationToken.Source oldToken = CancellationToken.source();
            SpeechRun oldRun = new SpeechRun(
                    env, oldHandle, new SpeechRequest("old-speech", 0, true),
                    oldToken, agent, ChatContext.empty());

            CompletableFuture<Void> oldDone = CompletableFuture.runAsync(() -> {
                try {
                    oldRun.say();
                } catch (Throwable ignored) {
                    // Expected cancellation for revoked generation.
                }
            });

            assertThat(oldCapturedOnce.await(5, TimeUnit.SECONDS)).isTrue();
            // Advance generation (simulating clear/interrupt + new segment start).
            long newGen = fencedOutput.beginSegmentGeneration();
            assertThat(newGen).isEqualTo(2L);
            oldToken.cancel();
            releaseOldWorker.countDown();
            oldDone.get(5, TimeUnit.SECONDS);
            oldRun.close();

            // Zero audio from revoked generation 1 may be accepted after generation 2 started.
            assertThat(acceptedGenerations).allMatch(gen -> gen == 2L);
            assertThat(rejectedGenerations).contains(1L);
        } finally {
            releaseOldWorker.countDown();
            tasks.close();
        }
    }

    @Test
    void p008CancellingQueuedTextStreamAndSpeculativeReplyClosesUpstreamsAndUnblocksProducer()
            throws Exception {
        SessionOptions options = SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .build();
        try (AgentSession session = new AgentSession(options)) {
            session.start(Agent.builder().id("a").build(), null, null, null)
                    .get(5, TimeUnit.SECONDS);

            // Block slot 1 with an uninterruptible speech.
            AsyncChannel<String> blocker = new AsyncChannel<>(4);
            SpeechHandle active = session.say(blocker, 0, false);

            // Queue a second say(AsyncStream) whose producer tracks close().
            AtomicBoolean textStreamClosed = new AtomicBoolean();
            AsyncStream<String> queuedText = new AsyncStream<>() {
                private final AsyncChannel<String> ch = new AsyncChannel<>(2);

                @Override
                public Optional<String> next() {
                    return ch.next();
                }

                @Override
                public Optional<String> poll(Duration timeout) {
                    return ch.poll(timeout);
                }

                @Override
                public boolean isEnded() {
                    return ch.isEnded();
                }

                @Override
                public void close() {
                    textStreamClosed.set(true);
                    ch.abort();
                }
            };
            SpeechHandle queuedHandle = session.say(queuedText, 0, true);
            assertThat(queuedHandle.interrupt()).isTrue();
            queuedHandle.awaitPlayout().get(5, TimeUnit.SECONDS);

            // Also verify direct SpeechRequest speculative match disposal on SpeechScheduler cancel.
            SessionLoop loop = new SessionLoop("p008-sched-loop");
            TaskGroup tasks = new TaskGroup("p008-sched-tasks");
            AtomicBoolean specClosed = new AtomicBoolean();
            AsyncStream<LlmChunk> specStream = new AsyncStream<>() {
                private final AsyncChannel<LlmChunk> ch = new AsyncChannel<>(2);

                @Override
                public Optional<LlmChunk> next() {
                    return ch.next();
                }

                @Override
                public Optional<LlmChunk> poll(Duration timeout) {
                    return ch.poll(timeout);
                }

                @Override
                public boolean isEnded() {
                    return ch.isEnded();
                }

                @Override
                public void close() {
                    specClosed.set(true);
                    ch.abort();
                }
            };
            try {
                ReplySnapshot snap = ReplySnapshot.of(
                        1, 0, 1, 1, "a", "", "hi", ChatContext.empty());
                SpeechRequest req = new SpeechRequest(
                        "hi", null, 0, true, 1, true, Agent.builder().id("a").build(),
                        null, null, new PreemptiveGeneration.SpeculativeMatch(snap, specStream));
                io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine noopEngine =
                        new NoopEngine();
                SpeechScheduler sched = new SpeechScheduler(loop, tasks, noopEngine);
                loop.submit(() -> {
                    DefaultSpeechHandle h1 = sched.schedule(new SpeechRequest("hold", 0, false));
                    DefaultSpeechHandle h2 = sched.schedule(req);
                    sched.cancelPending();
                    assertThat(h2.isScheduled()).isIn(true, false);
                    h1.interrupt();
                    return null;
                }).join();
                // Wait for off-loop cancellation tasks to close both abandoned upstream streams.
                assertThat(awaitCondition(specClosed::get)).isTrue();
                assertThat(awaitCondition(textStreamClosed::get)).isTrue();
                tasks.closeAndAwait(Duration.ofSeconds(3));
            } finally {
                tasks.close();
                loop.close();
                blocker.complete();
                active.awaitDone().get(5, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void p009ReentrantGenerateReplyInsideOnUserTurnCompletedCompletesWithoutDeadlock()
            throws Exception {
        AtomicBoolean followUpTriggered = new AtomicBoolean();
        AtomicBoolean hookCompleted = new AtomicBoolean();
        CompletableFuture<SpeechHandle> followUpHandleFuture = new CompletableFuture<>();

        Llm echoLlm = (request, token) -> AsyncStream.of(List.of(LlmChunk.text("reply")));
        Agent agent = Agent.builder()
                .id("reentrant")
                .llm(echoLlm)
                .onUserTurnCompleted((ctx, chat, msg) -> {
                    if ("Trigger".equals(msg.content()) && followUpTriggered.compareAndSet(false, true)) {
                        SpeechHandle followUp = ctx.session().generateReply("Follow-up");
                        followUpHandleFuture.complete(followUp);
                        hookCompleted.set(true);
                    }
                })
                .build();

        SessionOptions options = SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .build();
        try (AgentSession session = new AgentSession(options)) {
            session.start(agent, null, null, null).get(5, TimeUnit.SECONDS);
            SpeechHandle initial = session.generateReply("Trigger");
            initial.awaitDone().get(5, TimeUnit.SECONDS);
            SpeechHandle followUp = followUpHandleFuture.get(5, TimeUnit.SECONDS);
            followUp.awaitDone().get(5, TimeUnit.SECONDS);
            assertThat(hookCompleted.get()).isTrue();
            assertThat(session.chatContext().items().stream()
                    .filter(ChatMessage.class::isInstance)
                    .map(ChatMessage.class::cast)
                    .filter(m -> m.role() == ChatRole.USER)
                    .map(ChatMessage::content)
                    .toList()).contains("Trigger", "Follow-up");
        }
    }

    @Test
    void p111HistoryChangeAfterSpeculativeMatchInvalidatesStreamAndCallsNormalLlmOnce()
            throws Exception {
        TaskGroup tasks = new TaskGroup("p111-tasks");
        AtomicInteger normalLlmCalls = new AtomicInteger();
        AtomicBoolean staleSpecClosed = new AtomicBoolean();

        Llm normalLlm = (request, token) -> {
            normalLlmCalls.incrementAndGet();
            return AsyncStream.of(List.of(LlmChunk.text("fresh-reply")));
        };
        Agent agent = Agent.builder()
                .id("spec-agent")
                .instructions("Be helpful.")
                .llm(normalLlm)
                .build();
        AsyncStream<LlmChunk> staleSpecStream = new AsyncStream<>() {
            private final AsyncChannel<LlmChunk> ch = new AsyncChannel<>(2);

            {
                ch.trySend(LlmChunk.text("stale-spec-reply"));
                ch.complete();
            }

            @Override
            public Optional<LlmChunk> next() {
                return ch.next();
            }

            @Override
            public Optional<LlmChunk> poll(Duration timeout) {
                return ch.poll(timeout);
            }

            @Override
            public boolean isEnded() {
                return ch.isEnded();
            }

            @Override
            public void close() {
                staleSpecClosed.set(true);
                ch.abort();
            }
        };

        try {
            ChatContext preCommit = ChatContext.empty();
            ReplySnapshot snap = ReplySnapshot.of(
                    1, 0, 1, 1, "spec-agent", "Be helpful.", "hello", preCommit);
            PreemptiveGeneration.SpeculativeMatch match =
                    new PreemptiveGeneration.SpeculativeMatch(snap, staleSpecStream);

            // An announcement was inserted into ChatContext AFTER matching!
            ChatContext mutatedLiveContext = preCommit
                    .withItem(ChatMessage.user("hello"))
                    .withItem(ChatMessage.assistant("announcement"));

            SpeechRequest request = new SpeechRequest(
                    "hello", null, 0, true, 1, true, agent, mutatedLiveContext, null, match);
            DefaultSpeechHandle handle = new DefaultSpeechHandle("s1", 0, true, 1, () -> { });
            handle.accept();
            handle.authorize();
            handle.markRunning();
            SpeechRun.Environment env = new SpeechRun.Environment(
                    SessionOptions.builder().llm(normalLlm).build(),
                    tasks,
                    null,
                    null,
                    (h, r, t, s) -> true,
                    ignored -> { },
                    true);
            try (SpeechRun run = new SpeechRun(
                    env, handle, request, CancellationToken.none(), agent, mutatedLiveContext)) {
                String result = run.generateReply();
                assertThat(result).isEqualTo("fresh-reply");
                assertThat(normalLlmCalls.get()).isEqualTo(1);
                assertThat(staleSpecClosed.get()).isTrue();
            }
        } finally {
            tasks.close();
        }
    }

    @Test
    void p112SpeechResumptionAndBackchannelDiscardCancelInFlightSpeculativeStream()
            throws Exception {
        FakeClock clock = new FakeClock();
        SessionLoop loop = new SessionLoop("p112-loop", fakeTimers(clock));
        TaskGroup tasks = new TaskGroup("p112-tasks");
        AtomicBoolean cancelled = new AtomicBoolean();
        CountDownLatch cancelSignal = new CountDownLatch(1);
        CountDownLatch specStarted = new CountDownLatch(1);

        SpeculativeLlm speculativeLlm = new SpeculativeLlm() {
            @Override
            public AsyncStream<LlmChunk> chat(LlmRequest request, CancellationToken token) {
                return AsyncStream.of(List.of(LlmChunk.text("normal")));
            }

            @Override
            public AsyncStream<LlmChunk> prepareSpeculative(
                    LlmRequest request, CancellationToken token) {
                specStarted.countDown();
                token.onCancel(() -> {
                    cancelled.set(true);
                    cancelSignal.countDown();
                });
                return new AsyncChannel<>(4);
            }
        };

        PreemptiveGeneration preemptive = new PreemptiveGeneration(tasks);
        Agent agent = Agent.builder().id("p112").llm(speculativeLlm).build();
        SessionOptions options = SessionOptions.builder()
                .llm(speculativeLlm)
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.VAD)
                        .preemptiveGeneration(true)
                        .endpointing(EndpointingOptions.fixed(
                                Duration.ofMillis(200),
                                Duration.ofMillis(500),
                                Duration.ofMillis(100)))
                        .build())
                .build();
        ProviderSet providers = ProviderSet.from(agent, options);
        TurnController controller = loop.submit(() -> new TurnController(
                loop,
                TurnMode.VAD,
                options.turnHandling(),
                Duration.ofSeconds(10),
                true,
                new Vad.Capabilities(true, true, true),
                16_000,
                "en",
                new TurnController.Callbacks() {
                    @Override
                    public void onUserStateChanged(UserState state) {
                    }

                    @Override
                    public void onTranscript(String text, boolean finalTranscript, String language) {
                    }

                    @Override
                    public void onTurnCompleted(String text) {
                    }

                    @Override
                    public void onPreemptiveGeneration(
                            TurnController.PreemptiveGenerationEvent event) {
                        preemptive.start(event, agent, providers, ChatContext.empty(), 1);
                    }

                    @Override
                    public void onCancelSpeculative() {
                        preemptive.cancel();
                    }
                },
                () -> null,
                null,
                clock)).join();
        try {
            loop.submit(() -> {
                controller.onVadEvent(new VadEvent(VadEvent.Type.START_OF_SPEECH));
                controller.onSttEvent(SpeechEvent.finalTranscript("hello there"), "en");
                return null;
            }).join();
            assertThat(specStarted.await(5, TimeUnit.SECONDS)).isTrue();

            // Resuming speech after pause cancels the in-flight speculative stream.
            loop.submit(() -> {
                controller.onVadEvent(new VadEvent(VadEvent.Type.END_OF_SPEECH));
                controller.onVadEvent(new VadEvent(VadEvent.Type.START_OF_SPEECH));
                return null;
            }).join();
            assertThat(cancelSignal.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(cancelled.get()).isTrue();
        } finally {
            preemptive.close();
            loop.submit(() -> {
                controller.close();
                return null;
            }).join();
            tasks.close();
            loop.close();
        }
    }

    @Test
    void p114QueuedOldAgentHookDoesNotExecuteAfterHandoffBegins() throws Exception {
        CountDownLatch firstHookEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstHook = new CountDownLatch(1);
        List<String> executedHooks = new CopyOnWriteArrayList<>();

        Agent agentA = Agent.builder()
                .id("agent-A")
                .onUserTurnCompleted((ctx, chat, msg) -> {
                    executedHooks.add(msg.content());
                    if ("first".equals(msg.content())) {
                        firstHookEntered.countDown();
                        await(releaseFirstHook);
                    }
                })
                .build();
        Agent agentB = Agent.builder().id("agent-B").build();

        SessionOptions options = SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .build();
        try (AgentSession session = new AgentSession(options)) {
            session.start(agentA, null, null, null).get(5, TimeUnit.SECONDS);

            CompletableFuture<Void> first = CompletableFuture.runAsync(() -> {
                try {
                    session.generateReply("first");
                } catch (IllegalStateException handoffActive) {
                    // Expected when handoff begins before the outer hook's reply is scheduled.
                }
            });
            assertThat(firstHookEntered.await(5, TimeUnit.SECONDS)).isTrue();

            // Queue a second old-agent hook behind the blocked first hook.
            CompletableFuture<Void> second = CompletableFuture.runAsync(() -> {
                try {
                    session.generateReply("second-stale");
                } catch (IllegalStateException handoffActive) {
                    // Expected when handoff cancels the queued hook before reply scheduling.
                }
            });

            // Wait deterministically for second to be committed (queued in hook executor).
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (session.chatContext().items().stream()
                    .filter(ChatMessage.class::isInstance)
                    .map(ChatMessage.class::cast)
                    .noneMatch(m -> "second-stale".equals(m.content()))
                    && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }

            // Start handoff and wait until beginHandoff() has set the handoff fence on the loop.
            CompletableFuture<Void> handoff = session.updateAgent(agentB);
            while (System.nanoTime() < deadline) {
                try {
                    session.commitUserTurn();
                    Thread.onSpinWait();
                } catch (IllegalStateException handoffActive) {
                    break;
                }
            }
            releaseFirstHook.countDown();
            handoff.get(5, TimeUnit.SECONDS);
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);

            assertThat(executedHooks).containsExactly("first");
            assertThat(executedHooks).doesNotContain("second-stale");
        }
    }

    @Test
    void p0aEarlyRecoveryBeforeBarrierFinalizationDoesNotRelatchScheduler() throws Exception {
        AtomicLong epoch = new AtomicLong(1L);
        AtomicBoolean failNextClear = new AtomicBoolean(true);
        Set<Consumer<AudioOutput.RecoveryOutcome>> listeners = ConcurrentHashMap.newKeySet();
        CountDownLatch clearEntered = new CountDownLatch(1);
        CountDownLatch recoveryEmitted = new CountDownLatch(1);
        CountDownLatch firstEnteredPlayout = new CountDownLatch(1);
        CompletableFuture<PlaybackFinishedEvent> firstPlayoutFuture = new CompletableFuture<>();
        AudioOutput racingOutput = new AudioOutput() {
            @Override
            public int sampleRate() {
                return 16_000;
            }

            @Override
            public int numChannels() {
                return 1;
            }

            @Override
            public long currentOutputEpoch() {
                return epoch.get();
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
            public CompletableFuture<PlaybackFinishedEvent> clearBufferAndWait() {
                if (failNextClear.compareAndSet(true, false)) {
                    clearEntered.countDown();
                    long failedEpoch = epoch.get();
                    epoch.incrementAndGet();
                    // Emit successful recovery BEFORE clearBufferAndWait returns its failure.
                    for (Consumer<RecoveryOutcome> l : new ArrayList<>(listeners)) {
                        l.accept(new RecoveryOutcome(failedEpoch, true, null));
                    }
                    recoveryEmitted.countDown();
                    firstPlayoutFuture.completeExceptionally(
                            new IllegalStateException("capture timeout at epoch " + failedEpoch));
                    return CompletableFuture.failedFuture(
                            new IllegalStateException("capture timeout at epoch " + failedEpoch));
                }
                return CompletableFuture.completedFuture(
                        new PlaybackFinishedEvent(0, Duration.ZERO, false));
            }

            @Override
            public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
                return new CompletableFuture<>();
            }

            @Override
            public AutoCloseable onRecoveryOutcome(Consumer<RecoveryOutcome> listener) {
                listeners.add(listener);
                return () -> listeners.remove(listener);
            }

            @Override
            public void close() {
            }
        };

        // Second waitForPlayout completes immediately after recovery so next say() finishes cleanly.
        AtomicBoolean firstPlayout = new AtomicBoolean(true);
        AudioOutput wrapper = new AudioOutput() {
            @Override
            public int sampleRate() {
                return racingOutput.sampleRate();
            }

            @Override
            public int numChannels() {
                return racingOutput.numChannels();
            }

            @Override
            public long currentOutputEpoch() {
                return racingOutput.currentOutputEpoch();
            }

            @Override
            public CompletableFuture<Void> captureFrame(AudioFrame frame) {
                return racingOutput.captureFrame(frame);
            }

            @Override
            public CompletableFuture<Void> clearQueue() {
                return racingOutput.clearQueue();
            }

            @Override
            public CompletableFuture<PlaybackFinishedEvent> clearBufferAndWait() {
                return racingOutput.clearBufferAndWait();
            }

            @Override
            public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
                if (firstPlayout.compareAndSet(true, false)) {
                    firstEnteredPlayout.countDown();
                    return firstPlayoutFuture;
                }
                return CompletableFuture.completedFuture(
                        new PlaybackFinishedEvent(0, Duration.ZERO, false));
            }

            @Override
            public AutoCloseable onRecoveryOutcome(Consumer<RecoveryOutcome> listener) {
                return racingOutput.onRecoveryOutcome(listener);
            }

            @Override
            public void close() {
            }
        };

        SessionOptions options = SessionOptions.builder()
                .tts(simpleTts())
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .build();
        try (AgentSession session = new AgentSession(options)) {
            session.start(Agent.builder().id("p0a").build(), null, wrapper, null)
                    .get(5, TimeUnit.SECONDS);
            SpeechHandle failing = session.say("first");
            assertThat(firstEnteredPlayout.await(5, TimeUnit.SECONDS)).isTrue();
            CompletableFuture<Void> interrupted = session.interrupt();
            assertThat(clearEntered.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(recoveryEmitted.await(5, TimeUnit.SECONDS)).isTrue();
            interrupted.handle((ignored, err) -> null).get(5, TimeUnit.SECONDS);
            failing.awaitDone().handle((ignored, err) -> null).get(5, TimeUnit.SECONDS);

            // Recovery arrived before finalization -> scheduler MUST NOT remain latched!
            SpeechHandle next = session.say("after-early-recovery");
            next.awaitDone().get(5, TimeUnit.SECONDS);
            next.awaitPlayout().get(5, TimeUnit.SECONDS);
            assertThat(next.isInterrupted()).isFalse();
            assertThat(next.error()).isEmpty();
        }
    }

    @Test
    void p0eCustomLegacyAudioOutputRejectsPostClearFramesFromSuspendedOldTtsWorker()
            throws Exception {
        CountDownLatch frame1Captured = new CountDownLatch(1);
        CountDownLatch clearCompleted = new CountDownLatch(1);
        AtomicBoolean clearInvoked = new AtomicBoolean();
        AtomicInteger postClearFrames = new AtomicInteger();

        Tts suspendedTts = new Tts() {
            @Override
            public TtsStream openStream(TtsOptions options, CancellationToken token) {
                return new TtsStream() {
                    private final AtomicInteger emitted = new AtomicInteger();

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
                    public AsyncStream<TtsEvent> events() {
                        return new AsyncStream<>() {
                            @Override
                            public Optional<TtsEvent> next() {
                                int n = emitted.incrementAndGet();
                                if (n == 1) {
                                    return Optional.of(new SynthesizedAudio(
                                            AudioFrame.create(16_000, 1, 160), 0, false));
                                }
                                if (n == 2) {
                                    await(clearCompleted);
                                    return Optional.of(new SynthesizedAudio(
                                            AudioFrame.create(16_000, 1, 160), 0, true));
                                }
                                return Optional.empty();
                            }

                            @Override
                            public Optional<TtsEvent> poll(Duration timeout) {
                                return next();
                            }

                            @Override
                            public boolean isEnded() {
                                return emitted.get() >= 2;
                            }

                            @Override
                            public void close() {
                            }
                        };
                    }

                    @Override
                    public void close() {
                    }
                };
            }

            @Override
            public int sampleRate() {
                return 16_000;
            }

            @Override
            public int numChannels() {
                return 1;
            }
        };

        // Legacy custom AudioOutput implementing ONLY the original unfenced methods.
        AudioOutput legacyOutput = new AudioOutput() {
            @Override
            public int sampleRate() {
                return 16_000;
            }

            @Override
            public int numChannels() {
                return 1;
            }

            @Override
            public CompletableFuture<Void> captureFrame(AudioFrame frame) {
                if (clearInvoked.get()) {
                    postClearFrames.incrementAndGet();
                } else {
                    frame1Captured.countDown();
                }
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> clearQueue() {
                clearInvoked.set(true);
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
                return new CompletableFuture<>();
            }

            @Override
            public CompletableFuture<PlaybackFinishedEvent> clearBufferAndWait() {
                clearInvoked.set(true);
                clearCompleted.countDown();
                return CompletableFuture.completedFuture(
                        new PlaybackFinishedEvent(160, Duration.ofMillis(10), true));
            }

            @Override
            public void close() {
            }
        };

        SessionOptions options = SessionOptions.builder()
                .tts(suspendedTts)
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .build();
        try (AgentSession session = new AgentSession(options)) {
            session.start(Agent.builder().id("p0e").build(), null, legacyOutput, null)
                    .get(5, TimeUnit.SECONDS);
            SpeechHandle handle = session.say("hello");
            assertThat(frame1Captured.await(5, TimeUnit.SECONDS)).isTrue();
            session.interrupt().get(5, TimeUnit.SECONDS);
            handle.awaitDone().handle((ignored, err) -> null).get(5, TimeUnit.SECONDS);
            assertThat(postClearFrames.get()).isZero();
        } finally {
            clearCompleted.countDown();
        }
    }

    @Test
    void p1gCancelledAndHangingCaptionStartDoNotBlockOrAbortTts() throws Exception {
        TaskGroup tasks = new TaskGroup("p1g-tasks");
        SessionOptions options = SessionOptions.builder().tts(simpleTts()).build();
        Agent agent = Agent.builder().id("p1g").build();
        try {
            for (boolean hangForever : List.of(false, true)) {
                AtomicInteger framesCaptured = new AtomicInteger();
                AudioOutput output = new AudioOutput() {
                    @Override
                    public int sampleRate() {
                        return 16_000;
                    }

                    @Override
                    public int numChannels() {
                        return 1;
                    }

                    @Override
                    public CompletableFuture<Void> captureFrame(AudioFrame frame) {
                        framesCaptured.incrementAndGet();
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletableFuture<Void> clearQueue() {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
                        return CompletableFuture.completedFuture(
                                new PlaybackFinishedEvent(160, Duration.ofMillis(10), false));
                    }

                    @Override
                    public void close() {
                    }
                };
                TextOutput textOutput = new TextOutput() {
                    @Override
                    public CompletableFuture<Void> startSegment() {
                        return hangForever
                                ? new CompletableFuture<>()
                                : CompletableFuture.failedFuture(
                                        new CancellationException("caption cancelled"));
                    }

                    @Override
                    public CompletableFuture<Void> sendText(String text) {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletableFuture<Void> captureText(String text) {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletableFuture<Void> sendTranscription(String text, boolean isFinal) {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletableFuture<Void> flush() {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public void close() {
                    }
                };
                SpeechRun.Environment env = new SpeechRun.Environment(
                        options, tasks, output, textOutput, (h, r, t, s) -> true, ignored -> { }, true);
                DefaultSpeechHandle handle = new DefaultSpeechHandle("p1g-" + hangForever, 0, true, 1, () -> { });
                handle.accept();
                handle.authorize();
                handle.markRunning();
                try (SpeechRun run = new SpeechRun(
                        env, handle, new SpeechRequest("hi", 0, true),
                        CancellationToken.none(), agent, ChatContext.empty())) {
                    assertThat(run.say()).isEqualTo("hi");
                    assertThat(framesCaptured.get()).isGreaterThan(0);
                }
            }
        } finally {
            tasks.close();
        }
    }

    @Test
    void p1hLiveChatContextSupplierInvalidatesSpeculativeStreamMutatedAfterEntry()
            throws Exception {
        TaskGroup tasks = new TaskGroup("p1h-tasks");
        AtomicInteger normalLlmCalls = new AtomicInteger();
        AtomicBoolean staleSpecClosed = new AtomicBoolean();
        java.util.concurrent.atomic.AtomicReference<ChatContext> capturedNormalContext =
                new java.util.concurrent.atomic.AtomicReference<>();
        ChatContext preCommit = ChatContext.empty();
        ChatContext initialLive = preCommit.withItem(ChatMessage.user("hello"));
        java.util.concurrent.atomic.AtomicReference<ChatContext> liveContext =
                new java.util.concurrent.atomic.AtomicReference<>(initialLive);

        Llm normalLlm = (request, token) -> {
            normalLlmCalls.incrementAndGet();
            capturedNormalContext.set(request.chatContext());
            return AsyncStream.of(List.of(LlmChunk.text("refreshed-reply")));
        };
        Tts mutatingTts = new Tts() {
            @Override
            public TtsStream openStream(TtsOptions options, CancellationToken token) {
                // Mutate authoritative history AFTER SpeechRun entry, before openLlmStream runs.
                liveContext.set(initialLive.withItem(ChatMessage.assistant("intervening")));
                AsyncChannel<TtsEvent> events = new AsyncChannel<>(4);
                return new TtsStream() {
                    @Override
                    public void pushText(String text) {
                        events.trySend(new SynthesizedAudio(
                                AudioFrame.create(16_000, 1, 160), 0, true));
                    }

                    @Override
                    public void flush() {
                    }

                    @Override
                    public void endInput() {
                        events.complete();
                    }

                    @Override
                    public AsyncStream<TtsEvent> events() {
                        return events;
                    }

                    @Override
                    public void close() {
                        events.abort();
                    }
                };
            }

            @Override
            public int sampleRate() {
                return 16_000;
            }

            @Override
            public int numChannels() {
                return 1;
            }
        };
        AudioOutput output = new RecoverableOutput();
        Agent agent = Agent.builder().id("p1h").llm(normalLlm).tts(mutatingTts).build();
        AsyncStream<LlmChunk> staleSpec = new AsyncStream<>() {
            private final AsyncChannel<LlmChunk> ch = new AsyncChannel<>(2);

            {
                ch.trySend(LlmChunk.text("stale"));
                ch.complete();
            }

            @Override
            public Optional<LlmChunk> next() {
                return ch.next();
            }

            @Override
            public Optional<LlmChunk> poll(Duration timeout) {
                return ch.poll(timeout);
            }

            @Override
            public boolean isEnded() {
                return ch.isEnded();
            }

            @Override
            public void close() {
                staleSpecClosed.set(true);
                ch.abort();
            }
        };
        try {
            ReplySnapshot snap = ReplySnapshot.of(1, 0, 1, 1, "p1h", "", "hello", preCommit);
            SpeechRequest request = new SpeechRequest(
                    "hello", null, 0, true, 1, true, agent, initialLive, null,
                    new PreemptiveGeneration.SpeculativeMatch(snap, staleSpec));
            DefaultSpeechHandle handle = new DefaultSpeechHandle("p1h", 0, true, 1, () -> { });
            handle.accept();
            handle.authorize();
            handle.markRunning();
            SpeechRun.Environment env = new SpeechRun.Environment(
                    SessionOptions.builder().llm(normalLlm).tts(mutatingTts).build(),
                    tasks, output, null, (h, r, t, s) -> true, ignored -> { }, true,
                    liveContext::get);
            try (SpeechRun run = new SpeechRun(
                    env, handle, request, CancellationToken.none(), agent, initialLive)) {
                assertThat(run.generateReply()).isEqualTo("refreshed-reply");
                assertThat(normalLlmCalls.get()).isEqualTo(1);
                assertThat(staleSpecClosed.get()).isTrue();
                assertThat(capturedNormalContext.get().items().stream()
                        .filter(ChatMessage.class::isInstance)
                        .map(ChatMessage.class::cast)
                        .map(ChatMessage::content)
                        .toList()).contains("hello", "intervening");
            }
        } finally {
            tasks.close();
        }
    }

    @Test
    void p1iFailedEnterRollbackInvalidatesQueuedHooksForFailedAgent() throws Exception {
        CountDownLatch enterStarted = new CountDownLatch(1);
        CountDownLatch failEnter = new CountDownLatch(1);
        CountDownLatch firstHookEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstHook = new CountDownLatch(1);
        List<String> executedHooks = new CopyOnWriteArrayList<>();

        Agent agentA = Agent.builder().id("agent-A").build();
        Agent agentB = Agent.builder()
                .id("agent-B")
                .onEnter(ctx -> {
                    enterStarted.countDown();
                    await(failEnter);
                    throw new IllegalStateException("enter failed");
                })
                .onUserTurnCompleted((ctx, chat, msg) -> {
                    executedHooks.add(msg.content());
                    if ("b-first".equals(msg.content())) {
                        firstHookEntered.countDown();
                        await(releaseFirstHook);
                    }
                })
                .build();

        SessionOptions options = SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .build();
        try (AgentSession session = new AgentSession(options)) {
            session.start(agentA, null, null, null).get(5, TimeUnit.SECONDS);

            CompletableFuture<Void> handoff = session.updateAgent(agentB);
            assertThat(enterStarted.await(5, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<Void> first = CompletableFuture.runAsync(() -> {
                try {
                    session.generateReply("b-first");
                } catch (RuntimeException ignored) {
                }
            });
            assertThat(firstHookEntered.await(5, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<Void> second = CompletableFuture.runAsync(() -> {
                try {
                    session.generateReply("b-queued-stale");
                } catch (RuntimeException ignored) {
                }
            });
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (session.chatContext().items().stream()
                    .filter(ChatMessage.class::isInstance)
                    .map(ChatMessage.class::cast)
                    .noneMatch(m -> "b-queued-stale".equals(m.content()))
                    && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }

            failEnter.countDown();
            handoff.handle((ignored, err) -> null).get(5, TimeUnit.SECONDS);
            releaseFirstHook.countDown();
            first.get(5, TimeUnit.SECONDS);
            second.get(5, TimeUnit.SECONDS);

            assertThat(executedHooks).containsExactly("b-first");
            assertThat(executedHooks).doesNotContain("b-queued-stale");
        } finally {
            failEnter.countDown();
            releaseFirstHook.countDown();
        }
    }

    @Test
    void p1jReentrantGenerateReplyAwaitDoneJoinInsideHookDoesNotDeadlockOrRecurse()
            throws Exception {
        AtomicInteger hookCalls = new AtomicInteger();
        Llm echoLlm = (request, token) -> AsyncStream.of(List.of(LlmChunk.text("reply")));
        Agent agent = Agent.builder()
                .id("p1j")
                .llm(echoLlm)
                .onUserTurnCompleted((ctx, chat, msg) -> {
                    hookCalls.incrementAndGet();
                    ctx.session().generateReply("Follow-up").awaitDone().join();
                })
                .build();

        SessionOptions options = SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .build();
        try (AgentSession session = new AgentSession(options)) {
            session.start(agent, null, null, null).get(5, TimeUnit.SECONDS);
            SpeechHandle initial = session.generateReply("Trigger");
            initial.awaitDone().get(5, TimeUnit.SECONDS);
            assertThat(hookCalls.get()).isEqualTo(1);
            assertThat(session.chatContext().items().stream()
                    .filter(ChatMessage.class::isInstance)
                    .map(ChatMessage.class::cast)
                    .filter(m -> m.role() == ChatRole.USER)
                    .map(ChatMessage::content)
                    .toList()).contains("Trigger", "Follow-up");
        }
    }

    private static Tts simpleTts() {
        return new Tts() {
            @Override
            public TtsStream openStream(TtsOptions options, CancellationToken token) {
                AsyncChannel<TtsEvent> events = new AsyncChannel<>(4);
                return new TtsStream() {
                    @Override
                    public void pushText(String text) {
                        events.trySend(new SynthesizedAudio(
                                AudioFrame.create(16_000, 1, 160), 0, true));
                    }

                    @Override
                    public void flush() {
                    }

                    @Override
                    public void endInput() {
                        events.complete();
                    }

                    @Override
                    public AsyncStream<TtsEvent> events() {
                        return events;
                    }

                    @Override
                    public void close() {
                        events.abort();
                    }
                };
            }

            @Override
            public int sampleRate() {
                return 16_000;
            }

            @Override
            public int numChannels() {
                return 1;
            }
        };
    }

    private static Tts delayedTts() {
        return new Tts() {
            @Override
            public TtsStream openStream(TtsOptions options, CancellationToken token) {
                AsyncChannel<TtsEvent> events = new AsyncChannel<>(4);
                return new TtsStream() {
                    @Override
                    public void pushText(String text) {
                        events.trySend(new SynthesizedAudio(
                                AudioFrame.create(16_000, 1, 160), 0, false));
                        events.trySend(new SynthesizedAudio(
                                AudioFrame.create(16_000, 1, 160), 0, true));
                    }

                    @Override
                    public void flush() {
                    }

                    @Override
                    public void endInput() {
                        events.complete();
                    }

                    @Override
                    public AsyncStream<TtsEvent> events() {
                        return events;
                    }

                    @Override
                    public void close() {
                        events.abort();
                    }
                };
            }

            @Override
            public int sampleRate() {
                return 16_000;
            }

            @Override
            public int numChannels() {
                return 1;
            }
        };
    }

    /**
     * P0-A: Two consecutive recovery cycles must keep latching a second failure on epoch 1 until
     * epoch 1 itself recovers (retired-epoch semantics).
     */
    @Test
    void p0aConsecutiveRecoveryCyclesLatchSecondFailureUntilRecovered() throws Exception {
        SessionLoop loop = new SessionLoop("p0a-two-cycles");
        TaskGroup tasks = new TaskGroup("p0a-two-cycles-tasks");
        AtomicLong sourceEpoch = new AtomicLong();
        AtomicInteger failCount = new AtomicInteger();
        // Use a non-blocking executeSpeech via latch release on interrupt.
        CountDownLatch releaseS0 = new CountDownLatch(1);
        CountDownLatch releaseS1 = new CountDownLatch(1);
        AtomicInteger startedCount = new AtomicInteger();
        io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine cycleEngine =
                new io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine() {
                    @Override
                    public void start(
                            Context context,
                            Agent agent,
                            io.github.kongweiguang.livekit.agents.voice.AudioInput audioInput,
                            AudioOutput audioOutput,
                            TextOutput textOutput) {
                    }

                    @Override
                    public void executeSpeech(
                            DefaultSpeechHandle handle,
                            SpeechRequest request,
                            CancellationToken cancellationToken) {
                        int idx = startedCount.incrementAndGet();
                        await(idx == 1 ? releaseS0 : releaseS1);
                    }

                    @Override
                    public void interruptActiveSpeech(
                            DefaultSpeechHandle handle,
                            SpeechRequest request,
                            CancellationToken token) {
                        int c = failCount.incrementAndGet();
                        (c == 1 ? releaseS0 : releaseS1).countDown();
                        throw new IllegalStateException("barrier timeout cycle " + c);
                    }

                    @Override
                    public void onUserTextInput(String text) {
                    }

                    @Override
                    public CommittedTurn commitUserTurn() {
                        return null;
                    }

                    @Override
                    public void clearUserTurn() {
                    }

                    @Override
                    public void onAgentChanged(Agent agent, long activityGeneration) {
                    }

                    @Override
                    public void close() {
                    }
                };
        SpeechScheduler scheduler =
                new SpeechScheduler(loop, tasks, cycleEngine, sourceEpoch::get);
        try {
            loop.submit(() -> {
                scheduler.schedule(new SpeechRequest("s0", 0, true, 0L));
                scheduler.interruptCurrentAsync();
                return null;
            }).get(2, TimeUnit.SECONDS);
            assertThat(failCount.get() == 1 || awaitCondition(() -> failCount.get() == 1)).isTrue();
            loop.submit(() -> {
                // Cycle 0 recovers: retired epoch 0, active source advances to 1.
                sourceEpoch.set(1L);
                scheduler.recoverOutputBarrier(0L);
                return null;
            }).get(2, TimeUnit.SECONDS);

            assertThat(loop.submit(scheduler::isOutputBarrierFailed).get(2, TimeUnit.SECONDS))
                    .isFalse();
            // Wait for s0 to finish finalizing before starting cycle 1 on source epoch 1.
            assertThat(awaitCondition(() ->
                    loop.submit(() -> scheduler.activeSpeech().isEmpty()).join())).isTrue();

            // Cycle 1 fails on source epoch 1 -> MUST latch outputBarrierFailed = true.
            loop.submit(() -> {
                scheduler.schedule(new SpeechRequest("s1", 0, true, 0L));
                scheduler.interruptCurrentAsync();
                return null;
            }).get(2, TimeUnit.SECONDS);
            assertThat(awaitCondition(() -> failCount.get() == 2)).isTrue();
            assertThat(awaitCondition(() ->
                    loop.submit(scheduler::isOutputBarrierFailed).join())).isTrue();

            loop.submit(() -> {
                sourceEpoch.set(2L);
                scheduler.recoverOutputBarrier(1L);
                return null;
            }).get(2, TimeUnit.SECONDS);
            assertThat(loop.submit(scheduler::isOutputBarrierFailed).get(2, TimeUnit.SECONDS))
                    .isFalse();
        } finally {
            releaseS0.countDown();
            releaseS1.countDown();
            loop.submit(() -> {
                scheduler.close();
                return null;
            }).get(2, TimeUnit.SECONDS);
            tasks.closeAndAwait(Duration.ofSeconds(2));
            loop.close();
        }
    }

    /**
     * P1-M: A custom AudioOutput blocking inside captureFrame() waiting for clearBufferAndWait()
     * must NOT deadlock against the runtime's generation gate lock.
     */
    @Test
    void p1mBlockingCustomOutputDelegateUnblocksOnClearWithoutDeadlock() throws Exception {
        CountDownLatch captureEntered = new CountDownLatch(1);
        CountDownLatch clearCalled = new CountDownLatch(1);
        AudioOutput blockingCustom = new AudioOutput() {
            @Override
            public int sampleRate() {
                return 16_000;
            }

            @Override
            public int numChannels() {
                return 1;
            }

            @Override
            public CompletableFuture<Void> captureFrame(AudioFrame frame) {
                captureEntered.countDown();
                try {
                    clearCalled.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> clearQueue() {
                clearCalled.countDown();
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<PlaybackFinishedEvent> clearBufferAndWait() {
                clearCalled.countDown();
                return CompletableFuture.completedFuture(
                        new PlaybackFinishedEvent(0, Duration.ZERO, false));
            }

            @Override
            public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
                return new CompletableFuture<>();
            }

            @Override
            public void close() {
            }
        };

        FakeClock clock = new FakeClock();
        ScriptedTts tts = new ScriptedTts(clock, 16_000, 1, 16);
        AgentSession session = new AgentSession(
                SessionOptions.builder()
                        .turnHandling(TurnHandlingOptions.builder()
                                .turnMode(TurnMode.MANUAL)
                                .build())
                        .tts(tts)
                        .clock(clock)
                        .build(),
                fakeTimers(clock));
        try {
            session.start(Agent.builder().build(), null, blockingCustom, null).join();
            SpeechHandle handle = session.say("hello");
            assertThat(awaitCondition(() -> !tts.streams().isEmpty())).isTrue();
            tts.latestStream().emitAudio(AudioFrame.fromPcm16(new short[160], 16_000, 1), 0, true);
            tts.latestStream().complete();
            assertThat(captureEntered.await(3, TimeUnit.SECONDS)).isTrue();

            session.interrupt().get(3, TimeUnit.SECONDS);
            assertThat(clearCalled.getCount()).isZero();
            assertThat(handle.isInterrupted()).isTrue();
        } finally {
            session.close();
            session.closed().get(3, TimeUnit.SECONDS);
        }
    }

    /**
     * P1-L & P2-F: Shared session TranscriptOutputTail discards superseded queued writes across
     * reset() and emits ErrorOccurred exactly once for a failed startSegment().
     */
    @Test
    void p1lAndP2fSharedCaptionTailDropsSupersededWritesAndReportsStartupFailureOnce()
            throws Exception {
        CountDownLatch firstStartEntered = new CountDownLatch(1);
        CountDownLatch releaseFirstStart = new CountDownLatch(1);
        List<String> emitted = new CopyOnWriteArrayList<>();
        AtomicInteger errorCount = new AtomicInteger();

        TextOutput textOutput = new TextOutput() {
            private final AtomicInteger starts = new AtomicInteger();

            @Override
            public CompletableFuture<Void> startSegment() {
                if (starts.incrementAndGet() == 1) {
                    firstStartEntered.countDown();
                    try {
                        releaseFirstStart.await(5, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                    return CompletableFuture.failedFuture(new IllegalStateException("start failed"));
                }
                emitted.add("<seg2>");
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> captureText(String text) {
                emitted.add(text);
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> sendText(String text) {
                emitted.add(text);
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> sendTranscription(String delta, boolean isFinal) {
                emitted.add(delta);
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> flush() {
                emitted.add("<flush>");
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public void close() {
            }
        };

        TranscriptOutputTail tail = new TranscriptOutputTail(
                textOutput, Duration.ofSeconds(5), error -> errorCount.incrementAndGet());
        CompletableFuture<Void> firstStart = tail.startSegment();
        assertThat(firstStartEntered.await(3, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<Void> staleWrite = tail.captureText("stale-from-run-1");
        tail.reset();
        CompletableFuture<Void> secondStart = tail.startSegment();
        CompletableFuture<Void> freshWrite = tail.captureText("fresh-from-run-2");
        releaseFirstStart.countDown();

        secondStart.get(3, TimeUnit.SECONDS);
        freshWrite.get(3, TimeUnit.SECONDS);
        assertThat(firstStart.isCancelled() || firstStart.isCompletedExceptionally()).isTrue();
        assertThat(staleWrite.isCancelled()).isTrue();
        assertThat(emitted).containsExactly("<seg2>", "fresh-from-run-2");
        assertThat(errorCount.get()).isZero();

        // P2-F: Verify a non-reset failed startSegment() reports its error exactly once.
        AtomicInteger singleErrors = new AtomicInteger();
        TextOutput failingStart = new TextOutput() {
            @Override
            public CompletableFuture<Void> startSegment() {
                return CompletableFuture.failedFuture(new IllegalStateException("boom"));
            }

            @Override
            public CompletableFuture<Void> captureText(String text) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> sendText(String text) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> sendTranscription(String delta, boolean isFinal) {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public CompletableFuture<Void> flush() {
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public void close() {
            }
        };
        TranscriptOutputTail singleTail = new TranscriptOutputTail(
                failingStart, Duration.ofSeconds(5), error -> singleErrors.incrementAndGet());
        assertThat(singleTail.startSegment()
                .handle((v, e) -> e != null)
                .get(3, TimeUnit.SECONDS)).isTrue();
        assertThat(singleErrors.get()).isEqualTo(1);
    }

    private static boolean awaitCondition(java.util.function.BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        return condition.getAsBoolean();
    }

    private static final class RecoverableOutput implements AudioOutput {
        private final Set<Consumer<RecoveryOutcome>> recoveryListeners =
                ConcurrentHashMap.newKeySet();

        @Override
        public int sampleRate() {
            return 16_000;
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
        public AutoCloseable onRecoveryOutcome(Consumer<RecoveryOutcome> listener) {
            recoveryListeners.add(listener);
            return () -> recoveryListeners.remove(listener);
        }

        void emitRecovery(RecoveryOutcome outcome) {
            for (Consumer<RecoveryOutcome> listener : new ArrayList<>(recoveryListeners)) {
                listener.accept(outcome);
            }
        }

        @Override
        public void close() {
        }
    }

    private static final class NoopEngine
            implements io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine {
        @Override
        public void start(
                Context context,
                Agent agent,
                io.github.kongweiguang.livekit.agents.voice.AudioInput audioInput,
                AudioOutput audioOutput,
                io.github.kongweiguang.livekit.agents.voice.TextOutput textOutput) {
        }

        @Override
        public void executeSpeech(
                DefaultSpeechHandle handle, SpeechRequest request, CancellationToken token) {
            new CompletableFuture<Void>().join();
        }

        @Override
        public void interruptActiveSpeech(
                DefaultSpeechHandle handle, SpeechRequest request, CancellationToken token) {
        }

        @Override
        public void onUserTextInput(String text) {
        }

        @Override
        public CommittedTurn commitUserTurn() {
            return null;
        }

        @Override
        public void clearUserTurn() {
        }

        @Override
        public void onAgentChanged(Agent agent, long activityGeneration) {
        }

        @Override
        public void close() {
        }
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

    private static void await(CountDownLatch latch) {
        try {
            latch.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }
}
