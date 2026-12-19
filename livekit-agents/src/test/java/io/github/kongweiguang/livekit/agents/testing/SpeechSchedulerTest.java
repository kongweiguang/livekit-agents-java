/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle.State;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechScheduler;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class SpeechSchedulerTest {
    private SessionLoop loop;
    private TaskGroup tasks;
    private BlockingEngine engine;
    private SpeechScheduler scheduler;

    @BeforeEach
    void setUp() {
        loop = new SessionLoop("scheduler-test", SessionLoopTest.fakeTimers(new FakeClock()));
        tasks = new TaskGroup("scheduler-tasks");
        engine = new BlockingEngine();
        scheduler = new SpeechScheduler(loop, tasks, engine);
    }

    @AfterEach
    void tearDown() {
        engine.releaseAll();
        if (loop != null) {
            try {
                loop.submit(() -> {
                    scheduler.close();
                    return null;
                }).join();
            } catch (RuntimeException ignored) {
                // A test may already have closed the loop while asserting rejection.
            }
        }
        if (tasks != null) {
            tasks.closeAndAwait(Duration.ofSeconds(1));
        }
        if (loop != null) {
            loop.close();
            loop.awaitTermination(Duration.ofSeconds(1));
        }
    }

    @Test
    void priorityOrderingAndFifoTieBreakingAreDeterministic() throws Exception {
        CountDownLatch blockerStarted = engine.expect("blocker");
        DefaultSpeechHandle blocker = schedule("blocker", 100, false);
        await(blockerStarted);
        CountDownLatch lowStarted = engine.expect("low");
        CountDownLatch equalAStarted = engine.expect("equal-a");
        CountDownLatch equalBStarted = engine.expect("equal-b");
        CountDownLatch highStarted = engine.expect("high");
        DefaultSpeechHandle low = schedule("low", 1, true);
        DefaultSpeechHandle equalA = schedule("equal-a", 5, true);
        DefaultSpeechHandle equalB = schedule("equal-b", 5, true);
        DefaultSpeechHandle high = schedule("high", 10, true);

        engine.release("blocker");
        await(highStarted);
        engine.release("high");
        await(equalAStarted);
        engine.release("equal-a");
        await(equalBStarted);
        engine.release("equal-b");
        await(lowStarted);
        engine.release("low");
        awaitDone(blocker, low, equalA, equalB, high);

        assertThat(engine.started()).containsExactly(
                "blocker", "high", "equal-a", "equal-b", "low");
        assertThat(low.state()).isEqualTo(State.COMPLETED);
        assertThat(high.state()).isEqualTo(State.COMPLETED);
    }

    @Test
    void higherPriorityPreemptionWaitsForOldEngineToExit() throws Exception {
        CountDownLatch lowStarted = engine.expect("low");
        DefaultSpeechHandle low = schedule("low", 1, true);
        await(lowStarted);
        CountDownLatch highStarted = engine.expect("high");

        DefaultSpeechHandle high = schedule("high", 10, true);
        low.awaitDone().join();
        loop.submit(() -> null).join();

        assertThat(low.state()).isEqualTo(State.INTERRUPTED);
        assertThat(highStarted.getCount()).isEqualTo(1);
        assertThat(loop.submit(scheduler::activeSpeech).join()).contains(low);

        engine.release("low");
        await(highStarted);
        assertThat(loop.submit(scheduler::activeSpeech).join()).contains(high);
        engine.release("high");
        awaitDone(low, high);
        assertThat(high.state()).isEqualTo(State.COMPLETED);
    }

    @Test
    void higherPriorityDoesNotPreemptUninterruptibleSpeech() throws Exception {
        CountDownLatch lowStarted = engine.expect("low");
        DefaultSpeechHandle low = schedule("low", 1, false);
        await(lowStarted);
        CountDownLatch highStarted = engine.expect("high");

        DefaultSpeechHandle high = schedule("high", 10, true);
        loop.submit(() -> null).join();

        assertThat(low.isDone()).isFalse();
        assertThat(highStarted.getCount()).isEqualTo(1);
        assertThat(loop.submit(scheduler::pendingCount).join()).isEqualTo(1);
        assertThat(loop.submit(scheduler::speechGeneration).join())
                .isEqualTo(low.generation());

        engine.release("low");
        await(highStarted);
        engine.release("high");
        awaitDone(low, high);
        assertThat(low.state()).isEqualTo(State.COMPLETED);
    }

    @Test
    void cancelPendingLeavesActiveSpeechRunning() throws Exception {
        CountDownLatch activeStarted = engine.expect("active");
        DefaultSpeechHandle active = schedule("active", 0, false);
        await(activeStarted);
        DefaultSpeechHandle pendingA = schedule("pending-a", 1, true);
        DefaultSpeechHandle pendingB = schedule("pending-b", 2, true);

        loop.submit(() -> {
            scheduler.cancelPending();
            return null;
        }).join();
        awaitDone(pendingA, pendingB);

        assertThat(pendingA.state()).isEqualTo(State.INTERRUPTED);
        assertThat(pendingB.state()).isEqualTo(State.INTERRUPTED);
        assertThat(active.isDone()).isFalse();
        engine.release("active");
        awaitDone(active);
        assertThat(active.state()).isEqualTo(State.COMPLETED);
    }

    @Test
    void awaitDoneCompletesEvenWhenCancellationHookIsSlow() throws Exception {
        CountDownLatch started = engine.expect("active");
        CountDownLatch hookEntered = new CountDownLatch(1);
        CountDownLatch hookRelease = new CountDownLatch(1);
        engine.blockCancellationHook(hookEntered, hookRelease);
        DefaultSpeechHandle handle = schedule("active", 0, true);
        await(started);
        Thread interrupter = Thread.ofVirtual().start(handle::interrupt);
        assertThat(hookEntered.await(1, TimeUnit.SECONDS)).isTrue();

        handle.awaitDone().join();

        assertThat(handle.state()).isEqualTo(State.INTERRUPTED);
        assertThat(interrupter.isAlive()).isTrue();
        hookRelease.countDown();
        interrupter.join();
        engine.release("active");
    }

    @Test
    void concurrentInterruptFailureAndCloseHaveOneTerminalOutcome() throws Exception {
        CountDownLatch started = engine.expect("active");
        DefaultSpeechHandle handle = schedule("active", 0, true);
        await(started);
        AtomicInteger winningTransitions = new AtomicInteger();
        List<Thread> callers = new java.util.ArrayList<>();
        for (int i = 0; i < 12; i++) {
            int index = i;
            Thread caller = Thread.ofVirtual().unstarted(() -> {
                if (index % 2 == 0) {
                    if (handle.interrupt()) {
                        winningTransitions.incrementAndGet();
                    }
                } else if (handle.fail(new IllegalStateException("expected-" + index))) {
                    winningTransitions.incrementAndGet();
                }
            });
            callers.add(caller);
            caller.start();
        }
        loop.submit(() -> {
            scheduler.close();
            scheduler.close();
            return null;
        }).join();
        for (Thread caller : callers) {
            caller.join();
        }
        handle.awaitDone().handle((ignored, failure) -> null).join();
        engine.release("active");

        assertThat(winningTransitions.get()).isLessThanOrEqualTo(1);
        assertThat(handle.isDone()).isTrue();
        assertThat(handle.state()).isIn(State.INTERRUPTED, State.FAILED);
        handle.awaitPlayout().handle((ignored, failure) -> null).get(1, TimeUnit.SECONDS);
        assertThat(handle.awaitPlayout()).isDone();
        assertThatThrownBy(() -> schedule("late", 0, true))
                .isInstanceOf(RuntimeException.class)
                .hasRootCauseInstanceOf(IllegalStateException.class);
    }

    @Test
    void outputBarrierFailureFencesSchedulingUntilRecovered() throws Exception {
        CountDownLatch started = engine.expect("failing");
        engine.failInterruptWith(new IllegalStateException("native captureFrame timeout"));
        DefaultSpeechHandle failing = schedule("failing", 0, true);
        await(started);

        CompletableFuture<Void> interruption = loop.submit(scheduler::interruptCurrentAsync).join();
        assertThat(interruption).isNotDone();
        engine.release("failing");
        assertThatThrownBy(interruption::join)
                .hasCauseInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> failing.awaitPlayout().join())
                .hasCauseInstanceOf(IllegalStateException.class);
        assertThat(loop.submit(scheduler::isOutputBarrierFailed).join()).isTrue();
        assertThatThrownBy(() -> schedule("blocked", 0, true))
                .hasRootCauseInstanceOf(IllegalStateException.class);

        engine.failInterruptWith(null);
        loop.submit(() -> {
            scheduler.recoverOutputBarrier();
            return null;
        }).join();
        assertThat(loop.submit(scheduler::isOutputBarrierFailed).join()).isFalse();

        CountDownLatch recoveredStarted = engine.expect("recovered");
        DefaultSpeechHandle recovered = schedule("recovered", 0, true);
        await(recoveredStarted);
        engine.release("recovered");
        awaitDone(recovered);
        assertThat(recovered.state()).isEqualTo(State.COMPLETED);
    }

    @Test
    void nonDestructivePausePreservesActiveSlotUntilRealInterruptOrResume() throws Exception {
        CountDownLatch firstStarted = engine.expect("first");
        DefaultSpeechHandle first = schedule("first", 1, true);
        await(firstStarted);
        CountDownLatch secondStarted = engine.expect("second");
        DefaultSpeechHandle second = schedule("second", 1, true);

        boolean paused = loop.submit(scheduler::pauseActive).join();
        assertThat(paused).isTrue();
        assertThat(first.state()).isEqualTo(State.PAUSED);
        assertThat(first.isPaused()).isTrue();
        assertThat(first.isDone()).isFalse();
        assertThat(first.isInterrupted()).isFalse();
        assertThat(first.isScheduled()).isTrue();
        assertThat(loop.submit(scheduler::activeSpeech).join()).contains(first);
        assertThat(secondStarted.getCount()).isEqualTo(1);

        boolean resumed = loop.submit(scheduler::resumeActive).join();
        assertThat(resumed).isTrue();
        assertThat(first.state()).isEqualTo(State.RUNNING);
        assertThat(first.isPaused()).isFalse();
        assertThat(secondStarted.getCount()).isEqualTo(1);

        assertThat(loop.submit(scheduler::pauseActive).join()).isTrue();
        assertThat(first.state()).isEqualTo(State.PAUSED);

        CompletableFuture<Void> interruption = loop.submit(scheduler::interruptCurrentAsync).join();
        assertThat(interruption).isNotDone();
        engine.release("first");
        interruption.get(1, TimeUnit.SECONDS);
        awaitDone(first);
        first.awaitPlayout().get(1, TimeUnit.SECONDS);
        assertThat(first.state()).isEqualTo(State.INTERRUPTED);

        await(secondStarted);
        engine.release("second");
        awaitDone(second);
        assertThat(second.state()).isEqualTo(State.COMPLETED);
    }

    @Test
    void p0dDequeuedSpeechCancellationDisposesUnclaimedResourcesUnconditionally()
            throws Exception {
        java.util.concurrent.atomic.AtomicBoolean textClosed =
                new java.util.concurrent.atomic.AtomicBoolean();
        java.util.concurrent.atomic.AtomicBoolean specClosed =
                new java.util.concurrent.atomic.AtomicBoolean();
        io.github.kongweiguang.livekit.agents.model.AsyncStream<String> textStream =
                new io.github.kongweiguang.livekit.agents.model.AsyncStream<>() {
                    private final io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel<String> ch =
                            new io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel<>(2);

                    @Override
                    public java.util.Optional<String> next() {
                        return ch.next();
                    }

                    @Override
                    public java.util.Optional<String> poll(Duration timeout) {
                        return ch.poll(timeout);
                    }

                    @Override
                    public boolean isEnded() {
                        return ch.isEnded();
                    }

                    @Override
                    public void close() {
                        textClosed.set(true);
                        ch.abort();
                    }
                };
        io.github.kongweiguang.livekit.agents.model.AsyncStream<
                io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk> specStream =
                new io.github.kongweiguang.livekit.agents.model.AsyncStream<>() {
                    private final io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel<
                            io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk> ch =
                            new io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel<>(2);

                    @Override
                    public java.util.Optional<io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk> next() {
                        return ch.next();
                    }

                    @Override
                    public java.util.Optional<io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk> poll(
                            Duration timeout) {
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
        SpeechRequest request = new SpeechRequest(
                "", textStream, 0, true, 1, true, Agent.builder().id("a").build(),
                null, specStream, null);

        CountDownLatch entered = engine.expect("");
        DefaultSpeechHandle handle = loop.submit(() -> scheduler.schedule(request)).join();
        await(entered);
        // Release without claiming streams (simulating cancellation before SpeechRun construction).
        engine.release("");
        awaitDone(handle);
        assertThat(textClosed.get()).isTrue();
        assertThat(specClosed.get()).isTrue();
    }

    private DefaultSpeechHandle schedule(String text, int priority, boolean allowInterruptions) {
        return loop.submit(() -> scheduler.schedule(
                new SpeechRequest(text, priority, allowInterruptions))).join();
    }

    /** Waits for normal or exceptional terminal completion without assuming which race won. */
    private static void awaitDone(DefaultSpeechHandle... handles) {
        for (DefaultSpeechHandle handle : handles) {
            handle.awaitDone().handle((ignored, failure) -> null).join();
        }
    }

    /** Uses a real latch bound rather than sleeps or timing-sensitive state polling. */
    private static void await(CountDownLatch latch) throws InterruptedException {
        assertThat(latch.await(1, TimeUnit.SECONDS)).isTrue();
    }

    /** Scriptable engine that keeps each speech active until its test explicitly releases it. */
    private static final class BlockingEngine implements TurnEngine {
        private final Map<String, CountDownLatch> expected = new ConcurrentHashMap<>();
        private final Map<String, CountDownLatch> releases = new ConcurrentHashMap<>();
        private final CopyOnWriteArrayList<String> started = new CopyOnWriteArrayList<>();
        private volatile CountDownLatch cancellationHookEntered;
        private volatile CountDownLatch cancellationHookRelease;
        private volatile RuntimeException interruptFailure;

        private void failInterruptWith(RuntimeException failure) {
            interruptFailure = failure;
        }

        private void blockCancellationHook(CountDownLatch entered, CountDownLatch release) {
            cancellationHookEntered = entered;
            cancellationHookRelease = release;
        }

        private CountDownLatch expect(String text) {
            CountDownLatch latch = new CountDownLatch(1);
            expected.put(text, latch);
            releases.put(text, new CountDownLatch(1));
            return latch;
        }

        private void release(String text) {
            releases.get(text).countDown();
        }

        private void releaseAll() {
            releases.values().forEach(CountDownLatch::countDown);
            CountDownLatch hookRelease = cancellationHookRelease;
            if (hookRelease != null) {
                hookRelease.countDown();
            }
        }

        private List<String> started() {
            return List.copyOf(started);
        }

        @Override
        public void start(
                Context context,
                Agent agent,
                AudioInput audioInput,
                AudioOutput audioOutput,
                TextOutput textOutput) {
        }

        @Override
        public void executeSpeech(
                DefaultSpeechHandle handle,
                SpeechRequest request,
                CancellationToken cancellationToken) {
            CountDownLatch hookEntered = cancellationHookEntered;
            CountDownLatch hookRelease = cancellationHookRelease;
            if (hookEntered != null && hookRelease != null) {
                cancellationToken.onCancel(() -> {
                    hookEntered.countDown();
                    boolean waiting = true;
                    while (waiting) {
                        try {
                            hookRelease.await();
                            waiting = false;
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            return;
                        }
                    }
                });
            }
            started.add(request.text());
            CountDownLatch startedLatch = expected.get(request.text());
            if (startedLatch != null) {
                startedLatch.countDown();
            }
            CountDownLatch release = releases.get(request.text());
            if (release != null) {
                boolean released = false;
                while (!released) {
                    try {
                        release.await();
                        released = true;
                    } catch (InterruptedException ignored) {
                        // The test controls actual engine exit independently of handle interruption.
                    }
                }
            }
        }

        @Override
        public void interruptActiveSpeech(
                DefaultSpeechHandle handle,
                SpeechRequest request,
                CancellationToken cancellationToken) {
            RuntimeException failure = interruptFailure;
            if (failure != null) {
                throw failure;
            }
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
}
