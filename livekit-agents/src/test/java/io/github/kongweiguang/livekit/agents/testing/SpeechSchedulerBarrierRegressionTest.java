/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;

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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Regression coverage for scheduler commit-drain and interrupted playout barrier futures. */
@Timeout(10)
class SpeechSchedulerBarrierRegressionTest {
    private SessionLoop loop;
    private TaskGroup tasks;

    @BeforeEach
    void setUp() {
        loop = new SessionLoop("scheduler-barrier-test",
                SessionLoopTest.fakeTimers(new FakeClock()));
        tasks = new TaskGroup("scheduler-barrier-tasks");
    }

    @AfterEach
    void tearDown() {
        if (loop != null) {
            try {
                loop.submit(() -> null).join();
            } catch (IllegalStateException ignored) {
                // Loop may be closed by an earlier cleanup path.
            }
            loop.close();
            loop.awaitTermination(Duration.ofSeconds(1));
        }
        tasks.closeAndAwait(Duration.ofSeconds(1));
    }

    @Test
    void interruptAllWaitsForMarkedCompletedTaskCommitBeforeReturning() throws Exception {
        MarkedCompletedEngine engine = new MarkedCompletedEngine();
        SpeechScheduler scheduler = new SpeechScheduler(loop, tasks, engine);
        try {
            DefaultSpeechHandle handle = loop.submit(() -> scheduler.schedule(
                    new SpeechRequest("commit", 0, true))).join();
            assertThat(engine.markCompletedEntered.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(handle.state()).isEqualTo(State.COMPLETED);
            assertThat(handle.awaitDone()).isNotDone();

            CompletableFuture<Void> interruptAll =
                    loop.submit(scheduler::interruptAllAsync).join();
            assertThat(interruptAll).isNotDone();
            assertThat(engine.interruptActiveSpeechCalls).isZero();

            engine.releaseCommit.countDown();
            interruptAll.get(3, TimeUnit.SECONDS);
            handle.awaitDone().get(3, TimeUnit.SECONDS);
            handle.awaitPlayout().get(3, TimeUnit.SECONDS);
            assertThat(handle.isInterrupted()).isFalse();
            assertThat(handle.state()).isEqualTo(State.COMPLETED);
        } finally {
            engine.releaseCommit.countDown();
            loop.submit(() -> {
                scheduler.close();
                return null;
            }).join();
        }
    }

    @Test
    void interruptedHandlePlayoutCompletesOnlyAfterEngineBarrier() throws Exception {
        BarrierEngine engine = new BarrierEngine();
        SpeechScheduler scheduler = new SpeechScheduler(loop, tasks, engine);
        try {
            DefaultSpeechHandle handle = loop.submit(() -> scheduler.schedule(
                    new SpeechRequest("barrier", 0, true))).join();
            assertThat(engine.started.await(1, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<Void> interruption =
                    loop.submit(scheduler::interruptCurrentAsync).join();
            assertThat(engine.barrierEntered.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(handle.isInterrupted()).isTrue();
            assertThat(handle.awaitDone().isDone()).isTrue();
            assertThat(handle.awaitPlayout()).isNotDone();
            assertThat(interruption).isNotDone();

            engine.releaseBarrier.countDown();
            interruption.get(3, TimeUnit.SECONDS);
            handle.awaitPlayout().get(3, TimeUnit.SECONDS);
        } finally {
            engine.releaseBarrier.countDown();
            loop.submit(() -> {
                scheduler.close();
                return null;
            }).join();
        }
    }

    @Test
    void directHandleInterruptBeforeExecutionExitsStillRunsOutputBarrierBeforeNextSpeech()
            throws Exception {
        OrderedBarrierEngine engine = new OrderedBarrierEngine();
        SpeechScheduler scheduler = new SpeechScheduler(loop, tasks, engine);
        try {
            DefaultSpeechHandle first = loop.submit(() -> scheduler.schedule(
                    new SpeechRequest("first", 0, true))).join();
            assertThat(engine.firstStarted.await(1, TimeUnit.SECONDS)).isTrue();
            DefaultSpeechHandle second = loop.submit(() -> scheduler.schedule(
                    new SpeechRequest("second", 0, true))).join();

            /*
             * Trigger handle.interrupt() directly off-loop while letting executeSpeech exit
             * immediately; the scheduler must keep the active slot and run interruptActiveSpeech
             * before pumping the queued speech.
             */
            assertThat(first.interrupt()).isTrue();
            assertThat(engine.firstExited.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(engine.barrierEntered.await(1, TimeUnit.SECONDS)).isTrue();
            loop.submit(() -> null).join();

            assertThat(loop.submit(scheduler::activeSpeech).join()).contains(first);
            assertThat(first.awaitPlayout()).isNotDone();
            assertThat(engine.secondStarted.getCount()).isEqualTo(1);

            engine.releaseBarrier.countDown();
            first.awaitPlayout().get(3, TimeUnit.SECONDS);
            assertThat(engine.secondStarted.await(1, TimeUnit.SECONDS)).isTrue();
            second.awaitDone().get(3, TimeUnit.SECONDS);
            assertThat(second.state()).isEqualTo(State.COMPLETED);
        } finally {
            engine.releaseBarrier.countDown();
            loop.submit(() -> {
                scheduler.close();
                return null;
            }).join();
        }
    }

    @Test
    void rejectedUnpublishedCompletionAfterInterruptAllStillRunsOutputBarrier() throws Exception {
        RejectedCompletionBarrierEngine engine = new RejectedCompletionBarrierEngine();
        SpeechScheduler scheduler = new SpeechScheduler(loop, tasks, engine);
        try {
            DefaultSpeechHandle handle = loop.submit(() -> scheduler.schedule(
                    new SpeechRequest("fenced", 0, true))).join();
            assertThat(engine.markCompletedEntered.await(1, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<Void> interruptAll =
                    loop.submit(scheduler::interruptAllAsync).join();
            assertThat(interruptAll).isNotDone();

            engine.releaseRejection.countDown();
            assertThat(engine.barrierEntered.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(interruptAll).isNotDone();

            engine.releaseBarrier.countDown();
            interruptAll.get(3, TimeUnit.SECONDS);
            handle.awaitDone().get(3, TimeUnit.SECONDS);
            handle.awaitPlayout().get(3, TimeUnit.SECONDS);
            assertThat(handle.state()).isEqualTo(State.INTERRUPTED);
            assertThat(engine.interruptActiveSpeechCalls).isEqualTo(1);
        } finally {
            engine.releaseRejection.countDown();
            engine.releaseBarrier.countDown();
            loop.submit(() -> {
                scheduler.close();
                return null;
            }).join();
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

    /** Engine that stamps completion before a slow commit and publishes only after release. */
    private static final class MarkedCompletedEngine implements TurnEngine {
        private final CountDownLatch markCompletedEntered = new CountDownLatch(1);
        private final CountDownLatch releaseCommit = new CountDownLatch(1);
        private volatile int interruptActiveSpeechCalls;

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
            handle.markCompleted();
            markCompletedEntered.countDown();
            awaitUninterruptibly(releaseCommit);
            handle.publishCompleted();
        }

        @Override
        public void interruptActiveSpeech(
                DefaultSpeechHandle handle,
                SpeechRequest request,
                CancellationToken cancellationToken) {
            interruptActiveSpeechCalls++;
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

    /** Engine whose interruption callback blocks until the test releases the output barrier. */
    private static final class BarrierEngine implements TurnEngine {
        private final CountDownLatch started = new CountDownLatch(1);
        private final CountDownLatch barrierEntered = new CountDownLatch(1);
        private final CountDownLatch releaseBarrier = new CountDownLatch(1);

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
            started.countDown();
            CountDownLatch cancelled = new CountDownLatch(1);
            cancellationToken.onCancel(cancelled::countDown);
            awaitUninterruptibly(cancelled);
        }

        @Override
        public void interruptActiveSpeech(
                DefaultSpeechHandle handle,
                SpeechRequest request,
                CancellationToken cancellationToken) {
            barrierEntered.countDown();
            awaitUninterruptibly(releaseBarrier);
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

    /** Engine verifying direct handle.interrupt() waits for the barrier before pumping queued work. */
    private static final class OrderedBarrierEngine implements TurnEngine {
        private final CountDownLatch firstStarted = new CountDownLatch(1);
        private final CountDownLatch firstExited = new CountDownLatch(1);
        private final CountDownLatch barrierEntered = new CountDownLatch(1);
        private final CountDownLatch releaseBarrier = new CountDownLatch(1);
        private final CountDownLatch secondStarted = new CountDownLatch(1);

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
            if ("first".equals(request.text())) {
                firstStarted.countDown();
                CountDownLatch cancelled = new CountDownLatch(1);
                cancellationToken.onCancel(cancelled::countDown);
                awaitUninterruptibly(cancelled);
                firstExited.countDown();
            } else if ("second".equals(request.text())) {
                secondStarted.countDown();
            }
        }

        @Override
        public void interruptActiveSpeech(
                DefaultSpeechHandle handle,
                SpeechRequest request,
                CancellationToken cancellationToken) {
            barrierEntered.countDown();
            awaitUninterruptibly(releaseBarrier);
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

    /** Engine that marks COMPLETED then rejects to INTERRUPTED while an interruptAll wait is pending. */
    private static final class RejectedCompletionBarrierEngine implements TurnEngine {
        private final CountDownLatch markCompletedEntered = new CountDownLatch(1);
        private final CountDownLatch releaseRejection = new CountDownLatch(1);
        private final CountDownLatch barrierEntered = new CountDownLatch(1);
        private final CountDownLatch releaseBarrier = new CountDownLatch(1);
        private volatile int interruptActiveSpeechCalls;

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
            handle.markCompleted();
            markCompletedEntered.countDown();
            awaitUninterruptibly(releaseRejection);
            handle.rejectUnpublishedCompletion();
        }

        @Override
        public void interruptActiveSpeech(
                DefaultSpeechHandle handle,
                SpeechRequest request,
                CancellationToken cancellationToken) {
            interruptActiveSpeechCalls++;
            barrierEntered.countDown();
            awaitUninterruptibly(releaseBarrier);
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
