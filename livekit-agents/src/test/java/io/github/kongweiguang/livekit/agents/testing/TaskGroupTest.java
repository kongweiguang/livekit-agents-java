/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class TaskGroupTest {

    @Test
    void spawnRunsNamedVirtualThreadAndCompletes() {
        TaskGroup group = new TaskGroup("test-group");
        AtomicBoolean virtual = new AtomicBoolean();
        AtomicBoolean named = new AtomicBoolean();

        TaskGroup.Task task = group.spawn("worker", token -> {
            virtual.set(Thread.currentThread().isVirtual());
            named.set(Thread.currentThread().getName().startsWith("test-group-worker-"));
        });
        task.completion().join();

        assertThat(virtual).isTrue();
        assertThat(named).isTrue();
        assertThat(task.isDone()).isTrue();
        assertThat(group.liveTaskCount()).isZero();
        group.close();
    }

    @Test
    void completionJoinAlwaysObservesTaskRemovedFromLiveSet() {
        TaskGroup group = new TaskGroup("stress-group");
        for (int i = 0; i < 500; i++) {
            TaskGroup.Task task = group.spawn("rapid", token -> { });
            task.completion().join();
            assertThat(group.liveTaskCount()).isZero();
        }
        group.close();
    }

    @Test
    void taskCancellationFiresChildHookAndInterruptsWait() throws Exception {
        TaskGroup group = new TaskGroup("cancel-group");
        CountDownLatch hook = new CountDownLatch(1);
        CountDownLatch entered = new CountDownLatch(1);
        TaskGroup.Task task = group.spawn("blocked", token -> {
            token.onCancel(hook::countDown);
            entered.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue();

        task.cancel();
        task.completion().join();

        assertThat(hook.await(0, TimeUnit.SECONDS)).isTrue();
        assertThat(task.token().isCancelled()).isTrue();
        assertThat(group.liveTaskCount()).isZero();
        group.close();
    }

    @Test
    void closeAndAwaitDrainsAllCooperativeTasksWithinBound() {
        TaskGroup group = new TaskGroup("bounded-group");
        int taskCount = 32;
        CountDownLatch entered = new CountDownLatch(taskCount);
        AtomicInteger cancelled = new AtomicInteger();
        List<TaskGroup.Task> tasks = new ArrayList<>();
        for (int i = 0; i < taskCount; i++) {
            tasks.add(group.spawn("cooperative", token -> {
                token.onCancel(cancelled::incrementAndGet);
                entered.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }));
        }
        try {
            assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }

        boolean drained = group.closeAndAwait(Duration.ofSeconds(1));

        assertThat(drained).isTrue();
        assertThat(cancelled).hasValue(taskCount);
        assertThat(group.liveTaskCount()).isZero();
        assertThat(tasks).allMatch(TaskGroup.Task::isDone);
    }

    @Test
    void closeDeadlineIncludesBlockingCancellationHooks() throws Exception {
        TaskGroup group = new TaskGroup("hook-deadline");
        CountDownLatch taskEntered = new CountDownLatch(1);
        CountDownLatch hookEntered = new CountDownLatch(1);
        CountDownLatch hookRelease = new CountDownLatch(1);
        group.spawn("blocked", token -> {
            token.onCancel(() -> {
                hookEntered.countDown();
                try {
                    hookRelease.await();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            });
            taskEntered.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(taskEntered.await(1, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<Boolean> close = CompletableFuture.supplyAsync(
                () -> group.closeAndAwait(Duration.ofMillis(20)));
        assertThat(hookEntered.await(1, TimeUnit.SECONDS)).isTrue();

        try {
            assertThat(close.get(1, TimeUnit.SECONDS)).isFalse();
        } finally {
            hookRelease.countDown();
        }
        assertThat(group.closeAndAwait(Duration.ofSeconds(1))).isTrue();
        assertThat(group.liveTaskCount()).isZero();
    }

    @Test
    void closeAndAwaitCancelsTokenBeforeInterruptingTask() throws Exception {
        TaskGroup group = new TaskGroup("ordered-cancel");
        CountDownLatch entered = new CountDownLatch(1);
        AtomicBoolean cancelledBeforeInterrupt = new AtomicBoolean();
        group.spawn("waiter", token -> {
            entered.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException interrupted) {
                cancelledBeforeInterrupt.set(token.isCancelled());
                Thread.currentThread().interrupt();
            }
        });
        assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue();

        assertThat(group.closeAndAwait(Duration.ofSeconds(1))).isTrue();

        assertThat(cancelledBeforeInterrupt).isTrue();
    }

    @Test
    void alreadyCancelledParentConstructsClosedGroupWithoutNullCallback() {
        CancellationToken.Source parent = CancellationToken.source();
        parent.cancel();

        TaskGroup group = new TaskGroup("already-cancelled", parent);

        assertThat(group.isClosed()).isTrue();
        assertThat(group.liveTaskCount()).isZero();
        assertThat(group.closeAndAwait(Duration.ofSeconds(1))).isTrue();
        org.assertj.core.api.Assertions.assertThatThrownBy(
                        () -> group.spawn("late", token -> { }))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void hugeCloseTimeoutSaturatesWithoutOverflow() {
        TaskGroup group = new TaskGroup("huge-timeout");
        assertThat(group.closeAndAwait(Duration.ofDays(1_000_000))).isTrue();
    }

    @Test
    void parentCancellationClosesGroupAndPropagatesToChildren() throws Exception {
        CancellationToken.Source parent = CancellationToken.source();
        TaskGroup group = new TaskGroup("child-group", parent);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch hook = new CountDownLatch(1);
        TaskGroup.Task task = group.spawn("child", token -> {
            token.onCancel(hook::countDown);
            entered.countDown();
            try {
                new CountDownLatch(1).await();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        });
        assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue();

        parent.cancel();
        task.completion().join();

        assertThat(hook.await(0, TimeUnit.SECONDS)).isTrue();
        assertThat(task.token().isCancelled()).isTrue();
        assertThat(group.closeAndAwait(Duration.ofSeconds(1))).isTrue();
    }
}
