/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class FakeClockTest {

    @Test
    void advanceMovesBothClocksAndRunsTasksInDueOrder() {
        Instant start = Instant.parse("2026-01-01T00:00:00Z");
        FakeClock clock = new FakeClock(start);
        List<String> calls = new ArrayList<>();
        clock.schedule(Duration.ofSeconds(2), () -> calls.add("slow"));
        clock.schedule(Duration.ofSeconds(1), () -> calls.add("fast"));
        clock.schedule(Duration.ofSeconds(1), () -> calls.add("fast-2"));

        clock.advance(Duration.ofMillis(999));
        assertThat(calls).isEmpty();
        clock.advance(Duration.ofMillis(1));

        assertThat(calls).containsExactly("fast", "fast-2");
        assertThat(clock.instant()).isEqualTo(start.plusSeconds(1));
        assertThat(clock.nanoTime()).isEqualTo(Duration.ofSeconds(1).toNanos());
        assertThat(clock.pendingTaskCount()).isEqualTo(1);

        clock.advance(Duration.ofSeconds(1));
        assertThat(calls).containsExactly("fast", "fast-2", "slow");
        assertThat(clock.pendingTaskCount()).isZero();
    }

    @Test
    void callbackCanScheduleZeroDelayWorkInSameAdvance() {
        FakeClock clock = new FakeClock();
        List<String> calls = new ArrayList<>();
        clock.schedule(Duration.ofMillis(1), () -> {
            calls.add("outer");
            clock.schedule(Duration.ZERO, () -> calls.add("inner"));
        });

        clock.advance(Duration.ofMillis(1));

        assertThat(calls).containsExactly("outer", "inner");
        assertThat(clock.pendingTaskCount()).isZero();
    }

    @Test
    void cancelledTaskNeverRuns() {
        FakeClock clock = new FakeClock();
        AtomicInteger calls = new AtomicInteger();
        FakeClock.ScheduledTask task = clock.schedule(
                Duration.ofMillis(1), calls::incrementAndGet);

        assertThat(task.cancel()).isTrue();
        assertThat(task.cancel()).isFalse();
        clock.advance(Duration.ofMillis(1));

        assertThat(task.isCancelled()).isTrue();
        assertThat(task.isDone()).isFalse();
        assertThat(calls).hasValue(0);
        assertThat(clock.pendingTaskCount()).isZero();
    }

    @Test
    void taskFailureDoesNotSkipOtherDueTasks() {
        FakeClock clock = new FakeClock();
        AtomicInteger calls = new AtomicInteger();
        clock.schedule(Duration.ZERO, () -> {
            throw new IllegalStateException("expected");
        });
        clock.schedule(Duration.ZERO, calls::incrementAndGet);

        assertThatThrownBy(clock::runDueTasks)
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("expected");
        assertThat(calls).hasValue(1);
        assertThat(clock.pendingTaskCount()).isZero();
    }

    @Test
    void zoneViewSharesTimeAndScheduledTasks() {
        FakeClock clock = new FakeClock(Instant.EPOCH, ZoneOffset.UTC);
        FakeClock shanghai = clock.withZone(ZoneId.of("Asia/Shanghai"));
        AtomicInteger calls = new AtomicInteger();
        shanghai.schedule(Duration.ofSeconds(1), calls::incrementAndGet);

        clock.advance(Duration.ofSeconds(1));

        assertThat(calls).hasValue(1);
        assertThat(shanghai.instant()).isEqualTo(clock.instant());
        assertThat(shanghai.nanoTime()).isEqualTo(clock.nanoTime());
        assertThat(shanghai.getZone()).isEqualTo(ZoneId.of("Asia/Shanghai"));
    }

    @Test
    void negativeTimeAndDelaysAreRejected() {
        FakeClock clock = new FakeClock();

        assertThatThrownBy(() -> clock.advance(Duration.ofNanos(-1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> clock.schedule(Duration.ofNanos(-1), () -> { }))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
