/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.internal.concurrent.EventDispatcher;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionCloseCoordinator;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class SessionCloseCoordinatorTest {

    @Test
    void sessionClosedEventIsDeliveredBeforeClosedFutureCompletes() throws Exception {
        SessionLoop loop = new SessionLoop("close-coordinator-loop");
        EventDispatcher events = new EventDispatcher("close-coordinator-events");
        TaskGroup tasks = new TaskGroup("close-coordinator-tasks");
        AtomicReference<SessionCloseCoordinator> coordinatorRef = new AtomicReference<>();
        CountDownLatch delivered = new CountDownLatch(1);
        AtomicBoolean futureDoneDuringDelivery = new AtomicBoolean(true);
        events.onEvent(event -> {
            if (event instanceof SessionEvent.SessionClosed) {
                SessionCloseCoordinator coordinator = coordinatorRef.get();
                futureDoneDuringDelivery.set(coordinator != null && coordinator.closed().isDone());
                delivered.countDown();
            }
        });
        SessionCloseCoordinator coordinator = new SessionCloseCoordinator(
                "close-coordinator",
                loop,
                events,
                tasks,
                Duration.ofSeconds(2),
                new SessionCloseCoordinator.Owner() {
                    @Override
                    public void markClosing() {
                    }

                    @Override
                    public void closeOnLoop() {
                    }

                    @Override
                    public List<SessionCloseCoordinator.Resource> resources() {
                        return List.of();
                    }

                    @Override
                    public void reportError(Throwable failure) {
                        throw new AssertionError(failure);
                    }
                });
        coordinatorRef.set(coordinator);

        coordinator.close();
        coordinator.closed().join();

        assertThat(delivered.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(futureDoneDuringDelivery).isFalse();
        assertThat(coordinator.closed().isDone()).isTrue();
    }
}
