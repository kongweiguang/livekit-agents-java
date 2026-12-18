/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

/** Scripted synchronous EOU detector with clock-gated responses and cancellation wakeup. */
public final class ScriptedTurnDetector implements TurnDetector {
    private final FakeClock clock;
    private final ArrayDeque<Step> steps = new ArrayDeque<>();
    private final CopyOnWriteArrayList<Call> calls = new CopyOnWriteArrayList<>();

    public ScriptedTurnDetector(FakeClock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    public void enqueue(double probability) {
        validateProbability(probability);
        synchronized (steps) {
            steps.addLast((call, token) -> probability);
        }
    }

    public void enqueueError(Throwable failure) {
        Objects.requireNonNull(failure, "failure");
        synchronized (steps) {
            steps.addLast((call, token) -> {
                throw failure;
            });
        }
    }

    /** Returns the scheduled release task; cancellation also releases a waiting prediction. */
    public FakeClock.ScheduledTask enqueueDelayed(Duration delay, double probability) {
        validateProbability(probability);
        CountDownLatch release = new CountDownLatch(1);
        FakeClock.ScheduledTask task = clock.schedule(delay, release::countDown);
        synchronized (steps) {
            steps.addLast((call, token) -> {
                call.waitLatch = release;
                if (token.isCancelled()) {
                    release.countDown();
                }
                release.await();
                token.throwIfCancelled();
                return probability;
            });
        }
        return task;
    }

    @Override
    public double predictEndOfTurn(
            ChatContext chatContext, String language, CancellationToken cancellationToken) {
        Objects.requireNonNull(chatContext, "chatContext");
        Objects.requireNonNull(language, "language");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        Call call = new Call(clock.instant(), chatContext, language, cancellationToken);
        calls.add(call);
        CancellationToken.Registration registration = cancellationToken.onCancel(call::cancel);
        try {
            Step step;
            synchronized (steps) {
                step = steps.pollFirst();
            }
            if (step == null) {
                throw new IllegalStateException("No scripted turn-detector response");
            }
            double result = step.run(call, cancellationToken);
            cancellationToken.throwIfCancelled();
            validateProbability(result);
            return result;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Turn detection interrupted");
        } catch (Throwable failure) {
            if (failure instanceof RuntimeException exception) {
                throw exception;
            }
            if (failure instanceof Error error) {
                throw error;
            }
            throw new CompletionException(failure);
        } finally {
            registration.close();
            call.waitLatch = null;
        }
    }

    public List<Call> calls() {
        return List.copyOf(calls);
    }

    public int pendingStepCount() {
        synchronized (steps) {
            return steps.size();
        }
    }

    public long cancelledCallCount() {
        return calls.stream().filter(Call::isCancelled).count();
    }

    private static void validateProbability(double probability) {
        if (!Double.isFinite(probability) || probability < 0.0 || probability > 1.0) {
            throw new IllegalArgumentException("probability must be between 0.0 and 1.0");
        }
    }

    @FunctionalInterface
    private interface Step {
        double run(Call call, CancellationToken cancellationToken) throws Throwable;
    }

    public static final class Call {
        private final Instant createdAt;
        private final ChatContext chatContext;
        private final String language;
        private final CancellationToken cancellationToken;
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private volatile CountDownLatch waitLatch;

        private Call(
                Instant createdAt,
                ChatContext chatContext,
                String language,
                CancellationToken cancellationToken) {
            this.createdAt = createdAt;
            this.chatContext = chatContext;
            this.language = language;
            this.cancellationToken = cancellationToken;
        }

        public Instant createdAt() {
            return createdAt;
        }

        public ChatContext chatContext() {
            return chatContext;
        }

        public String language() {
            return language;
        }

        public CancellationToken cancellationToken() {
            return cancellationToken;
        }

        public boolean isCancelled() {
            return cancelled.get();
        }

        private void cancel() {
            cancelled.set(true);
            CountDownLatch latch = waitLatch;
            if (latch != null) {
                latch.countDown();
            }
        }
    }
}
