/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

/** Programmable LLM whose independent calls can complete in any order. */
public final class ScriptedLlm implements Llm {
    private final FakeClock clock;
    private final int streamCapacity;
    private final CopyOnWriteArrayList<Call> calls = new CopyOnWriteArrayList<>();

    public ScriptedLlm(FakeClock clock) {
        this(clock, 16);
    }

    public ScriptedLlm(FakeClock clock, int streamCapacity) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.streamCapacity = streamCapacity;
    }

    @Override
    public ScriptedAsyncStream<LlmChunk> chat(
            LlmRequest request, CancellationToken cancellationToken) {
        Call call = new Call(clock, streamCapacity, request, cancellationToken);
        calls.add(call);
        return call.stream();
    }

    public Call latestCall() {
        if (calls.isEmpty()) {
            throw new NoSuchElementException("No LLM call has been started");
        }
        return calls.getLast();
    }

    public List<Call> calls() {
        return List.copyOf(calls);
    }

    public static final class Call {
        private final LlmRequest request;
        private final CancellationToken cancellationToken;
        private final Instant createdAt;
        private final ScriptedStreamSupport<LlmChunk> support;

        private Call(
                FakeClock clock,
                int capacity,
                LlmRequest request,
                CancellationToken cancellationToken) {
            this.request = Objects.requireNonNull(request, "request");
            this.cancellationToken = Objects.requireNonNull(cancellationToken, "cancellationToken");
            this.createdAt = clock.instant();
            this.support = new ScriptedStreamSupport<>(clock, capacity, cancellationToken);
        }

        public LlmRequest request() {
            return request;
        }

        public CancellationToken cancellationToken() {
            return cancellationToken;
        }

        public Instant createdAt() {
            return createdAt;
        }

        public ScriptedAsyncStream<LlmChunk> stream() {
            return support.stream();
        }

        public void emit(LlmChunk chunk) {
            support.emit(Objects.requireNonNull(chunk, "chunk"));
        }

        public FakeClock.ScheduledTask scheduleEmit(Duration delay, LlmChunk chunk) {
            return support.scheduleEmit(delay, Objects.requireNonNull(chunk, "chunk"));
        }

        public void fail(Throwable cause) {
            support.fail(cause);
        }

        public FakeClock.ScheduledTask scheduleFailure(Duration delay, Throwable cause) {
            return support.scheduleFailure(delay, cause);
        }

        public void complete() {
            support.complete();
        }

        public void close() {
            support.close();
        }

        public boolean isCancelled() {
            return support.isCancelled();
        }

        public boolean isClosed() {
            return support.isClosed();
        }

        public int lateCallbackCount() {
            return support.lateCallbackCount();
        }

        public void awaitBlockedProducer() {
            support.awaitBlockedProducer();
        }
    }
}
