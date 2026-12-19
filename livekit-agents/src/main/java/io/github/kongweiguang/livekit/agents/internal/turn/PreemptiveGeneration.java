/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.SpeculativeLlm;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Coordinates side-effect-free speculative LLM pre-generation before formal user-turn commit.
 *
 * <p>Pre-generation is gated strictly on {@code turnHandling.preemptiveGeneration() == true}, an
 * effective {@link SpeculativeLlm} provider, and an absent {@code agent.llmNode()}. Output chunks
 * are buffered into a bounded {@link AsyncChannel} so zero {@link ChatContext} writes, zero audio
 * or caption emissions, and zero tool side effects occur before commit. On commit, the stream is
 * reused only when {@link ReplySnapshot} matches exactly; any divergence, stale notification, or
 * handoff cancels and discards the active attempt immediately.
 */
public final class PreemptiveGeneration implements AutoCloseable {
    private static final int DEFAULT_BUFFER_CAPACITY = 256;

    private final TaskGroup tasks;
    private final int bufferCapacity;
    private final ReentrantLock lock = new ReentrantLock();
    private Attempt active;
    private boolean closed;

    /** Creates a coordinator using the default bounded chunk buffer. */
    public PreemptiveGeneration(TaskGroup tasks) {
        this(tasks, DEFAULT_BUFFER_CAPACITY);
    }

    /** Creates a coordinator with an explicit positive chunk-buffer bound. */
    public PreemptiveGeneration(TaskGroup tasks, int bufferCapacity) {
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        if (bufferCapacity <= 0) {
            throw new IllegalArgumentException("bufferCapacity must be positive");
        }
        this.bufferCapacity = bufferCapacity;
    }

    /** Returns whether speculative pre-generation is permitted for this agent and provider set. */
    public static boolean isEligible(Agent agent, ProviderSet providers) {
        return agent != null
                && providers != null
                && providers.turnHandling().preemptiveGeneration()
                && providers.llm() instanceof SpeculativeLlm
                && agent.llmNode().isEmpty();
    }

    /**
     * Starts or retains a speculative completion matching the supplied candidate snapshot.
     *
     * <p>When an identical snapshot is already running (for example, a {@code FINAL_TRANSCRIPT}
     * confirming an earlier {@code PREFLIGHT_TRANSCRIPT}), the active attempt is kept alive to
     * avoid redundant model calls.
     */
    public void start(
            TurnController.PreemptiveGenerationEvent event,
            Agent agent,
            ProviderSet providers,
            ChatContext baseChatContext,
            long activityGeneration) {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(agent, "agent");
        Objects.requireNonNull(providers, "providers");
        Objects.requireNonNull(baseChatContext, "baseChatContext");
        if (!isEligible(agent, providers)) {
            cancel();
            return;
        }
        String transcript = event.transcript();
        if (transcript == null || transcript.isBlank()) {
            return;
        }
        SpeculativeLlm speculativeLlm = (SpeculativeLlm) providers.llm();
        ReplySnapshot snapshot = new ReplySnapshot(
                event.turnId(), activityGeneration, agent.id(), transcript, baseChatContext);

        Attempt cancelled = null;
        Attempt attempt = null;
        lock.lock();
        try {
            if (closed) {
                return;
            }
            if (active != null
                    && !active.cancelled.get()
                    && active.snapshot.matches(
                            activityGeneration, agent.id(), transcript, baseChatContext)) {
                return;
            }
            cancelled = active;
            attempt = new Attempt(snapshot, bufferCapacity);
            active = attempt;
        } finally {
            lock.unlock();
        }
        if (cancelled != null) {
            cancelled.cancel();
        }
        spawnAttempt(attempt, speculativeLlm, agent);
    }

    /** Cancels the active speculative attempt when a newer interim invalidates its turn. */
    public void onStale(TurnController.PreemptiveStaleEvent event) {
        Objects.requireNonNull(event, "event");
        Attempt toCancel = null;
        lock.lock();
        try {
            if (active != null && active.snapshot.turnId() == event.turnId()) {
                toCancel = active;
                active = null;
            }
        } finally {
            lock.unlock();
        }
        if (toCancel != null) {
            toCancel.cancel();
        }
    }

    /**
     * Atomically detaches and returns the speculative chunk stream when its snapshot matches the
     * formal commit inputs; otherwise cancels and discards the stale attempt.
     */
    public Optional<AsyncStream<LlmChunk>> consumeIfMatching(
            long activityGeneration,
            String agentId,
            String transcript,
            ChatContext baseChatContext) {
        Objects.requireNonNull(agentId, "agentId");
        Objects.requireNonNull(transcript, "transcript");
        Objects.requireNonNull(baseChatContext, "baseChatContext");
        Attempt detached;
        boolean matched;
        lock.lock();
        try {
            detached = active;
            active = null;
            matched = detached != null
                    && !detached.cancelled.get()
                    && detached.snapshot.matches(
                            activityGeneration, agentId, transcript, baseChatContext);
        } finally {
            lock.unlock();
        }
        if (detached == null) {
            return Optional.empty();
        }
        if (!matched) {
            detached.cancel();
            return Optional.empty();
        }
        return Optional.of(detached.view);
    }

    /** Cancels and discards any active speculative attempt without closing the coordinator. */
    public void cancel() {
        Attempt toCancel;
        lock.lock();
        try {
            toCancel = active;
            active = null;
        } finally {
            lock.unlock();
        }
        if (toCancel != null) {
            toCancel.cancel();
        }
    }

    /** Permanently stops accepting new attempts and cancels any in-flight speculative stream. */
    @Override
    public void close() {
        Attempt toCancel;
        lock.lock();
        try {
            closed = true;
            toCancel = active;
            active = null;
        } finally {
            lock.unlock();
        }
        if (toCancel != null) {
            toCancel.cancel();
        }
    }

    private void spawnAttempt(Attempt attempt, SpeculativeLlm llm, Agent agent) {
        LlmRequest request = buildSpeculativeRequest(agent, attempt.snapshot, attempt.source);
        try {
            tasks.spawn("preemptive-llm-" + attempt.snapshot.turnId(), taskToken -> {
                CancellationToken.Registration reg = taskToken.onCancel(attempt::cancel);
                AsyncStream<LlmChunk> stream = null;
                try {
                    if (attempt.cancelled.get() || attempt.source.isCancelled()) {
                        return;
                    }
                    stream = Objects.requireNonNull(
                            llm.prepareSpeculative(request, attempt.source),
                            "speculativeLlm.prepareSpeculative() returned null");
                    attempt.attachUpstream(stream);
                    while (!attempt.cancelled.get() && !attempt.source.isCancelled()) {
                        Optional<LlmChunk> next = stream.next();
                        if (next.isEmpty()) {
                            attempt.buffer.complete();
                            return;
                        }
                        attempt.buffer.send(next.get(), attempt.source);
                    }
                } catch (CancellationException cancelled) {
                    attempt.buffer.abort();
                } catch (Throwable failure) {
                    if (!attempt.cancelled.get() && !attempt.source.isCancelled()) {
                        attempt.buffer.fail(Exceptions.unwrap(failure));
                    } else {
                        attempt.buffer.abort();
                    }
                } finally {
                    reg.close();
                    closeQuietly(stream);
                }
            });
        } catch (Throwable failure) {
            attempt.cancel();
        }
    }

    /** Builds a request copy containing instructions and speculative user text without mutating history. */
    private static LlmRequest buildSpeculativeRequest(
            Agent agent, ReplySnapshot snapshot, CancellationToken cancellationToken) {
        List<ChatItem> baseItems = snapshot.chatContext().items();
        boolean hasInstructions = !agent.instructions().isBlank();
        List<ChatItem> items = new ArrayList<>(baseItems.size() + (hasInstructions ? 2 : 1));
        if (hasInstructions) {
            items.add(ChatMessage.system(agent.instructions()));
        }
        items.addAll(baseItems);
        items.add(ChatMessage.user(snapshot.transcript()));
        return new LlmRequest(new ChatContext(items), cancellationToken);
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable ignored) {
            // Speculative teardown is best-effort.
        }
    }

    /** One cancellable speculative LLM stream backed by a bounded replayable channel. */
    private static final class Attempt {
        private final ReplySnapshot snapshot;
        private final CancellationToken.Source source = CancellationToken.source();
        private final AsyncChannel<LlmChunk> buffer;
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final ReentrantLock upstreamLock = new ReentrantLock();
        private AsyncStream<LlmChunk> upstream;
        private final AsyncStream<LlmChunk> view;

        private Attempt(ReplySnapshot snapshot, int capacity) {
            this.snapshot = snapshot;
            this.buffer = new AsyncChannel<>(capacity);
            this.view = new SpeculativeStreamView(this);
        }

        private void attachUpstream(AsyncStream<LlmChunk> stream) {
            boolean closeNow;
            upstreamLock.lock();
            try {
                closeNow = cancelled.get();
                if (!closeNow) {
                    upstream = stream;
                }
            } finally {
                upstreamLock.unlock();
            }
            if (closeNow) {
                closeQuietly(stream);
            }
        }

        private void cancel() {
            cancelled.set(true);
            source.cancel();
            buffer.abort();
            AsyncStream<LlmChunk> stream;
            upstreamLock.lock();
            try {
                stream = upstream;
                upstream = null;
            } finally {
                upstreamLock.unlock();
            }
            closeQuietly(stream);
        }
    }

    /** Consumer view whose {@link #close()} cancels both the buffered channel and upstream call. */
    private static final class SpeculativeStreamView implements AsyncStream<LlmChunk> {
        private final Attempt attempt;

        private SpeculativeStreamView(Attempt attempt) {
            this.attempt = attempt;
        }

        @Override
        public Optional<LlmChunk> next() {
            return attempt.buffer.next();
        }

        @Override
        public Optional<LlmChunk> poll(Duration timeout) {
            return attempt.buffer.poll(timeout);
        }

        @Override
        public boolean isEnded() {
            return attempt.buffer.isEnded();
        }

        @Override
        public void close() {
            attempt.cancel();
        }
    }
}
