/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Duration;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** Shared deterministic fixtures for session lifecycle tests. */
final class SessionTestSupport {
    private SessionTestSupport() {
    }

    /** Creates a provider-free manual session with a short real close bound. */
    static SessionOptions manualOptions() {
        return SessionOptions.builder()
                .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                .sessionCloseTimeout(Duration.ofSeconds(1))
                .build();
    }

    /** Extracts message content while retaining immutable snapshot ordering. */
    static List<String> contents(ChatContext context) {
        return context.items().stream()
                .filter(ChatMessage.class::isInstance)
                .map(ChatMessage.class::cast)
                .map(ChatMessage::content)
                .toList();
    }

    /** Extracts roles to distinguish user input from deterministic assistant replies. */
    static List<ChatRole> roles(ChatContext context) {
        return context.items().stream()
                .filter(ChatMessage.class::isInstance)
                .map(ChatMessage.class::cast)
                .map(ChatMessage::role)
                .toList();
    }

    /** Waits for a latch without sleep-based timing and preserves interruption status. */
    static void awaitUninterruptibly(CountDownLatch latch) {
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

    /** Collects every event and provides bounded type-specific waits for asynchronous delivery. */
    static final class EventRecorder implements Consumer<SessionEvent> {
        private final Queue<SessionEvent> all = new ConcurrentLinkedQueue<>();
        private final LinkedBlockingQueue<SessionEvent> delivery = new LinkedBlockingQueue<>();

        @Override
        public void accept(SessionEvent event) {
            all.add(event);
            delivery.add(event);
        }

        List<SessionEvent> all() {
            return List.copyOf(all);
        }

        <T extends SessionEvent> T await(Class<T> type) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
            while (true) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new AssertionError("Timed out waiting for " + type.getSimpleName());
                }
                SessionEvent event = delivery.poll(remaining, TimeUnit.NANOSECONDS);
                if (event == null) {
                    throw new AssertionError("Timed out waiting for " + type.getSimpleName());
                }
                if (type.isInstance(event)) {
                    return type.cast(event);
                }
            }
        }
    }

    /** Immediate ordered output for tests that do not need to hold an engine task open. */
    static class ImmediateTextOutput implements TextOutput {
        private final CopyOnWriteArrayList<String> texts = new CopyOnWriteArrayList<>();
        private final AtomicBoolean closed = new AtomicBoolean();

        @Override
        public CompletableFuture<Void> sendText(String text) {
            if (closed.get()) {
                return CompletableFuture.failedFuture(new IllegalStateException("Output closed"));
            }
            texts.add(text);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
            return sendText(text);
        }

        @Override
        public void close() {
            closed.set(true);
        }

        List<String> texts() {
            return List.copyOf(texts);
        }

        boolean closed() {
            return closed.get();
        }
    }

    /** Holds one selected send until released while allowing newer speech to complete. */
    static final class BlockingTextOutput extends ImmediateTextOutput {
        private final String blockedText;
        final CountDownLatch sendStarted = new CountDownLatch(1);
        private final CompletableFuture<Void> blocked = new CompletableFuture<>();
        private final AtomicBoolean blockNext = new AtomicBoolean(true);

        BlockingTextOutput(String blockedText) {
            this.blockedText = blockedText;
        }

        @Override
        public CompletableFuture<Void> sendText(String text) {
            if (text.equals(blockedText) && blockNext.compareAndSet(true, false)) {
                super.sendText(text);
                sendStarted.countDown();
                return blocked;
            }
            return super.sendText(text);
        }

        void unblock() {
            blocked.complete(null);
        }

        @Override
        public void close() {
            blocked.completeExceptionally(new IllegalStateException("Output closed"));
            super.close();
        }
    }
}
