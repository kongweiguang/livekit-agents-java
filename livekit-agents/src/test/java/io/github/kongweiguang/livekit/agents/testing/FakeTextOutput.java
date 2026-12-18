/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.time.Duration;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

/** Fake ordered text output with clock-triggered completion, failure injection, and cancellation. */
public final class FakeTextOutput implements TextOutput {
    private final FakeClock clock;
    private final Duration latency;
    private final CancellationToken cancellationToken;
    private final CancellationToken.Registration registration;
    private final CopyOnWriteArrayList<String> texts = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Transcription> transcriptions = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<String> completedTexts = new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<Transcription> completedTranscriptions =
            new CopyOnWriteArrayList<>();
    private final CopyOnWriteArrayList<PendingSend> pending = new CopyOnWriteArrayList<>();
    private final AtomicReference<Throwable> nextFailure = new AtomicReference<>();
    private final Object lock = new Object();
    private boolean closed;
    private boolean cancelled;

    public FakeTextOutput(FakeClock clock, Duration latency) {
        this(clock, latency, CancellationToken.none());
    }

    public FakeTextOutput(
            FakeClock clock, Duration latency, CancellationToken cancellationToken) {
        this.clock = Objects.requireNonNull(clock, "clock");
        this.latency = Objects.requireNonNull(latency, "latency");
        if (latency.isNegative()) {
            throw new IllegalArgumentException("latency must not be negative");
        }
        this.cancellationToken = Objects.requireNonNull(cancellationToken, "cancellationToken");
        this.registration = cancellationToken.onCancel(this::cancel);
    }

    @Override
    public CompletableFuture<Void> sendText(String text) {
        Objects.requireNonNull(text, "text");
        ensureActive();
        texts.add(text);
        return submit(new PendingSend(text, false, false));
    }

    @Override
    public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
        Objects.requireNonNull(text, "text");
        ensureActive();
        Transcription transcription = new Transcription(text, finalTranscript);
        transcriptions.add(transcription);
        return submit(new PendingSend(text, true, finalTranscript));
    }

    @Override
    public void close() {
        List<PendingSend> sends;
        synchronized (lock) {
            if (closed || cancelled) {
                return;
            }
            closed = true;
            sends = List.copyOf(pending);
            pending.clear();
        }
        registration.close();
        sends.forEach(send -> cancel(send));
    }

    public void failNext(Throwable cause) {
        nextFailure.set(Objects.requireNonNull(cause, "cause"));
    }

    public List<String> texts() {
        return List.copyOf(texts);
    }

    public List<Transcription> transcriptions() {
        return List.copyOf(transcriptions);
    }

    public List<String> completedTexts() {
        return List.copyOf(completedTexts);
    }

    public List<Transcription> completedTranscriptions() {
        return List.copyOf(completedTranscriptions);
    }

    public int inFlightCount() {
        return pending.size();
    }

    /** Settles the oldest accepted send without advancing the fake clock. */
    public void completeNext() {
        PendingSend send = pending.stream().findFirst()
                .orElseThrow(() -> new NoSuchElementException("No in-flight text send"));
        complete(send);
    }

    public boolean isCancelled() {
        synchronized (lock) {
            return cancelled || cancellationToken.isCancelled();
        }
    }

    public boolean isClosed() {
        synchronized (lock) {
            return closed;
        }
    }

    private CompletableFuture<Void> submit(PendingSend send) {
        synchronized (lock) {
            if (closed || cancelled) {
                throw new IllegalStateException("Text output is closed");
            }
            Throwable failure = nextFailure.getAndSet(null);
            if (failure != null) {
                return CompletableFuture.failedFuture(failure);
            }
            pending.add(send);
            send.task = clock.schedule(latency, () -> complete(send));
            return send.future;
        }
    }

    private void complete(PendingSend send) {
        if (!pending.remove(send)) {
            return;
        }
        if (send.transcription) {
            completedTranscriptions.add(new Transcription(send.text, send.finalTranscript));
        } else {
            completedTexts.add(send.text);
        }
        send.future.complete(null);
    }

    private void cancel() {
        List<PendingSend> sends;
        synchronized (lock) {
            if (closed || cancelled) {
                return;
            }
            cancelled = true;
            sends = List.copyOf(pending);
            pending.clear();
        }
        sends.forEach(this::cancel);
    }

    private void cancel(PendingSend send) {
        FakeClock.ScheduledTask task = send.task;
        if (task != null) {
            task.cancel();
        }
        send.future.completeExceptionally(new CancellationException("Text output closed"));
    }

    private void ensureActive() {
        cancellationToken.throwIfCancelled();
        synchronized (lock) {
            if (closed || cancelled) {
                throw new IllegalStateException("Text output is closed");
            }
        }
    }

    public record Transcription(String text, boolean finalTranscript) {
        public Transcription {
            Objects.requireNonNull(text, "text");
        }
    }

    private static final class PendingSend {
        private final String text;
        private final boolean transcription;
        private final boolean finalTranscript;
        private final CompletableFuture<Void> future = new CompletableFuture<>();
        private volatile FakeClock.ScheduledTask task;

        private PendingSend(String text, boolean transcription, boolean finalTranscript) {
            this.text = text;
            this.transcription = transcription;
            this.finalTranscript = finalTranscript;
        }
    }
}
