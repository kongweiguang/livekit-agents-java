/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Stt.SttStream;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadStream;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/** Owns EOS-safe audio input, provider event workers, and generation-fenced stream restart. */
public final class InputPump implements AutoCloseable {
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(20);
    private static final Duration RETRY_DELAY = Duration.ofMillis(100);

    private final SessionLoop loop;
    private final TaskGroup tasks;
    private final AudioInput audioInput;
    private final Consumer<VadEvent> vadListener;
    private final BiConsumer<SpeechEvent, String> sttListener;
    private final Consumer<Throwable> errorReporter;
    private final BooleanSupplier discardAudio;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicLong generation = new AtomicLong();

    private volatile boolean running;
    private volatile Attempt currentAttempt;
    private Agent agent;
    private ProviderSet providers;

    /** Creates an unstarted pump; all listeners are invoked on the supplied session loop. */
    public InputPump(
            SessionLoop loop,
            TaskGroup tasks,
            AudioInput audioInput,
            Consumer<VadEvent> vadListener,
            BiConsumer<SpeechEvent, String> sttListener,
            Consumer<Throwable> errorReporter) {
        this(loop, tasks, audioInput, vadListener, sttListener, errorReporter, () -> false);
    }

    /** Creates a pump with a thread-safe filter for uninterruptible-speech audio disposal. */
    public InputPump(
            SessionLoop loop,
            TaskGroup tasks,
            AudioInput audioInput,
            Consumer<VadEvent> vadListener,
            BiConsumer<SpeechEvent, String> sttListener,
            Consumer<Throwable> errorReporter,
            BooleanSupplier discardAudio) {
        this.loop = Objects.requireNonNull(loop, "loop");
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.audioInput = Objects.requireNonNull(audioInput, "audioInput");
        this.vadListener = Objects.requireNonNull(vadListener, "vadListener");
        this.sttListener = Objects.requireNonNull(sttListener, "sttListener");
        this.errorReporter = Objects.requireNonNull(errorReporter, "errorReporter");
        this.discardAudio = Objects.requireNonNull(discardAudio, "discardAudio");
    }

    /** Starts on-loop but opens every provider and performs every blocking read off-loop. */
    public void start(Agent agent, ProviderSet providers) {
        ensureLoop();
        this.agent = Objects.requireNonNull(agent, "agent");
        this.providers = Objects.requireNonNull(providers, "providers");
        if (closed.get()) {
            throw new IllegalStateException("Input pump is closed");
        }
        if (running) {
            throw new IllegalStateException("Input pump is already started");
        }
        running = true;
        startAttempt();
    }

    /** Fences queued events immediately, then cancels the active attempt off-loop. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        running = false;
        generation.incrementAndGet();
        Attempt attempt = currentAttempt;
        try {
            tasks.spawn("pipeline-input-close", ignored -> {
                if (attempt != null) {
                    attempt.source.cancel();
                }
                // runInput's finally block remains the single owner that closes provider streams.
            });
        } catch (IllegalStateException closedTasks) {
            // Task-group cancellation reaches the same attempt source during shutdown.
        }
    }

    /** Starts one attempt on-loop; a failed attempt never competes with its replacement reader. */
    private void startAttempt() {
        ensureLoop();
        if (closed.get()) {
            return;
        }
        Attempt attempt = new Attempt(generation.incrementAndGet(), CancellationToken.source());
        currentAttempt = attempt;
        tasks.spawn("pipeline-input-" + attempt.generation, taskToken -> {
            CancellationToken.Registration registration =
                    taskToken.onCancel(attempt.source::cancel);
            boolean completedNormally = false;
            try {
                runInput(attempt);
                completedNormally = true;
            } catch (Throwable failure) {
                failAttempt(attempt, failure);
            } finally {
                registration.close();
                if (completedNormally && currentAttempt == attempt) {
                    running = false;
                }
            }
        });
    }

    /** Reports one failure and restarts through SessionLoop so fake time controls recovery too. */
    private void failAttempt(Attempt attempt, Throwable failure) {
        if (closed.get() || currentAttempt != attempt
                || !attempt.failed.compareAndSet(false, true)) {
            return;
        }
        generation.incrementAndGet();
        errorReporter.accept(unwrap(failure));
        attempt.source.cancel();
        try {
            loop.execute(() -> scheduleRestart(attempt));
        } catch (IllegalStateException closedLoop) {
            // Session close wins; no restart is needed.
        }
    }

    private void scheduleRestart(Attempt attempt) {
        ensureLoop();
        if (closed.get() || currentAttempt != attempt) {
            return;
        }
        loop.schedule(RETRY_DELAY, () -> {
            if (!closed.get() && currentAttempt == attempt) {
                startAttempt();
            }
        });
    }

    private void runInput(Attempt attempt) {
        CancellationToken.Source source = attempt.source;
        InputStreams opened = openStreams(attempt);
        List<TaskGroup.Task> eventTasks = new ArrayList<>();
        try {
            if (opened.vad() != null) {
                eventTasks.add(spawnWorker("vad-events", attempt,
                        () -> drainVad(opened.vad(), attempt)));
            }
            if (opened.stt() != null) {
                eventTasks.add(spawnWorker("stt-events", attempt,
                        () -> drainStt(opened, attempt)));
            }
            pumpAudio(opened, source);
            if (opened.vad() != null) {
                opened.vad().flush();
                opened.vad().endInput();
            }
            if (opened.stt() != null) {
                opened.stt().flush();
                opened.stt().endInput();
            }
            for (TaskGroup.Task eventTask : eventTasks) {
                eventTask.completion().join();
            }
            source.throwIfCancelled();
        } finally {
            closeStreams(opened);
        }
    }

    /** Applies the STT node once and closes an already opened VAD if STT construction fails. */
    private InputStreams openStreams(Attempt attempt) {
        CancellationToken.Source source = attempt.source;
        VadStream vad = null;
        try {
            if (providers.vad() != null) {
                vad = Objects.requireNonNull(
                        providers.vad().openStream(source), "vad.openStream() returned null");
            }
            SttStream stt = null;
            String language = SttOptions.defaults().language();
            if (providers.stt() != null) {
                SttOptions options = SttOptions.defaults();
                language = options.language();
                if (agent.sttNode().isPresent()) {
                    stt = agent.sttNode().orElseThrow().openStream(
                            providers.stt(), options, source);
                } else {
                    stt = providers.stt().openStream(options, source);
                }
                stt = Objects.requireNonNull(stt, "stt.openStream() returned null");
            }
            return new InputStreams(vad, stt, language);
        } catch (Throwable failure) {
            closeQuietly(vad);
            throw propagate(failure);
        }
    }

    /** Polls first on every iteration so accepted tail frames drain before EOS is observed. */
    private void pumpAudio(InputStreams opened, CancellationToken source) {
        AsyncStream<AudioFrame> frames = audioInput.frames();
        while (!source.isCancelled()) {
            Optional<AudioFrame> polled = frames.poll(POLL_TIMEOUT);
            if (polled.isPresent()) {
                source.throwIfCancelled();
                AudioFrame frame = polled.get();
                if (discardAudio.getAsBoolean()) {
                    continue;
                }
                if (opened.vad() != null) {
                    opened.vad().pushFrame(frame);
                }
                if (opened.stt() != null) {
                    opened.stt().pushFrame(frame);
                }
                continue;
            }
            if (frames.isEnded()) {
                return;
            }
        }
        source.throwIfCancelled();
    }

    private void drainVad(VadStream stream, Attempt attempt) {
        AsyncStream<VadEvent> events = stream.events();
        while (!attempt.source.isCancelled()) {
            Optional<VadEvent> next = events.next();
            if (next.isEmpty()) {
                return;
            }
            VadEvent event = next.get();
            loop.execute(() -> {
                if (isCurrent(attempt.generation)) {
                    vadListener.accept(event);
                }
            });
        }
    }

    private void drainStt(InputStreams opened, Attempt attempt) {
        AsyncStream<SpeechEvent> events = opened.stt().events();
        while (!attempt.source.isCancelled()) {
            Optional<SpeechEvent> next = events.next();
            if (next.isEmpty()) {
                return;
            }
            SpeechEvent event = next.get();
            loop.execute(() -> {
                if (isCurrent(attempt.generation)) {
                    sttListener.accept(event, opened.language());
                }
            });
        }
    }

    private TaskGroup.Task spawnWorker(String name, Attempt attempt, Runnable action) {
        return tasks.spawn(name, taskToken -> {
            CancellationToken.Registration registration =
                    taskToken.onCancel(attempt.source::cancel);
            try {
                action.run();
            } catch (Throwable failure) {
                failAttempt(attempt, failure);
            } finally {
                registration.close();
            }
        });
    }

    private boolean isCurrent(long expectedGeneration) {
        return running && !closed.get() && generation.get() == expectedGeneration;
    }

    private void ensureLoop() {
        if (!loop.isOnLoop()) {
            throw new IllegalStateException("InputPump must start on the session loop");
        }
    }

    private static void closeStreams(InputStreams streams) {
        closeQuietly(streams.stt());
        closeQuietly(streams.vad());
    }

    private static void closeQuietly(AutoCloseable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (Throwable ignored) {
            // Teardown is best-effort and independent for each provider.
        }
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static RuntimeException propagate(Throwable failure) {
        Throwable cause = unwrap(failure);
        if (cause instanceof RuntimeException runtime) {
            return runtime;
        }
        if (cause instanceof Error error) {
            throw error;
        }
        return new IllegalStateException(cause);
    }

    private record InputStreams(VadStream vad, SttStream stt, String language) {
    }

    /** One provider generation; failed is atomic because input and event workers can fail together. */
    private static final class Attempt {
        private final long generation;
        private final CancellationToken.Source source;
        private final AtomicBoolean failed = new AtomicBoolean();

        private Attempt(long generation, CancellationToken.Source source) {
            this.generation = generation;
            this.source = source;
        }
    }
}
