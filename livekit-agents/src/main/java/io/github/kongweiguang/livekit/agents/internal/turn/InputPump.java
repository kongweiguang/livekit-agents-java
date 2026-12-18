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
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Owns EOS-safe audio input, provider event workers, and generation-fenced stream restart.
 *
 * <p>Handoff reconfiguration keeps unchanged STT/VAD streams alive under their own provider tokens;
 * only overridden providers are drained, closed, and reopened. Queued loop events are fenced by an
 * activity epoch so late callbacks from the previous activity never enter the new turn controller.
 */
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
    private final AtomicLong eventEpoch = new AtomicLong();

    private volatile boolean running;
    private volatile Attempt currentAttempt;
    private Agent agent;
    private ProviderSet providers;
    private boolean swapInProgress;
    private long configVersion;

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
        startAttempt(null, null);
    }

    /**
     * Rebinds provider configuration after handoff.
     *
     * <p>Unchanged STT+sttNode and VAD streams keep running; overridden streams are drained
     * off-loop and reopened by a fresh attempt. Queued events from before the handoff are dropped
     * by incrementing the activity epoch.
     */
    public void reconfigure(Agent newAgent, ProviderSet newProviders) {
        ensureLoop();
        Objects.requireNonNull(newAgent, "newAgent");
        Objects.requireNonNull(newProviders, "newProviders");
        if (closed.get()) {
            return;
        }
        boolean sameVad = providers != null
                && Objects.equals(providers.vad(), newProviders.vad());
        boolean sameStt = providers != null
                && agent != null
                && Objects.equals(providers.stt(), newProviders.stt())
                && Objects.equals(agent.sttNode(), newAgent.sttNode());
        this.agent = newAgent;
        this.providers = newProviders;
        eventEpoch.incrementAndGet();
        if (!running) {
            return;
        }
        Attempt attempt = currentAttempt;
        if (attempt == null) {
            if (!swapInProgress) {
                startAttempt(null, null);
            } else {
                configVersion++;
            }
            return;
        }
        if (sameVad && sameStt) {
            return;
        }
        if (swapInProgress) {
            configVersion++;
            return;
        }
        swapInProgress = true;
        long version = ++configVersion;
        generation.incrementAndGet();
        currentAttempt = null;
        attempt.keepVad = sameVad;
        attempt.keepStt = sameStt;
        VadSlot reuseVad = sameVad ? attempt.vad : null;
        SttSlot reuseStt = sameStt ? attempt.stt : null;
        try {
            tasks.spawn("pipeline-input-reconfigure", ignored -> {
                drainOldAttempt(attempt);
                try {
                    loop.execute(() -> finishReconfigure(version, reuseVad, reuseStt));
                } catch (IllegalStateException closedLoop) {
                    closeSlot(reuseVad);
                    closeSlot(reuseStt);
                }
            });
        } catch (IllegalStateException closedTasks) {
            swapInProgress = false;
            attempt.keepVad = false;
            attempt.keepStt = false;
        }
    }

    /** Fences queued events immediately, then cancels the active attempt off-loop. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        running = false;
        generation.incrementAndGet();
        eventEpoch.incrementAndGet();
        configVersion++;
        swapInProgress = false;
        Attempt attempt = currentAttempt;
        currentAttempt = null;
        try {
            tasks.spawn("pipeline-input-close", ignored -> {
                if (attempt != null) {
                    attempt.source.cancel();
                    attempt.cancelTasks();
                    attempt.closeOwnedSlots();
                }
            });
        } catch (IllegalStateException closedTasks) {
            if (attempt != null) {
                attempt.source.cancel();
                attempt.closeOwnedSlots();
            }
        }
    }

    private void finishReconfigure(long version, VadSlot reuseVad, SttSlot reuseStt) {
        swapInProgress = false;
        if (closed.get() || !running) {
            closeSlot(reuseVad);
            closeSlot(reuseStt);
            return;
        }
        if (version != configVersion) {
            closeSlot(reuseVad);
            closeSlot(reuseStt);
            if (currentAttempt == null && !swapInProgress) {
                startAttempt(null, null);
            }
            return;
        }
        if (currentAttempt != null) {
            closeSlot(reuseVad);
            closeSlot(reuseStt);
            return;
        }
        startAttempt(reuseVad, reuseStt);
    }

    /** Drains a superseded attempt off-loop before its surviving streams move to a new attempt. */
    private static void drainOldAttempt(Attempt attempt) {
        attempt.source.cancel();
        attempt.cancelTasks();
        awaitTask(attempt.mainTask);
        for (TaskGroup.Task eventTask : attempt.eventTasks) {
            awaitTask(eventTask);
        }
    }

    private static void awaitTask(TaskGroup.Task task) {
        if (task == null) {
            return;
        }
        task.completion().handle((ignored, failure) -> null).join();
    }

    /** Starts one attempt on-loop; a failed attempt never competes with its replacement reader. */
    private void startAttempt(VadSlot reuseVad, SttSlot reuseStt) {
        ensureLoop();
        if (closed.get() || !running) {
            closeSlot(reuseVad);
            closeSlot(reuseStt);
            return;
        }
        Attempt attempt = new Attempt(
                generation.incrementAndGet(),
                CancellationToken.source(),
                agent,
                providers,
                reuseVad,
                reuseStt);
        currentAttempt = attempt;
        try {
            TaskGroup.Task main = tasks.spawn(
                    "pipeline-input-" + attempt.generationKey,
                    taskToken -> {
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
            attempt.mainTask = main;
        } catch (Throwable failure) {
            currentAttempt = null;
            attempt.closeOwnedSlots();
            errorReporter.accept(unwrap(failure));
        }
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
        attempt.closeOwnedSlots();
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
                startAttempt(null, null);
            }
        });
    }

    private void runInput(Attempt attempt) {
        CancellationToken.Source source = attempt.source;
        List<TaskGroup.Task> eventTasks = new ArrayList<>();
        try {
            source.throwIfCancelled();
            openStreams(attempt);
            VadSlot vad = attempt.vad;
            SttSlot stt = attempt.stt;
            if (vad != null) {
                eventTasks.add(spawnWorker("vad-events", attempt,
                        () -> drainVad(attempt, vad)));
            }
            if (stt != null) {
                eventTasks.add(spawnWorker("stt-events", attempt,
                        () -> drainStt(attempt, stt)));
            }
            attempt.eventTasks = List.copyOf(eventTasks);
            pumpAudio(attempt, source);
            if (vad != null) {
                vad.stream.flush();
                vad.stream.endInput();
            }
            if (stt != null) {
                stt.stream.flush();
                stt.stream.endInput();
            }
            for (TaskGroup.Task eventTask : eventTasks) {
                eventTask.completion().join();
            }
            source.throwIfCancelled();
        } finally {
            attempt.closeOwnedSlots();
        }
    }

    /** Opens only streams not transferred from the previous attempt. */
    private void openStreams(Attempt attempt) {
        if (attempt.providers.vad() != null && attempt.vad == null) {
            CancellationToken.Source streamToken = CancellationToken.source();
            VadStream stream;
            try {
                stream = Objects.requireNonNull(
                        attempt.providers.vad().openStream(streamToken),
                        "vad.openStream() returned null");
            } catch (Throwable failure) {
                streamToken.cancel();
                throw propagate(failure);
            }
            attempt.vad = new VadSlot(stream, streamToken);
        }
        if (attempt.providers.stt() != null && attempt.stt == null) {
            SttOptions options = SttOptions.defaults();
            CancellationToken.Source streamToken = CancellationToken.source();
            SttStream stream;
            try {
                if (attempt.agent.sttNode().isPresent()) {
                    stream = attempt.agent.sttNode().orElseThrow().openStream(
                            attempt.providers.stt(), options, streamToken);
                } else {
                    stream = attempt.providers.stt().openStream(options, streamToken);
                }
                stream = Objects.requireNonNull(stream, "stt.openStream() returned null");
            } catch (Throwable failure) {
                streamToken.cancel();
                throw propagate(failure);
            }
            attempt.stt = new SttSlot(stream, streamToken, options.language());
        }
    }

    /** Polls first on every iteration so accepted tail frames drain before EOS is observed. */
    private void pumpAudio(Attempt attempt, CancellationToken source) {
        AsyncStream<AudioFrame> frames = audioInput.frames();
        while (!source.isCancelled()) {
            Optional<AudioFrame> polled = frames.poll(POLL_TIMEOUT);
            if (polled.isPresent()) {
                source.throwIfCancelled();
                AudioFrame frame = polled.get();
                if (discardAudio.getAsBoolean()) {
                    continue;
                }
                VadSlot vad = attempt.vad;
                if (vad != null) {
                    vad.stream.pushFrame(frame);
                }
                SttSlot stt = attempt.stt;
                if (stt != null) {
                    stt.stream.pushFrame(frame);
                }
                continue;
            }
            if (frames.isEnded()) {
                return;
            }
        }
        source.throwIfCancelled();
    }

    private void drainVad(Attempt attempt, VadSlot slot) {
        AsyncStream<VadEvent> events = slot.stream.events();
        while (!attempt.source.isCancelled()) {
            Optional<VadEvent> next = events.next();
            if (next.isEmpty()) {
                return;
            }
            VadEvent event = next.get();
            long epoch = eventEpoch.get();
            try {
                loop.execute(() -> {
                    if (isCurrent(attempt.generationKey) && eventEpoch.get() == epoch) {
                        vadListener.accept(event);
                    }
                });
            } catch (IllegalStateException closedLoop) {
                return;
            }
        }
    }

    private void drainStt(Attempt attempt, SttSlot slot) {
        AsyncStream<SpeechEvent> events = slot.stream.events();
        while (!attempt.source.isCancelled()) {
            Optional<SpeechEvent> next = events.next();
            if (next.isEmpty()) {
                return;
            }
            SpeechEvent event = next.get();
            long epoch = eventEpoch.get();
            try {
                loop.execute(() -> {
                    if (isCurrent(attempt.generationKey) && eventEpoch.get() == epoch) {
                        sttListener.accept(event, slot.language);
                    }
                });
            } catch (IllegalStateException closedLoop) {
                return;
            }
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

    private static void closeSlot(VadSlot slot) {
        if (slot != null) {
            slot.close();
        }
    }

    private static void closeSlot(SttSlot slot) {
        if (slot != null) {
            slot.close();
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

    /** One provider generation with independently owned, handoff-transferable stream slots. */
    private static final class Attempt {
        private final long generationKey;
        private final CancellationToken.Source source;
        private final Agent agent;
        private final ProviderSet providers;
        private final AtomicBoolean failed = new AtomicBoolean();
        private volatile VadSlot vad;
        private volatile SttSlot stt;
        private volatile boolean keepVad;
        private volatile boolean keepStt;
        private volatile TaskGroup.Task mainTask;
        private volatile List<TaskGroup.Task> eventTasks = List.of();

        private Attempt(
                long generationKey,
                CancellationToken.Source source,
                Agent agent,
                ProviderSet providers,
                VadSlot reusedVad,
                SttSlot reusedStt) {
            this.generationKey = generationKey;
            this.source = source;
            this.agent = agent;
            this.providers = providers;
            this.vad = reusedVad;
            this.stt = reusedStt;
        }

        private void cancelTasks() {
            TaskGroup.Task main = mainTask;
            if (main != null) {
                main.cancel();
            }
            for (TaskGroup.Task eventTask : eventTasks) {
                eventTask.cancel();
            }
        }

        private void closeOwnedSlots() {
            if (!keepVad) {
                closeSlot(vad);
            }
            if (!keepStt) {
                closeSlot(stt);
            }
        }
    }

    /** Stream plus its provider-lifetime token; closing is idempotent and token-isolated. */
    private static final class VadSlot {
        private final VadStream stream;
        private final CancellationToken.Source token;
        private final AtomicBoolean closed = new AtomicBoolean();

        private VadSlot(VadStream stream, CancellationToken.Source token) {
            this.stream = stream;
            this.token = token;
        }

        private void close() {
            if (closed.compareAndSet(false, true)) {
                try {
                    token.cancel();
                } catch (Throwable ignored) {
                    // Provider cleanup is best-effort and must not mask the primary change.
                }
                try {
                    stream.close();
                } catch (Throwable ignored) {
                    // Provider cleanup is best-effort.
                }
            }
        }
    }

    /** STT stream with the language negotiated when it was opened. */
    private static final class SttSlot {
        private final SttStream stream;
        private final CancellationToken.Source token;
        private final String language;
        private final AtomicBoolean closed = new AtomicBoolean();

        private SttSlot(SttStream stream, CancellationToken.Source token, String language) {
            this.stream = stream;
            this.token = token;
            this.language = language;
        }

        private void close() {
            if (closed.compareAndSet(false, true)) {
                try {
                    token.cancel();
                } catch (Throwable ignored) {
                    // Provider cleanup is best-effort.
                }
                try {
                    stream.close();
                } catch (Throwable ignored) {
                    // Provider cleanup is best-effort.
                }
            }
        }
    }
}
