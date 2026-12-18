/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Owns EOS-safe audio input, provider event workers, and generation-fenced stream restart.
 *
 * <p>Handoff reconfiguration keeps unchanged STT/VAD streams alive under their own provider tokens;
 * only overridden providers are drained, closed, and reopened. Stream-slot installation and worker
 * publication share one per-attempt lock so a reconfigure or close racing {@code openStreams}
 * closes late streams instead of leaking them or deadlocking on unregistered workers. Audio input
 * is polled only while an attempt holds at least one VAD/STT provider; provider failures drain the
 * failed attempt before a bounded exponential backoff starts its replacement.
 */
public final class InputPump implements AutoCloseable {
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(20);
    private static final long INITIAL_RETRY_MILLIS = 100;
    private static final long MAX_RETRY_MILLIS = 5_000;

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

    private volatile Attempt currentAttempt;
    private TimerScheduler.Cancellable retryTimer;
    private Agent agent;
    private ProviderSet providers;
    private boolean started;
    private boolean swapInProgress;
    private long configVersion;
    private int failureCount;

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
        if (started) {
            throw new IllegalStateException("Input pump is already started");
        }
        started = true;
        failureCount = 0;
        if (needsInput(providers)) {
            startAttempt(null, null);
        }
    }

    /**
     * Rebinds provider configuration after handoff.
     *
     * <p>Unchanged STT+sttNode+sttOptions and VAD streams are handed off atomically; overridden
     * streams are drained off-loop and reopened by a fresh attempt. Queued events from before the
     * handoff are dropped by incrementing the activity epoch.
     */
    public void reconfigure(Agent newAgent, ProviderSet newProviders) {
        ensureLoop();
        Objects.requireNonNull(newAgent, "newAgent");
        Objects.requireNonNull(newProviders, "newProviders");
        if (closed.get()) {
            return;
        }
        Agent oldAgent = this.agent;
        ProviderSet oldProviders = this.providers;
        boolean sameVad = oldProviders != null
                && Objects.equals(oldProviders.vad(), newProviders.vad());
        boolean sameStt = oldProviders != null
                && oldAgent != null
                && Objects.equals(oldProviders.stt(), newProviders.stt())
                && Objects.equals(oldAgent.sttNode(), newAgent.sttNode())
                && Objects.equals(oldProviders.sttOptions(), newProviders.sttOptions());
        this.agent = newAgent;
        this.providers = newProviders;
        eventEpoch.incrementAndGet();
        if (!started) {
            return;
        }
        failureCount = 0;
        cancelRetryTimer();
        boolean needs = needsInput(newProviders);
        Attempt attempt = currentAttempt;
        if (attempt != null && attempt.isFailed()) {
            if (!attempt.drainCompleted.get()) {
                /* Drain completion owns restart ordering; bump so it restarts immediately. */
                configVersion++;
                return;
            }
            currentAttempt = null;
            attempt = null;
        }
        if (!needs) {
            if (attempt != null) {
                if (swapInProgress) {
                    configVersion++;
                } else {
                    beginSwap(attempt, false, false);
                }
            } else if (swapInProgress) {
                configVersion++;
            }
            return;
        }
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
        beginSwap(attempt, sameVad, sameStt);
    }

    /** Fences queued events immediately, then cancels the active attempt off-loop on the loop. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        if (loop.isOnLoop()) {
            closeOnLoop();
            return;
        }
        try {
            Exceptions.join(loop.submit(() -> {
                closeOnLoop();
                return null;
            }));
        } catch (IllegalStateException closedLoop) {
            closeFallback();
        }
    }

    /** Completes state teardown on the loop without blocking it on provider I/O. */
    private void closeOnLoop() {
        started = false;
        generation.incrementAndGet();
        eventEpoch.incrementAndGet();
        configVersion++;
        swapInProgress = false;
        cancelRetryTimer();
        failureCount = 0;
        Attempt attempt = currentAttempt;
        currentAttempt = null;
        if (attempt != null) {
            attempt.markCancelled();
            closeAttemptOffLoop(attempt);
        }
    }

    /** Best-effort cleanup used only when the session loop is already terminal. */
    private void closeFallback() {
        started = false;
        generation.incrementAndGet();
        eventEpoch.incrementAndGet();
        configVersion++;
        swapInProgress = false;
        if (retryTimer != null) {
            retryTimer.cancel();
            retryTimer = null;
        }
        Attempt attempt = currentAttempt;
        currentAttempt = null;
        if (attempt != null) {
            attempt.cancelTasks();
            attempt.source.cancel();
            attempt.closeOwnedSlots();
        }
    }

    /** Starts a swap only after atomically claiming live unchanged slots for transfer. */
    private void beginSwap(Attempt attempt, boolean sameVad, boolean sameStt) {
        swapInProgress = true;
        long version = ++configVersion;
        generation.incrementAndGet();
        currentAttempt = null;
        VadSlot reuseVad = sameVad ? attempt.claimVadForTransfer() : null;
        SttSlot reuseStt = sameStt ? attempt.claimSttForTransfer() : null;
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
            attempt.markCancelled();
            attempt.cancelTasks();
            attempt.source.cancel();
            attempt.closeOwnedSlots();
            closeSlot(reuseVad);
            closeSlot(reuseStt);
        }
    }

    /** Publishes a fresh attempt or discards superseded transferred slots. */
    private void finishReconfigure(long version, VadSlot reuseVad, SttSlot reuseStt) {
        swapInProgress = false;
        if (closed.get() || !started) {
            closeSlot(reuseVad);
            closeSlot(reuseStt);
            return;
        }
        if (version != configVersion) {
            closeSlot(reuseVad);
            closeSlot(reuseStt);
            if (needsInput(providers) && currentAttempt == null && !swapInProgress) {
                startAttempt(null, null);
            }
            return;
        }
        if (!needsInput(providers)) {
            closeSlot(reuseVad);
            closeSlot(reuseStt);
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
    private void drainOldAttempt(Attempt attempt) {
        attempt.markCancelled();
        attempt.source.cancel();
        attempt.cancelTasks();
        attempt.closeOwnedSlots();
        attempt.awaitMain();
        for (TaskGroup.Task eventTask : attempt.snapshotEventTasks()) {
            awaitTask(eventTask);
        }
        attempt.closeOwnedSlots();
    }

    /** Drains a failed attempt completely before its replacement is scheduled. */
    private void drainFailedAttempt(Attempt attempt) {
        attempt.cancelTasks();
        attempt.closeOwnedSlots();
        attempt.awaitMain();
        for (TaskGroup.Task eventTask : attempt.snapshotEventTasks()) {
            awaitTask(eventTask);
        }
        attempt.closeOwnedSlots();
    }

    /** Joins a task completion without propagating its expected cancellation/failure outcome. */
    private static void awaitTask(TaskGroup.Task task) {
        if (task == null) {
            return;
        }
        task.completion().handle((ignored, failure) -> null).join();
    }

    /** Starts one attempt on-loop; a failed attempt never competes with its replacement reader. */
    private void startAttempt(VadSlot reuseVad, SttSlot reuseStt) {
        ensureLoop();
        if (closed.get() || !started || !needsInput(providers)) {
            closeSlot(reuseVad);
            closeSlot(reuseStt);
            return;
        }
        Attempt attempt = new Attempt(
                generation.incrementAndGet(),
                configVersion,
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
                        boolean failed = false;
                        try {
                            runInput(attempt);
                        } catch (Throwable failure) {
                            if (!attempt.isCancelled()) {
                                failed = true;
                                failAttempt(attempt, failure);
                            }
                        } finally {
                            registration.close();
                            attempt.completeMain();
                            if (!failed && !attempt.isCancelled()) {
                                try {
                                    loop.execute(() -> onAttemptCompleted(attempt));
                                } catch (IllegalStateException closedLoop) {
                                    // Session close already fences the pump generation.
                                }
                            }
                        }
                    });
            attempt.setMainTask(main);
        } catch (Throwable failure) {
            currentAttempt = null;
            attempt.markCancelled();
            attempt.closeOwnedSlots();
            errorReporter.accept(Exceptions.unwrap(failure));
        }
    }

    /** Clears the loop reference after normal audio EOS without disabling future reconfiguration. */
    private void onAttemptCompleted(Attempt attempt) {
        if (closed.get() || currentAttempt != attempt) {
            return;
        }
        currentAttempt = null;
        failureCount = 0;
    }

    /** Reports one failure, drains the old attempt completely, then schedules bounded backoff. */
    private void failAttempt(Attempt attempt, Throwable failure) {
        if (closed.get() || currentAttempt != attempt
                || !attempt.failureClaimed.compareAndSet(false, true)) {
            return;
        }
        generation.incrementAndGet();
        errorReporter.accept(Exceptions.unwrap(failure));
        attempt.markCancelled();
        attempt.source.cancel();
        try {
            tasks.spawn("pipeline-input-drain-" + attempt.generationKey, ignored -> {
                try {
                    drainFailedAttempt(attempt);
                } finally {
                    attempt.drainCompleted.set(true);
                }
                try {
                    loop.execute(() -> scheduleRestart(attempt));
                } catch (IllegalStateException closedLoop) {
                    // Session close wins; no restart is needed.
                }
            });
        } catch (IllegalStateException closedTasks) {
            Thread.ofVirtual()
                    .name("pipeline-input-drain-fallback")
                    .start(() -> {
                        try {
                            drainFailedAttempt(attempt);
                        } finally {
                            attempt.drainCompleted.set(true);
                        }
                        try {
                            loop.execute(() -> scheduleRestart(attempt));
                        } catch (IllegalStateException closedLoop) {
                            // Session close wins; no restart is needed.
                        }
                    });
        }
    }

    /** Schedules the next attempt with bounded exponential backoff after the old one drained. */
    private void scheduleRestart(Attempt attempt) {
        ensureLoop();
        if (closed.get() || !started || currentAttempt != attempt
                || !attempt.failureClaimed.get()) {
            return;
        }
        if (!needsInput(providers)) {
            currentAttempt = null;
            return;
        }
        if (attempt.configVersion != configVersion) {
            currentAttempt = null;
            startAttempt(null, null);
            return;
        }
        long delayMillis = Math.min(
                MAX_RETRY_MILLIS,
                INITIAL_RETRY_MILLIS << Math.min(failureCount, 6));
        failureCount++;
        cancelRetryTimer();
        try {
            retryTimer = loop.schedule(Duration.ofMillis(delayMillis), () -> {
                retryTimer = null;
                if (closed.get() || !started || currentAttempt != attempt
                        || !attempt.failureClaimed.get() || !needsInput(providers)) {
                    return;
                }
                currentAttempt = null;
                startAttempt(null, null);
            });
        } catch (IllegalStateException closedLoop) {
            retryTimer = null;
        }
    }

    /** Cancels any pending retry timer on the loop. */
    private void cancelRetryTimer() {
        if (retryTimer != null) {
            retryTimer.cancel();
            retryTimer = null;
        }
    }

    /** Opens streams, starts provider event workers, and pumps frames until EOS or cancellation. */
    private void runInput(Attempt attempt) {
        CancellationToken.Source source = attempt.source;
        try {
            source.throwIfCancelled();
            if (attempt.isCancelled()) {
                throw new CancellationException("Input attempt cancelled");
            }
            if (!needsInput(attempt.providers)) {
                return;
            }
            openStreams(attempt);
            VadSlot vad = attempt.getVad();
            SttSlot stt = attempt.getStt();
            if (vad == null && stt == null) {
                return;
            }
            List<TaskGroup.Task> eventTasks = new ArrayList<>();
            if (vad != null) {
                eventTasks.add(attempt.spawnEventWorker(
                        "vad-events", () -> drainVad(attempt, vad)));
            }
            if (stt != null) {
                eventTasks.add(attempt.spawnEventWorker(
                        "stt-events", () -> drainStt(attempt, stt)));
            }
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
            if (attempt.isCancelled()) {
                throw new CancellationException("Input attempt cancelled");
            }
        } finally {
            attempt.closeOwnedSlots();
        }
    }

    /** Opens only streams not transferred from the previous attempt, closing late opens on cancel. */
    private void openStreams(Attempt attempt) {
        if (attempt.providers.vad() != null && !attempt.hasVad()) {
            if (attempt.isCancelled()) {
                throw new CancellationException("Input attempt cancelled");
            }
            CancellationToken.Source streamToken = CancellationToken.source();
            VadStream stream;
            try {
                stream = Objects.requireNonNull(
                        attempt.providers.vad().openStream(streamToken),
                        "vad.openStream() returned null");
            } catch (Throwable failure) {
                streamToken.cancel();
                throw Exceptions.propagate(failure);
            }
            VadSlot slot = new VadSlot(stream, streamToken);
            if (!attempt.installVad(slot)) {
                throw new CancellationException("Input attempt cancelled");
            }
        }
        if (attempt.providers.stt() != null && !attempt.hasStt()) {
            if (attempt.isCancelled()) {
                throw new CancellationException("Input attempt cancelled");
            }
            SttOptions options = attempt.providers.sttOptions();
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
                throw Exceptions.propagate(failure);
            }
            SttSlot slot = new SttSlot(stream, streamToken, options.language());
            if (!attempt.installStt(slot)) {
                throw new CancellationException("Input attempt cancelled");
            }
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
                VadSlot vad = attempt.getVad();
                if (vad != null) {
                    vad.stream.pushFrame(frame);
                }
                SttSlot stt = attempt.getStt();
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

    /** Drains VAD events and posts generation/epoch-fenced callbacks onto the session loop. */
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

    /** Drains STT events and falls back from event language to configured slot language. */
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
                        String detected = event.data().language();
                        String language;
                        if (detected != null && !detected.isBlank()) {
                            language = detected;
                        } else if (slot.language != null && !slot.language.isBlank()) {
                            language = slot.language;
                        } else {
                            language = "auto";
                        }
                        sttListener.accept(event, language);
                    }
                });
            } catch (IllegalStateException closedLoop) {
                return;
            }
        }
    }

    /** Returns whether the attempt generation and pump lifecycle still own event delivery. */
    private boolean isCurrent(long expectedGeneration) {
        return started && !closed.get() && generation.get() == expectedGeneration;
    }

    /** Spawns one off-loop cancellation task to close an attempt's resources safely. */
    private void closeAttemptOffLoop(Attempt attempt) {
        try {
            tasks.spawn("pipeline-input-close", ignored -> {
                attempt.cancelTasks();
                attempt.source.cancel();
                attempt.closeOwnedSlots();
            });
        } catch (IllegalStateException closedTasks) {
            Thread.ofVirtual()
                    .name("pipeline-input-close-fallback")
                    .start(() -> {
                        attempt.cancelTasks();
                        attempt.source.cancel();
                        attempt.closeOwnedSlots();
                    });
        }
    }

    /** Returns whether the effective provider set requires input polling. */
    private static boolean needsInput(ProviderSet providers) {
        return providers != null && (providers.vad() != null || providers.stt() != null);
    }

    /** Guards loop-confined configuration methods against off-loop invocation. */
    private void ensureLoop() {
        if (!loop.isOnLoop()) {
            throw new IllegalStateException("InputPump must run on the session loop");
        }
    }

    /** Closes one nullable VAD slot without throwing provider teardown failures. */
    private static void closeSlot(VadSlot slot) {
        if (slot != null) {
            slot.close();
        }
    }

    /** Closes one nullable STT slot without throwing provider teardown failures. */
    private static void closeSlot(SttSlot slot) {
        if (slot != null) {
            slot.close();
        }
    }

    /** One provider generation with independently owned, handoff-transferable stream slots. */
    private final class Attempt {
        private final long generationKey;
        private final long configVersion;
        private final CancellationToken.Source source;
        private final Agent agent;
        private final ProviderSet providers;
        private final ReentrantLock lock = new ReentrantLock();
        private final List<TaskGroup.Task> eventTasks = new ArrayList<>();
        private final CompletableFuture<Void> mainCompleted = new CompletableFuture<>();
        private final AtomicBoolean failureClaimed = new AtomicBoolean();
        private final AtomicBoolean drainCompleted = new AtomicBoolean();

        private VadSlot vad;
        private SttSlot stt;
        private boolean cancelled;
        private boolean keepVad;
        private boolean keepStt;
        private TaskGroup.Task mainTask;

        private Attempt(
                long generationKey,
                long configVersion,
                CancellationToken.Source source,
                Agent agent,
                ProviderSet providers,
                VadSlot reusedVad,
                SttSlot reusedStt) {
            this.generationKey = generationKey;
            this.configVersion = configVersion;
            this.source = source;
            this.agent = agent;
            this.providers = providers;
            this.vad = reusedVad;
            this.stt = reusedStt;
        }

        private boolean isCancelled() {
            lock.lock();
            try {
                return cancelled;
            } finally {
                lock.unlock();
            }
        }

        private boolean isFailed() {
            return failureClaimed.get();
        }

        private VadSlot getVad() {
            lock.lock();
            try {
                return vad;
            } finally {
                lock.unlock();
            }
        }

        private SttSlot getStt() {
            lock.lock();
            try {
                return stt;
            } finally {
                lock.unlock();
            }
        }

        private boolean hasVad() {
            lock.lock();
            try {
                return vad != null;
            } finally {
                lock.unlock();
            }
        }

        private boolean hasStt() {
            lock.lock();
            try {
                return stt != null;
            } finally {
                lock.unlock();
            }
        }

        /** Records cancellation before any late open can install a slot. */
        private void markCancelled() {
            lock.lock();
            try {
                cancelled = true;
            } finally {
                lock.unlock();
            }
        }

        /** Installs an opened VAD stream or closes it immediately when cancellation won. */
        private boolean installVad(VadSlot slot) {
            boolean accepted;
            lock.lock();
            try {
                accepted = !cancelled && vad == null;
                if (accepted) {
                    vad = slot;
                }
            } finally {
                lock.unlock();
            }
            if (!accepted) {
                slot.close();
            }
            return accepted;
        }

        /** Installs an opened STT stream or closes it immediately when cancellation won. */
        private boolean installStt(SttSlot slot) {
            boolean accepted;
            lock.lock();
            try {
                accepted = !cancelled && stt == null;
                if (accepted) {
                    stt = slot;
                }
            } finally {
                lock.unlock();
            }
            if (!accepted) {
                slot.close();
            }
            return accepted;
        }

        /** Atomically claims a live VAD slot for handoff; absent slots are never marked kept. */
        private VadSlot claimVadForTransfer() {
            lock.lock();
            try {
                if (cancelled || vad == null) {
                    return null;
                }
                keepVad = true;
                return vad;
            } finally {
                lock.unlock();
            }
        }

        /** Atomically claims a live STT slot for handoff; absent slots are never marked kept. */
        private SttSlot claimSttForTransfer() {
            lock.lock();
            try {
                if (cancelled || stt == null) {
                    return null;
                }
                keepStt = true;
                return stt;
            } finally {
                lock.unlock();
            }
        }

        /** Registers the main task and cancels it immediately if the attempt was already closed. */
        private void setMainTask(TaskGroup.Task task) {
            boolean cancelNow;
            lock.lock();
            try {
                mainTask = task;
                cancelNow = cancelled;
            } finally {
                lock.unlock();
            }
            if (cancelNow && !task.isDone()) {
                task.cancel();
            }
        }

        /** Spawns and atomically registers one event worker before cancellation can race it. */
        private TaskGroup.Task spawnEventWorker(String name, Runnable action) {
            lock.lock();
            try {
                if (cancelled) {
                    throw new CancellationException("Input attempt cancelled");
                }
                TaskGroup.Task task = tasks.spawn(name, taskToken -> {
                    CancellationToken.Registration registration =
                            taskToken.onCancel(source::cancel);
                    try {
                        action.run();
                    } catch (Throwable failure) {
                        if (!isCancelled()) {
                            failAttempt(Attempt.this, failure);
                        }
                    } finally {
                        registration.close();
                    }
                });
                eventTasks.add(task);
                return task;
            } finally {
                lock.unlock();
            }
        }

        /** Marks cancellation and cancels every task currently registered on the attempt. */
        private void cancelTasks() {
            List<TaskGroup.Task> targets = new ArrayList<>();
            lock.lock();
            try {
                cancelled = true;
                if (mainTask != null) {
                    targets.add(mainTask);
                }
                targets.addAll(eventTasks);
            } finally {
                lock.unlock();
            }
            for (TaskGroup.Task task : targets) {
                if (!task.isDone()) {
                    task.cancel();
                }
            }
        }

        /** Recovers the immutable worker snapshot after cancellation has fenced new publications. */
        private List<TaskGroup.Task> snapshotEventTasks() {
            lock.lock();
            try {
                return new ArrayList<>(eventTasks);
            } finally {
                lock.unlock();
            }
        }

        /** Closes unkept slots outside the attempt lock; transferred slots stay alive. */
        private void closeOwnedSlots() {
            VadSlot closeVad = null;
            SttSlot closeStt = null;
            lock.lock();
            try {
                if (!keepVad && vad != null) {
                    closeVad = vad;
                    vad = null;
                }
                if (!keepStt && stt != null) {
                    closeStt = stt;
                    stt = null;
                }
            } finally {
                lock.unlock();
            }
            closeSlot(closeVad);
            closeSlot(closeStt);
        }

        /** Marks the main action complete so drain tasks never wait on a not-yet-assigned task. */
        private void completeMain() {
            mainCompleted.complete(null);
        }

        /** Waits for the main task action to finish regardless of failure or cancellation. */
        private void awaitMain() {
            mainCompleted.handle((ignored, failure) -> null).join();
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
