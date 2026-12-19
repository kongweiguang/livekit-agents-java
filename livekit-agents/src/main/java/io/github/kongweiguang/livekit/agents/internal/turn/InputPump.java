/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.audio.AudioFormatNormalizer;
import io.github.kongweiguang.livekit.agents.internal.audio.AudioTimeline;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.concurrent.Exceptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.internal.model.SttStreamAdapter;
import io.github.kongweiguang.livekit.agents.internal.model.SttStreamAdapter.SharedVadStream;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Stt.SttStream;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.model.Vad.VadStream;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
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
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Owns normalized 16 kHz mono audio fan-out, shared VAD/batch-STT wiring, streaming EOT lifecycle,
 * coalesced VAD progress delivery, and generation-fenced stream restarts.
 *
 * <p>Key design invariants:
 * <ul>
 *   <li>All incoming audio passes through {@link AudioFormatNormalizer} and advances a single
 *       monotonic {@link AudioTimeline}.
 *   <li>When {@link SttStreamAdapter} shares the exact same {@code Vad} instance ({@code ==}) as
 *       the session VAD, only one VAD stream is opened; {@code SharedVadStream} receives frames
 *       before VAD and receives {@link VadEvent}s synchronously from {@code drainVad} (B11).
 *   <li>Independent bounded {@link AsyncChannel} branch queues isolate VAD, STT, and EOT audio
 *       consumers so slow STT backpressure never blocks VAD or EOT (B12).
 *   <li>Clean audio EOF calls {@code flush()} + {@code endInput()} (never {@code reset()}), while
 *       unexpected premature provider EOF triggers bounded exponential backoff retry (B10, B12).
 *   <li>Stream reuse requires reference identity ({@code ==}) plus options equality (B12).
 *   <li>High-frequency {@link VadEvent.Type#INFERENCE_DONE} progress events coalesce to one queued
 *       loop delivery while {@code START_OF_SPEECH}/{@code END_OF_SPEECH} boundaries drain strictly
 *       in order after any prior pending progress event (B27).
 * </ul>
 */
public final class InputPump implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(InputPump.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(20);
    private static final long INITIAL_RETRY_MILLIS = 100;
    private static final long MAX_RETRY_MILLIS = 5_000;
    private static final int BRANCH_CAPACITY = 256;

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
    private final AtomicLong sampleFence = new AtomicLong(-1L);
    private final AtomicLong latestSampleIndex = new AtomicLong();
    private final AtomicLong latestElapsedNanos = new AtomicLong();
    private final AtomicReference<PendingInferenceDone> pendingInferenceDone =
            new AtomicReference<>();
    private final AtomicBoolean inferenceDrainScheduled = new AtomicBoolean();

    private final AudioFormatNormalizer normalizer =
            new AudioFormatNormalizer(AudioTimeline.DEFAULT_SAMPLE_RATE);
    private final AudioTimeline timeline = new AudioTimeline(AudioTimeline.DEFAULT_SAMPLE_RATE);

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
            startAttempt(null, null, null);
        }
    }

    /**
     * Rebinds provider configuration after handoff using strict reference identity ({@code ==}).
     *
     * <p>Unchanged VAD, STT (+ {@code sttNode} + {@code sttOptions}), and streaming EOT slots are
     * transferred atomically; overridden streams are drained off-loop and reopened. Queued events
     * from before the handoff are fenced by incrementing {@link #eventEpoch}, clearing any pending
     * coalesced progress event, and advancing the sample fence for sample-indexed VAD events.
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
        boolean oldShared = isSharedVad(oldAgent, oldProviders);
        boolean newShared = isSharedVad(newAgent, newProviders);
        boolean sameVad = oldProviders != null && oldProviders.vad() == newProviders.vad();
        boolean sameStt = oldProviders != null
                && oldAgent != null
                && oldProviders.stt() == newProviders.stt()
                && oldAgent.sttNode().orElse(null) == newAgent.sttNode().orElse(null)
                && Objects.equals(oldProviders.sttOptions(), newProviders.sttOptions())
                && oldShared == newShared
                && (!newShared || sameVad);
        boolean sameEot = isSameEot(oldProviders, newProviders);

        this.agent = newAgent;
        this.providers = newProviders;
        eventEpoch.incrementAndGet();
        pendingInferenceDone.set(null);
        if (sameVad) {
            sampleFence.set(latestSampleIndex.get());
        } else {
            sampleFence.set(-1L);
        }
        if (!started) {
            return;
        }
        failureCount = 0;
        cancelRetryTimer();
        boolean needs = needsInput(newProviders);
        Attempt attempt = currentAttempt;
        if (attempt != null && attempt.isFailed()) {
            if (!attempt.drainCompleted.get()) {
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
                    beginSwap(attempt, false, false, false);
                }
            } else if (swapInProgress) {
                configVersion++;
            }
            return;
        }
        if (attempt == null) {
            if (!swapInProgress) {
                startAttempt(null, null, null);
            } else {
                configVersion++;
            }
            return;
        }
        if (sameVad && sameStt && sameEot) {
            return;
        }
        if (swapInProgress) {
            configVersion++;
            return;
        }
        beginSwap(attempt, sameVad, sameStt, sameEot);
    }

    /** Returns the latest monotonic canonical 16 kHz sample index observed on input. */
    public long currentSampleIndex() {
        return latestSampleIndex.get();
    }

    /** Returns the latest cumulative media duration derived from the monotonic sample timeline. */
    public Duration currentElapsed() {
        return Duration.ofNanos(latestElapsedNanos.get());
    }

    /** Forwards a user speech-start boundary to the active streaming EOT detector, if any. */
    public void onUserSpeechStart(TurnDetector.SpeechBoundary boundary) {
        Objects.requireNonNull(boundary, "boundary");
        EotSlot slot = activeEotSlot();
        if (slot != null) {
            slot.onUserSpeechStart(boundary);
        }
    }

    /** Forwards a user speech-end boundary to the active streaming EOT detector, if any. */
    public void onUserSpeechEnd(TurnDetector.SpeechBoundary boundary) {
        Objects.requireNonNull(boundary, "boundary");
        EotSlot slot = activeEotSlot();
        if (slot != null) {
            slot.onUserSpeechEnd(boundary);
        }
    }

    /** Forwards agent speech start using the current canonical sample index. */
    public void onAgentSpeechStart() {
        onAgentSpeechStart(latestSampleIndex.get());
    }

    /** Forwards agent speech start to the active streaming EOT detector, if any. */
    public void onAgentSpeechStart(long sampleIndex) {
        EotSlot slot = activeEotSlot();
        if (slot != null) {
            slot.onAgentSpeechStart(Math.max(0L, sampleIndex));
        }
    }

    /** Forwards agent speech end using the current canonical sample index. */
    public void onAgentSpeechEnd() {
        onAgentSpeechEnd(latestSampleIndex.get());
    }

    /** Forwards agent speech end to the active streaming EOT detector, if any. */
    public void onAgentSpeechEnd(long sampleIndex) {
        EotSlot slot = activeEotSlot();
        if (slot != null) {
            slot.onAgentSpeechEnd(Math.max(0L, sampleIndex));
        }
    }

    /** Invokes streaming EOT prediction on the active {@link TurnDetector.Stream}, if open. */
    public CompletableFuture<TurnDetector.Prediction> predictEot(
            TurnDetector.PredictionRequest request, CancellationToken cancellationToken) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        EotSlot slot = activeEotSlot();
        if (slot == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("No active TurnDetector stream"));
        }
        return slot.predict(request, cancellationToken);
    }

    /** Cancels an in-flight EOT prediction on the active stream without failing when absent. */
    public void cancelEotPrediction(long requestId) {
        EotSlot slot = activeEotSlot();
        if (slot != null) {
            slot.cancelPrediction(requestId);
        }
    }

    /** Resets the active EOT stream for the supplied turn id without failing when absent. */
    public void resetEot(long turnId) {
        EotSlot slot = activeEotSlot();
        if (slot != null) {
            slot.reset(Math.max(0L, turnId));
        }
    }

    /** Fences queued events immediately, then cancels the active attempt off-loop on the loop. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        pendingInferenceDone.set(null);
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
        pendingInferenceDone.set(null);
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
        pendingInferenceDone.set(null);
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
            attempt.abortBranches();
            attempt.source.cancel();
            attempt.closeOwnedSlots();
        }
    }

    /** Starts a swap only after atomically claiming live unchanged slots for transfer. */
    private void beginSwap(Attempt attempt, boolean sameVad, boolean sameStt, boolean sameEot) {
        swapInProgress = true;
        long version = ++configVersion;
        generation.incrementAndGet();
        currentAttempt = null;
        VadSlot reuseVad = sameVad ? attempt.claimVadForTransfer() : null;
        SttSlot reuseStt = sameStt ? attempt.claimSttForTransfer() : null;
        EotSlot reuseEot = sameEot ? attempt.claimEotForTransfer() : null;
        try {
            tasks.spawn("pipeline-input-reconfigure", ignored -> {
                drainOldAttempt(attempt);
                try {
                    loop.execute(() -> finishReconfigure(version, reuseVad, reuseStt, reuseEot));
                } catch (IllegalStateException closedLoop) {
                    closeSlot(reuseVad);
                    closeSlot(reuseStt);
                    closeSlot(reuseEot);
                }
            });
        } catch (IllegalStateException closedTasks) {
            swapInProgress = false;
            attempt.markCancelled();
            attempt.cancelTasks();
            attempt.abortBranches();
            attempt.source.cancel();
            attempt.closeOwnedSlots();
            closeSlot(reuseVad);
            closeSlot(reuseStt);
            closeSlot(reuseEot);
        }
    }

    /** Publishes a fresh attempt or discards superseded transferred slots. */
    private void finishReconfigure(
            long version, VadSlot reuseVad, SttSlot reuseStt, EotSlot reuseEot) {
        swapInProgress = false;
        if (closed.get() || !started) {
            closeSlot(reuseVad);
            closeSlot(reuseStt);
            closeSlot(reuseEot);
            return;
        }
        if (version != configVersion) {
            closeSlot(reuseVad);
            closeSlot(reuseStt);
            closeSlot(reuseEot);
            if (needsInput(providers) && currentAttempt == null && !swapInProgress) {
                startAttempt(null, null, null);
            }
            return;
        }
        if (!needsInput(providers) || currentAttempt != null) {
            closeSlot(reuseVad);
            closeSlot(reuseStt);
            closeSlot(reuseEot);
            return;
        }
        startAttempt(reuseVad, reuseStt, reuseEot);
    }

    /** Drains a superseded attempt off-loop before its surviving streams move to a new attempt. */
    private void drainOldAttempt(Attempt attempt) {
        attempt.markCancelled();
        attempt.source.cancel();
        attempt.abortBranches();
        attempt.cancelTasks();
        attempt.closeOwnedSlots();
        attempt.awaitMain();
        for (TaskGroup.Task task : attempt.snapshotWorkers()) {
            awaitTask(task);
        }
        attempt.closeOwnedSlots();
    }

    /** Drains a failed attempt completely before its replacement is scheduled. */
    private void drainFailedAttempt(Attempt attempt) {
        attempt.abortBranches();
        attempt.cancelTasks();
        attempt.closeOwnedSlots();
        attempt.awaitMain();
        for (TaskGroup.Task task : attempt.snapshotWorkers()) {
            awaitTask(task);
        }
        attempt.closeOwnedSlots();
    }

    private static void awaitTask(TaskGroup.Task task) {
        if (task == null) {
            return;
        }
        task.completion().handle((ignored, failure) -> null).join();
    }

    /** Starts one attempt on-loop; a failed attempt never competes with its replacement reader. */
    private void startAttempt(VadSlot reuseVad, SttSlot reuseStt, EotSlot reuseEot) {
        ensureLoop();
        if (closed.get() || !started || !needsInput(providers)) {
            closeSlot(reuseVad);
            closeSlot(reuseStt);
            closeSlot(reuseEot);
            return;
        }
        Attempt attempt = new Attempt(
                generation.incrementAndGet(),
                configVersion,
                CancellationToken.source(),
                agent,
                providers,
                reuseVad,
                reuseStt,
                reuseEot);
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
            attempt.abortBranches();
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
        attempt.abortBranches();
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
            startAttempt(null, null, null);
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
                startAttempt(null, null, null);
            });
        } catch (IllegalStateException closedLoop) {
            retryTimer = null;
        }
    }

    private void cancelRetryTimer() {
        if (retryTimer != null) {
            retryTimer.cancel();
            retryTimer = null;
        }
    }

    /** Opens streams, starts independent branch/event workers, and pumps normalized audio until EOF. */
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
            EotSlot eot = attempt.getEot();
            if (vad == null && stt == null && eot == null) {
                return;
            }

            List<TaskGroup.Task> workers = new ArrayList<>();
            BranchQueue vadBranch = null;
            BranchQueue sttBranch = null;
            BranchQueue eotBranch = null;

            if (vad != null) {
                vadBranch = new BranchQueue(BRANCH_CAPACITY);
                attempt.registerBranch(vadBranch);
                BranchQueue activeVadBranch = vadBranch;
                workers.add(attempt.spawnWorker(
                        "vad-input", () -> runVadBranch(attempt, vad, activeVadBranch)));
                workers.add(attempt.spawnWorker(
                        "vad-events", () -> drainVad(attempt, vad, stt)));
            }
            if (stt != null) {
                if (stt.sharedVad == null) {
                    sttBranch = new BranchQueue(BRANCH_CAPACITY);
                    attempt.registerBranch(sttBranch);
                    BranchQueue activeSttBranch = sttBranch;
                    workers.add(attempt.spawnWorker(
                            "stt-input", () -> runSttBranch(attempt, stt, activeSttBranch)));
                }
                workers.add(attempt.spawnWorker(
                        "stt-events", () -> drainStt(attempt, stt)));
            }
            if (eot != null) {
                eotBranch = new BranchQueue(BRANCH_CAPACITY);
                attempt.registerBranch(eotBranch);
                BranchQueue activeEotBranch = eotBranch;
                workers.add(attempt.spawnWorker(
                        "eot-input", () -> runEotBranch(attempt, eot, activeEotBranch)));
            }

            pumpAudio(attempt, source, vadBranch, sttBranch, eotBranch);

            // Clean audio EOF: flush resampler tail, mark clean EOF, then call endInput() (never reset).
            attempt.inputEnded.set(true);
            AudioFrame tail = normalizer.flush();
            if (tail.samplesPerChannel() > 0) {
                advanceTimeline(tail.samplesPerChannel());
                dispatchNormalizedFrame(attempt, source, tail, stt, vadBranch, sttBranch, eotBranch);
            }
            if (stt != null && stt.sharedVad != null) {
                stt.sharedVad.flush();
                stt.sharedVad.endInput();
            }
            if (vadBranch != null) {
                vadBranch.end(source);
            }
            if (sttBranch != null) {
                sttBranch.end(source);
            }
            if (eotBranch != null) {
                eotBranch.end(source);
            }
            for (TaskGroup.Task worker : workers) {
                worker.completion().join();
            }
            source.throwIfCancelled();
            if (attempt.isCancelled()) {
                throw new CancellationException("Input attempt cancelled");
            }
        } finally {
            attempt.abortBranches();
            attempt.closeOwnedSlots();
        }
    }

    /** Opens only non-reused streams, sharing a single VAD stream when SttStreamAdapter matches. */
    private void openStreams(Attempt attempt) {
        boolean sharedVad = isSharedVad(attempt.agent, attempt.providers);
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
            SharedVadStream sharedStream = null;
            try {
                if (sharedVad) {
                    SttStreamAdapter adapter = (SttStreamAdapter) attempt.providers.stt();
                    sharedStream = Objects.requireNonNull(
                            adapter.openSharedStream(options, streamToken),
                            "adapter.openSharedStream() returned null");
                    stream = sharedStream;
                } else if (attempt.agent.sttNode().isPresent()) {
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
            SttSlot slot = new SttSlot(stream, sharedStream, streamToken, options.language());
            if (!attempt.installStt(slot)) {
                throw new CancellationException("Input attempt cancelled");
            }
        }
        if (attempt.providers.mode() == TurnMode.EOT
                && attempt.providers.turnDetector() != null
                && !attempt.hasEot()) {
            if (attempt.isCancelled()) {
                throw new CancellationException("Input attempt cancelled");
            }
            CancellationToken.Source streamToken = CancellationToken.source();
            TurnDetector.Stream stream;
            try {
                TurnDetector.StreamOptions streamOptions = new TurnDetector.StreamOptions(
                        AudioTimeline.DEFAULT_SAMPLE_RATE,
                        normalizeLanguage(attempt.providers.sttOptions().language()));
                stream = Objects.requireNonNull(
                        attempt.providers.turnDetector().openStream(streamOptions, streamToken),
                        "turnDetector.openStream() returned null");
            } catch (Throwable failure) {
                streamToken.cancel();
                throw Exceptions.propagate(failure);
            }
            EotSlot slot = new EotSlot(stream, streamToken);
            if (!attempt.installEot(slot)) {
                throw new CancellationException("Input attempt cancelled");
            }
        }
    }

    /** Polls input frames, normalizes to 16 kHz mono, advances the timeline, and fans out. */
    private void pumpAudio(
            Attempt attempt,
            CancellationToken source,
            BranchQueue vadBranch,
            BranchQueue sttBranch,
            BranchQueue eotBranch) {
        AsyncStream<AudioFrame> frames = audioInput.frames();
        SttSlot stt = attempt.getStt();
        while (!source.isCancelled()) {
            Optional<AudioFrame> polled = frames.poll(POLL_TIMEOUT);
            if (polled.isPresent()) {
                source.throwIfCancelled();
                AudioFrame raw = polled.get();
                if (discardAudio.getAsBoolean()) {
                    continue;
                }
                AudioFrame normalized = normalizer.normalize(raw);
                timeline.syncEpoch(normalizer.epoch());
                if (normalized.samplesPerChannel() == 0) {
                    continue;
                }
                advanceTimeline(normalized.samplesPerChannel());
                dispatchNormalizedFrame(
                        attempt, source, normalized, stt, vadBranch, sttBranch, eotBranch);
                continue;
            }
            if (frames.isEnded()) {
                return;
            }
        }
        source.throwIfCancelled();
    }

    private void dispatchNormalizedFrame(
            Attempt attempt,
            CancellationToken source,
            AudioFrame frame,
            SttSlot stt,
            BranchQueue vadBranch,
            BranchQueue sttBranch,
            BranchQueue eotBranch) {
        // B11: Push to SharedVadStream before VAD so samples exist before matching VadEvents arrive.
        if (stt != null && stt.sharedVad != null) {
            stt.sharedVad.pushFrame(frame);
        }
        if (vadBranch != null) {
            vadBranch.send(frame, source);
        }
        if (sttBranch != null) {
            // B12: Never let a slow STT backend stall VAD or EOT audio inflow.
            if (!sttBranch.trySendFrame(frame)) {
                sttBranch.logOverflowOnce("STT");
            }
        }
        if (eotBranch != null) {
            if (!eotBranch.trySendFrame(frame)) {
                eotBranch.logOverflowOnce("EOT");
            }
        }
    }

    private void advanceTimeline(int samples) {
        long index = timeline.advance(samples);
        latestSampleIndex.set(index);
        latestElapsedNanos.set(timeline.elapsed().toNanos());
    }

    private void runVadBranch(Attempt attempt, VadSlot slot, BranchQueue branch) {
        while (!attempt.source.isCancelled()) {
            Optional<BranchItem> next = branch.channel.next();
            if (next.isEmpty()) {
                return;
            }
            BranchItem item = next.get();
            if (item.end()) {
                slot.stream.flush();
                slot.stream.endInput();
                return;
            }
            slot.stream.pushFrame(item.frame());
        }
    }

    private void runSttBranch(Attempt attempt, SttSlot slot, BranchQueue branch) {
        while (!attempt.source.isCancelled()) {
            Optional<BranchItem> next = branch.channel.next();
            if (next.isEmpty()) {
                return;
            }
            BranchItem item = next.get();
            if (item.end()) {
                slot.stream.flush();
                slot.stream.endInput();
                return;
            }
            slot.stream.pushFrame(item.frame());
        }
    }

    private void runEotBranch(Attempt attempt, EotSlot slot, BranchQueue branch) {
        while (!attempt.source.isCancelled()) {
            Optional<BranchItem> next = branch.channel.next();
            if (next.isEmpty()) {
                return;
            }
            BranchItem item = next.get();
            if (item.end()) {
                return;
            }
            slot.pushAudio(item.frame());
        }
    }

    /**
     * Drains VAD events, feeding shared-VAD batch STT synchronously, detecting unexpected early
     * EOF, and coalescing {@link VadEvent.Type#INFERENCE_DONE} progress events (B11, B12, B27).
     */
    private void drainVad(Attempt attempt, VadSlot slot, SttSlot sttSlot) {
        AsyncStream<VadEvent> events = slot.stream.events();
        SharedVadStream shared = sttSlot == null ? null : sttSlot.sharedVad;
        boolean completedCleanly = false;
        try {
            while (!attempt.source.isCancelled()) {
                Optional<VadEvent> next = events.next();
                if (next.isEmpty()) {
                    completedCleanly = true;
                    if (!attempt.source.isCancelled()
                            && !attempt.isCancelled()
                            && !attempt.inputEnded.get()) {
                        throw new IllegalStateException(
                                "VAD stream ended unexpectedly before audio EOF");
                    }
                    return;
                }
                VadEvent event = next.get();
                long epoch = eventEpoch.get();
                if (shared != null) {
                    shared.onVadEvent(event);
                }
                if (event.sampleIndex() > 0 && event.sampleIndex() <= sampleFence.get()) {
                    continue;
                }
                if (event.type() == VadEvent.Type.INFERENCE_DONE) {
                    enqueueCoalescedInferenceDone(attempt.generationKey, epoch, event);
                } else {
                    dispatchOrderedBoundary(attempt.generationKey, epoch, event);
                }
            }
        } finally {
            if (shared != null && completedCleanly && !attempt.source.isCancelled()) {
                shared.completeVadEvents();
            }
        }
    }

    /** Stores only the newest pending INFERENCE_DONE and schedules at most one loop drain. */
    private void enqueueCoalescedInferenceDone(long generationKey, long epoch, VadEvent event) {
        pendingInferenceDone.set(new PendingInferenceDone(generationKey, epoch, event));
        if (inferenceDrainScheduled.compareAndSet(false, true)) {
            try {
                loop.execute(this::deliverCoalescedInferenceDone);
            } catch (IllegalStateException closedLoop) {
                inferenceDrainScheduled.set(false);
                pendingInferenceDone.set(null);
            }
        }
    }

    /** Delivers the latest coalesced INFERENCE_DONE on-loop and re-arms if another arrived. */
    private void deliverCoalescedInferenceDone() {
        PendingInferenceDone pending = pendingInferenceDone.getAndSet(null);
        inferenceDrainScheduled.set(false);
        if (pending != null
                && isCurrent(pending.generationKey())
                && eventEpoch.get() == pending.epoch()) {
            vadListener.accept(pending.event());
        }
        if (pendingInferenceDone.get() != null
                && inferenceDrainScheduled.compareAndSet(false, true)) {
            try {
                loop.execute(this::deliverCoalescedInferenceDone);
            } catch (IllegalStateException closedLoop) {
                inferenceDrainScheduled.set(false);
                pendingInferenceDone.set(null);
            }
        }
    }

    /** Flushes any pending INFERENCE_DONE before delivering a boundary event strictly in order. */
    private void dispatchOrderedBoundary(long generationKey, long epoch, VadEvent boundary) {
        PendingInferenceDone prior = pendingInferenceDone.getAndSet(null);
        try {
            loop.execute(() -> {
                if (prior != null
                        && isCurrent(prior.generationKey())
                        && eventEpoch.get() == prior.epoch()) {
                    vadListener.accept(prior.event());
                }
                if (isCurrent(generationKey) && eventEpoch.get() == epoch) {
                    vadListener.accept(boundary);
                }
            });
        } catch (IllegalStateException closedLoop) {
            // Loop closed; stale VAD events are dropped.
        }
    }

    /** Drains STT events, detecting unexpected early EOF and resolving event language. */
    private void drainStt(Attempt attempt, SttSlot slot) {
        AsyncStream<SpeechEvent> events = slot.stream.events();
        while (!attempt.source.isCancelled()) {
            Optional<SpeechEvent> next = events.next();
            if (next.isEmpty()) {
                if (!attempt.source.isCancelled()
                        && !attempt.isCancelled()
                        && !attempt.inputEnded.get()) {
                    throw new IllegalStateException(
                            "STT stream ended unexpectedly before audio EOF");
                }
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

    private EotSlot activeEotSlot() {
        Attempt attempt = currentAttempt;
        return attempt == null ? null : attempt.getEot();
    }

    private boolean isCurrent(long expectedGeneration) {
        return started && !closed.get() && generation.get() == expectedGeneration;
    }

    private void closeAttemptOffLoop(Attempt attempt) {
        try {
            tasks.spawn("pipeline-input-close", ignored -> {
                attempt.cancelTasks();
                attempt.abortBranches();
                attempt.source.cancel();
                attempt.closeOwnedSlots();
            });
        } catch (IllegalStateException closedTasks) {
            Thread.ofVirtual()
                    .name("pipeline-input-close-fallback")
                    .start(() -> {
                        attempt.cancelTasks();
                        attempt.abortBranches();
                        attempt.source.cancel();
                        attempt.closeOwnedSlots();
                    });
        }
    }

    /** Returns whether the effective provider set requires input polling. */
    public static boolean needsInput(ProviderSet providers) {
        return providers != null
                && (providers.vad() != null
                        || providers.stt() != null
                        || (providers.mode() == TurnMode.EOT
                                && providers.turnDetector() != null));
    }

    /** Returns true only when STT is an {@link SttStreamAdapter} sharing the exact same VAD. */
    private static boolean isSharedVad(Agent agent, ProviderSet providers) {
        return agent != null
                && providers != null
                && agent.sttNode().isEmpty()
                && providers.vad() != null
                && providers.stt() instanceof SttStreamAdapter adapter
                && adapter.vad() == providers.vad();
    }

    private static boolean isSameEot(ProviderSet oldProviders, ProviderSet newProviders) {
        if (oldProviders == null || newProviders == null) {
            return false;
        }
        TurnDetector oldDetector = oldProviders.mode() == TurnMode.EOT
                ? oldProviders.turnDetector()
                : null;
        TurnDetector newDetector = newProviders.mode() == TurnMode.EOT
                ? newProviders.turnDetector()
                : null;
        if (oldDetector != newDetector) {
            return false;
        }
        return newDetector == null
                || Objects.equals(
                        normalizeLanguage(oldProviders.sttOptions().language()),
                        normalizeLanguage(newProviders.sttOptions().language()));
    }

    private static String normalizeLanguage(String language) {
        if (language == null) {
            return null;
        }
        String stripped = language.strip();
        return stripped.isEmpty() || "auto".equalsIgnoreCase(stripped) ? null : stripped;
    }

    private void ensureLoop() {
        if (!loop.isOnLoop()) {
            throw new IllegalStateException("InputPump must run on the session loop");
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

    private static void closeSlot(EotSlot slot) {
        if (slot != null) {
            slot.close();
        }
    }

    private record PendingInferenceDone(long generationKey, long epoch, VadEvent event) {
    }

    private record BranchItem(AudioFrame frame, boolean end) {
        static final BranchItem END = new BranchItem(null, true);

        static BranchItem frame(AudioFrame frame) {
            return new BranchItem(Objects.requireNonNull(frame, "frame"), false);
        }
    }

    /** Bounded branch queue decoupling slow consumers from upstream audio pumping. */
    private static final class BranchQueue {
        private final AsyncChannel<BranchItem> channel;
        private final AtomicBoolean overflowLogged = new AtomicBoolean();

        private BranchQueue(int capacity) {
            this.channel = new AsyncChannel<>(capacity);
        }

        private void send(AudioFrame frame, CancellationToken token) {
            channel.send(BranchItem.frame(frame), token);
        }

        private boolean trySendFrame(AudioFrame frame) {
            boolean accepted = channel.trySend(BranchItem.frame(frame));
            if (accepted) {
                overflowLogged.set(false);
            }
            return accepted;
        }

        private void end(CancellationToken token) {
            if (!channel.trySend(BranchItem.END)) {
                channel.complete();
                return;
            }
            channel.complete();
        }

        private void abort() {
            channel.abort();
        }

        private void logOverflowOnce(String name) {
            if (overflowLogged.compareAndSet(false, true)) {
                LOGGER.warn("{} input branch queue saturated; dropping frame to protect VAD", name);
            }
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
        private final List<TaskGroup.Task> workers = new ArrayList<>();
        private final List<BranchQueue> branches = new ArrayList<>();
        private final CompletableFuture<Void> mainCompleted = new CompletableFuture<>();
        private final AtomicBoolean failureClaimed = new AtomicBoolean();
        private final AtomicBoolean drainCompleted = new AtomicBoolean();
        private final AtomicBoolean inputEnded = new AtomicBoolean();

        private VadSlot vad;
        private SttSlot stt;
        private EotSlot eot;
        private boolean cancelled;
        private boolean keepVad;
        private boolean keepStt;
        private boolean keepEot;
        private TaskGroup.Task mainTask;

        private Attempt(
                long generationKey,
                long configVersion,
                CancellationToken.Source source,
                Agent agent,
                ProviderSet providers,
                VadSlot reusedVad,
                SttSlot reusedStt,
                EotSlot reusedEot) {
            this.generationKey = generationKey;
            this.configVersion = configVersion;
            this.source = source;
            this.agent = agent;
            this.providers = providers;
            this.vad = reusedVad;
            this.stt = reusedStt;
            this.eot = reusedEot;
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

        private EotSlot getEot() {
            lock.lock();
            try {
                return eot;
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

        private boolean hasEot() {
            lock.lock();
            try {
                return eot != null;
            } finally {
                lock.unlock();
            }
        }

        private void registerBranch(BranchQueue branch) {
            lock.lock();
            try {
                branches.add(branch);
                if (cancelled) {
                    branch.abort();
                }
            } finally {
                lock.unlock();
            }
        }

        private void abortBranches() {
            List<BranchQueue> snapshot;
            lock.lock();
            try {
                snapshot = new ArrayList<>(branches);
            } finally {
                lock.unlock();
            }
            for (BranchQueue branch : snapshot) {
                branch.abort();
            }
        }

        private void markCancelled() {
            lock.lock();
            try {
                cancelled = true;
            } finally {
                lock.unlock();
            }
        }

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

        private boolean installEot(EotSlot slot) {
            boolean accepted;
            lock.lock();
            try {
                accepted = !cancelled && eot == null;
                if (accepted) {
                    eot = slot;
                }
            } finally {
                lock.unlock();
            }
            if (!accepted) {
                slot.close();
            }
            return accepted;
        }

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

        private EotSlot claimEotForTransfer() {
            lock.lock();
            try {
                if (cancelled || eot == null) {
                    return null;
                }
                keepEot = true;
                return eot;
            } finally {
                lock.unlock();
            }
        }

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

        private TaskGroup.Task spawnWorker(String name, Runnable action) {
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
                workers.add(task);
                return task;
            } finally {
                lock.unlock();
            }
        }

        private void cancelTasks() {
            List<TaskGroup.Task> targets = new ArrayList<>();
            lock.lock();
            try {
                cancelled = true;
                if (mainTask != null) {
                    targets.add(mainTask);
                }
                targets.addAll(workers);
            } finally {
                lock.unlock();
            }
            for (TaskGroup.Task task : targets) {
                if (!task.isDone()) {
                    task.cancel();
                }
            }
        }

        private List<TaskGroup.Task> snapshotWorkers() {
            lock.lock();
            try {
                return new ArrayList<>(workers);
            } finally {
                lock.unlock();
            }
        }

        private void closeOwnedSlots() {
            VadSlot closeVad = null;
            SttSlot closeStt = null;
            EotSlot closeEot = null;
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
                if (!keepEot && eot != null) {
                    closeEot = eot;
                    eot = null;
                }
            } finally {
                lock.unlock();
            }
            closeSlot(closeVad);
            closeSlot(closeStt);
            closeSlot(closeEot);
        }

        private void completeMain() {
            mainCompleted.complete(null);
        }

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

    /** STT stream with optional shared-VAD handle and negotiated language. */
    private static final class SttSlot {
        private final SttStream stream;
        private final SharedVadStream sharedVad;
        private final CancellationToken.Source token;
        private final String language;
        private final AtomicBoolean closed = new AtomicBoolean();

        private SttSlot(
                SttStream stream,
                SharedVadStream sharedVad,
                CancellationToken.Source token,
                String language) {
            this.stream = stream;
            this.sharedVad = sharedVad;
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

    /** Thread-safe wrapper around one session's streaming {@link TurnDetector.Stream}. */
    private static final class EotSlot {
        private final TurnDetector.Stream stream;
        private final CancellationToken.Source token;
        private final ReentrantLock lock = new ReentrantLock();
        private final AtomicBoolean closed = new AtomicBoolean();

        private EotSlot(TurnDetector.Stream stream, CancellationToken.Source token) {
            this.stream = stream;
            this.token = token;
        }

        private void pushAudio(AudioFrame frame) {
            if (closed.get()) {
                return;
            }
            lock.lock();
            try {
                if (!closed.get()) {
                    stream.pushAudio(frame);
                }
            } finally {
                lock.unlock();
            }
        }

        private void onUserSpeechStart(TurnDetector.SpeechBoundary boundary) {
            if (closed.get()) {
                return;
            }
            lock.lock();
            try {
                if (!closed.get()) {
                    stream.onUserSpeechStart(boundary);
                }
            } finally {
                lock.unlock();
            }
        }

        private void onUserSpeechEnd(TurnDetector.SpeechBoundary boundary) {
            if (closed.get()) {
                return;
            }
            lock.lock();
            try {
                if (!closed.get()) {
                    stream.onUserSpeechEnd(boundary);
                }
            } finally {
                lock.unlock();
            }
        }

        private void onAgentSpeechStart(long sampleIndex) {
            if (closed.get()) {
                return;
            }
            lock.lock();
            try {
                if (!closed.get()) {
                    stream.onAgentSpeechStart(sampleIndex);
                }
            } finally {
                lock.unlock();
            }
        }

        private void onAgentSpeechEnd(long sampleIndex) {
            if (closed.get()) {
                return;
            }
            lock.lock();
            try {
                if (!closed.get()) {
                    stream.onAgentSpeechEnd(sampleIndex);
                }
            } finally {
                lock.unlock();
            }
        }

        private CompletableFuture<TurnDetector.Prediction> predict(
                TurnDetector.PredictionRequest request, CancellationToken cancellationToken) {
            if (closed.get()) {
                return CompletableFuture.failedFuture(
                        new CancellationException("TurnDetector stream is closed"));
            }
            lock.lock();
            try {
                if (closed.get()) {
                    return CompletableFuture.failedFuture(
                            new CancellationException("TurnDetector stream is closed"));
                }
                return Objects.requireNonNull(
                        stream.predict(request, cancellationToken),
                        "turnDetector.stream.predict() returned null");
            } catch (Throwable failure) {
                return CompletableFuture.failedFuture(Exceptions.unwrap(failure));
            } finally {
                lock.unlock();
            }
        }

        private void cancelPrediction(long requestId) {
            if (closed.get()) {
                return;
            }
            lock.lock();
            try {
                if (!closed.get()) {
                    stream.cancelPrediction(requestId);
                }
            } finally {
                lock.unlock();
            }
        }

        private void reset(long turnId) {
            if (closed.get()) {
                return;
            }
            lock.lock();
            try {
                if (!closed.get()) {
                    stream.reset(turnId);
                }
            } finally {
                lock.unlock();
            }
        }

        private void close() {
            if (closed.compareAndSet(false, true)) {
                try {
                    token.cancel();
                } catch (Throwable ignored) {
                    // Provider cleanup is best-effort.
                }
                lock.lock();
                try {
                    stream.close();
                } catch (Throwable ignored) {
                    // Provider cleanup is best-effort.
                } finally {
                    lock.unlock();
                }
            }
        }
    }
}
