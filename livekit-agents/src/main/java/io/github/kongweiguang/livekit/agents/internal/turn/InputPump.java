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
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Owns normalized 16 kHz mono audio fan-out, shared VAD/batch-STT wiring, dedicated streaming EOT
 * actor execution, ordered coalesced VAD progress delivery, and generation-fenced stream restarts.
 *
 * <p>Key design invariants:
 * <ul>
 *   <li>All incoming audio passes through {@link AudioFormatNormalizer} and advances a single
 *       monotonic {@link AudioTimeline} anchored to {@link #timelineOrigin} (P1-04).
 *   <li>When {@link SttStreamAdapter} shares the exact same {@code Vad} instance ({@code ==}) as
 *       the session VAD, only one VAD stream is opened; {@code SharedVadStream} receives frames
 *       before VAD and receives {@link VadEvent}s synchronously from {@code drainVad} (B11).
 *   <li>Independent bounded {@link AsyncChannel} branch queues isolate VAD, STT, and EOT audio
 *       consumers. Clean EOF calls {@link AsyncChannel#complete()} directly so even a full
 *       256-frame queue drains every frame before invoking {@code flush()} and {@code endInput()}
 *       exactly once (P0-02 / B10).
 *   <li>STT streams are never reused across agent handoff; each stream binds an immutable
 *       {@code sttEpoch} captured at creation time so late stale finals from an old ASR are always
 *       dropped (P0-07 / B12).
 *   <li>Streaming EOT runs inside a dedicated single virtual-thread {@link EotActor} with immediate
 *       off-lock token cancellation so stalled provider calls never block {@link SessionLoop} or
 *       {@link #close()} (P0-10).
 *   <li>Ordered {@link PendingVadBatch} coalescing collapses consecutive {@code INFERENCE_DONE}
 *       progress events only while unsealed at the queue tail, sealing before any speech boundary
 *       so later progress never jumps ahead of {@code END_OF_SPEECH} (P1-01 / B27).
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
    private final Clock clock;
    private final Runnable eotDegradedToVadListener;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicLong generation = new AtomicLong();
    private final AtomicLong eventEpoch = new AtomicLong();
    private final AtomicLong sampleFence = new AtomicLong(-1L);
    private final AtomicLong latestSampleIndex = new AtomicLong();
    private final AtomicLong latestElapsedNanos = new AtomicLong();
    private final AtomicReference<ClockAnchor> clockAnchor = new AtomicReference<>();
    private final AtomicReference<Instant> lastMappedInstant = new AtomicReference<>();
    private final AtomicBoolean discontinuityPending = new AtomicBoolean();
    // Preserves a frame already polled from audioInput when reconfigure cancels the old attempt.
    private final AtomicReference<AudioFrame> stashedFrame = new AtomicReference<>();

    private final ReentrantLock vadQueueLock = new ReentrantLock();
    private final ArrayDeque<PendingVadBatch> vadQueue = new ArrayDeque<>();
    private boolean vadDrainScheduled;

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
        this(loop, tasks, audioInput, vadListener, sttListener, errorReporter,
                () -> false, Clock.systemUTC(), () -> { });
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
        this(loop, tasks, audioInput, vadListener, sttListener, errorReporter,
                discardAudio, Clock.systemUTC(), () -> { });
    }

    /** Creates a pump anchored to {@code clock} with an optional {@link TurnMode#AUTO} fallback hook. */
    public InputPump(
            SessionLoop loop,
            TaskGroup tasks,
            AudioInput audioInput,
            Consumer<VadEvent> vadListener,
            BiConsumer<SpeechEvent, String> sttListener,
            Consumer<Throwable> errorReporter,
            BooleanSupplier discardAudio,
            Clock clock,
            Runnable eotDegradedToVadListener) {
        this.loop = Objects.requireNonNull(loop, "loop");
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.audioInput = Objects.requireNonNull(audioInput, "audioInput");
        this.vadListener = Objects.requireNonNull(vadListener, "vadListener");
        this.sttListener = Objects.requireNonNull(sttListener, "sttListener");
        this.errorReporter = Objects.requireNonNull(errorReporter, "errorReporter");
        this.discardAudio = Objects.requireNonNull(discardAudio, "discardAudio");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.eotDegradedToVadListener = eotDegradedToVadListener == null
                ? () -> { }
                : eotDegradedToVadListener;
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
     * <p>Unchanged VAD and streaming EOT actors may be reused by reference identity ({@code ==}).
     * STT streams are ALWAYS closed and reopened under a fresh immutable {@code sttEpoch} so
     * blocked or slow ASR instances from the previous agent can never emit stale transcripts into
     * the new agent (P0-07 / B12).
     */
    public void reconfigure(Agent newAgent, ProviderSet newProviders) {
        ensureLoop();
        Objects.requireNonNull(newAgent, "newAgent");
        Objects.requireNonNull(newProviders, "newProviders");
        if (closed.get()) {
            return;
        }
        ProviderSet oldProviders = this.providers;
        boolean sameVad = oldProviders != null && oldProviders.vad() == newProviders.vad();
        // P0-B: Do not transfer a lagging VAD slot whose queued audio branch is about to be aborted.
        Attempt liveAttempt = currentAttempt;
        if (sameVad && liveAttempt != null && liveAttempt.hasPendingVadAudio()) {
            sameVad = false;
        }
        // P0-07 / P2-E: STT streams are never reused across handoff; only matching VAD and EOT
        // slots are eligible for transfer, so every handoff reopens STT with a fresh epoch.
        boolean sameEot = isSameEot(oldProviders, newProviders);

        this.agent = newAgent;
        this.providers = newProviders;
        eventEpoch.incrementAndGet();
        clearVadQueue();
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
        if (swapInProgress) {
            configVersion++;
            return;
        }
        beginSwap(attempt, sameVad, sameEot);
    }

    /** Returns the latest monotonic canonical 16 kHz sample index observed on input. */
    public long currentSampleIndex() {
        return latestSampleIndex.get();
    }

    /** Returns the latest cumulative media duration derived from the monotonic sample timeline. */
    public Duration currentElapsed() {
        return Duration.ofNanos(latestElapsedNanos.get());
    }

    /**
     * Maps an absolute normalized 16 kHz sample index to a monotonic {@link Instant} anchored at
     * the current continuous segment (P1-04, P1-C). Returns {@code null} before any audio frame
     * has arrived, when {@code sampleIndex} precedes the latest discontinuity anchor, or when it
     * lies ahead of the actual normalized input timeline.
     */
    public Instant sampleToInstant(long sampleIndex) {
        if (sampleIndex < 0 || sampleIndex > latestSampleIndex.get()) {
            return null;
        }
        ClockAnchor anchor = clockAnchor.get();
        if (anchor == null || sampleIndex < anchor.sampleIndex()) {
            return null;
        }
        long delta = sampleIndex - anchor.sampleIndex();
        return anchor.instant().plus(
                AudioTimeline.toDuration(delta, AudioTimeline.DEFAULT_SAMPLE_RATE));
    }

    /** Forwards a user speech-start boundary to the active EOT actor without blocking. */
    public void onUserSpeechStart(TurnDetector.SpeechBoundary boundary) {
        Objects.requireNonNull(boundary, "boundary");
        EotActor actor = activeEotActor();
        if (actor != null) {
            actor.onUserSpeechStart(boundary);
        }
    }

    /** Forwards a user speech-end boundary to the active EOT actor without blocking. */
    public void onUserSpeechEnd(TurnDetector.SpeechBoundary boundary) {
        Objects.requireNonNull(boundary, "boundary");
        EotActor actor = activeEotActor();
        if (actor != null) {
            actor.onUserSpeechEnd(boundary);
        }
    }

    /** Forwards agent speech start using the current canonical sample index. */
    public void onAgentSpeechStart() {
        onAgentSpeechStart(latestSampleIndex.get());
    }

    /** Forwards agent speech start to the active EOT actor without blocking. */
    public void onAgentSpeechStart(long sampleIndex) {
        EotActor actor = activeEotActor();
        if (actor != null) {
            actor.onAgentSpeechStart(Math.max(0L, sampleIndex));
        }
    }

    /** Forwards agent speech end using the current canonical sample index. */
    public void onAgentSpeechEnd() {
        onAgentSpeechEnd(latestSampleIndex.get());
    }

    /** Forwards agent speech end to the active EOT actor without blocking. */
    public void onAgentSpeechEnd(long sampleIndex) {
        EotActor actor = activeEotActor();
        if (actor != null) {
            actor.onAgentSpeechEnd(Math.max(0L, sampleIndex));
        }
    }

    /** Submits an async streaming EOT prediction to the active {@link EotActor} without blocking. */
    public CompletableFuture<TurnDetector.Prediction> predictEot(
            TurnDetector.PredictionRequest request, CancellationToken cancellationToken) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        EotActor actor = activeEotActor();
        if (actor == null) {
            return CompletableFuture.failedFuture(
                    new IllegalStateException("No active TurnDetector stream"));
        }
        return actor.predict(request, cancellationToken);
    }

    /** Immediately revokes an in-flight EOT prediction token off-lock and queues provider cleanup. */
    public void cancelEotPrediction(long requestId) {
        EotActor actor = activeEotActor();
        if (actor != null) {
            actor.cancelPrediction(requestId);
        }
    }

    /** Resets the active EOT actor for the supplied turn id without blocking. */
    public void resetEot(long turnId) {
        EotActor actor = activeEotActor();
        if (actor != null) {
            actor.reset(Math.max(0L, turnId));
        }
    }

    /** Test seam returning queued PCM frame count waiting inside the active {@link EotActor}. */
    int eotQueuedAudioCountForTest() {
        EotActor actor = activeEotActor();
        return actor == null ? 0 : actor.queuedAudioCount();
    }

    /** Fences queued events immediately, then cancels the active attempt off-loop. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        clearVadQueue();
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
        clearVadQueue();
        stashedFrame.set(null);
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
        clearVadQueue();
        stashedFrame.set(null);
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

    /** Starts a swap only after atomically claiming live unchanged VAD/EOT slots for transfer. */
    private void beginSwap(Attempt attempt, boolean sameVad, boolean sameEot) {
        swapInProgress = true;
        long version = ++configVersion;
        generation.incrementAndGet();
        currentAttempt = null;
        VadSlot reuseVad = sameVad ? attempt.claimVadForTransfer() : null;
        EotActor reuseEot = sameEot ? attempt.claimEotForTransfer() : null;
        // Fence the superseded attempt synchronously on the session loop so it cannot keep
        // polling post-handoff audio or consuming reused VAD events before the swap worker starts.
        attempt.markCancelled();
        attempt.source.cancel();
        attempt.abortBranches();
        try {
            tasks.spawn("pipeline-input-reconfigure", ignored -> {
                drainOldAttempt(attempt);
                try {
                    loop.execute(() -> finishReconfigure(version, reuseVad, reuseEot));
                } catch (IllegalStateException closedLoop) {
                    closeSlot(reuseVad);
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
            closeSlot(reuseEot);
        }
    }

    /** Publishes a fresh attempt or discards superseded transferred slots. */
    private void finishReconfigure(long version, VadSlot reuseVad, EotActor reuseEot) {
        swapInProgress = false;
        if (closed.get() || !started) {
            closeSlot(reuseVad);
            closeSlot(reuseEot);
            return;
        }
        if (version != configVersion) {
            closeSlot(reuseVad);
            closeSlot(reuseEot);
            if (needsInput(providers) && currentAttempt == null && !swapInProgress) {
                startAttempt(null, null);
            }
            return;
        }
        if (!needsInput(providers) || currentAttempt != null) {
            closeSlot(reuseVad);
            closeSlot(reuseEot);
            return;
        }
        startAttempt(reuseVad, reuseEot);
    }

    /** Drains a superseded attempt off-loop before surviving streams move to a new attempt. */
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

    /** Starts one attempt on-loop capturing the exact immutable event epoch for new streams. */
    private void startAttempt(VadSlot reuseVad, EotActor reuseEot) {
        ensureLoop();
        if (closed.get() || !started || !needsInput(providers)) {
            closeSlot(reuseVad);
            closeSlot(reuseEot);
            return;
        }
        Attempt attempt = new Attempt(
                generation.incrementAndGet(),
                eventEpoch.get(),
                configVersion,
                CancellationToken.source(),
                agent,
                providers,
                reuseVad,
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
        discontinuityPending.set(true);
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
            EotActor eot = attempt.getEot();
            if (vad == null && stt == null && eot == null) {
                return;
            }

            List<TaskGroup.Task> workers = new ArrayList<>();
            BranchQueue vadBranch = null;
            BranchQueue sttBranch = null;
            BranchQueue eotBranch = null;

            if (vad != null) {
                vadBranch = new BranchQueue(BRANCH_CAPACITY);
                attempt.setVadBranch(vadBranch);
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

            // Clean audio EOF: flush resampler tail, mark clean EOF, then complete branch channels.
            attempt.inputEnded.set(true);
            AudioFrame tail = normalizer.flush();
            if (tail.samplesPerChannel() > 0) {
                pushSharedVadAndAdvanceTimeline(stt, tail);
                dispatchNormalizedFrame(attempt, source, tail, vadBranch, sttBranch, eotBranch);
            }
            if (stt != null && stt.sharedVad != null) {
                stt.sharedVad.flush();
                stt.sharedVad.endInput();
            }
            if (vadBranch != null) {
                vadBranch.end();
            }
            if (sttBranch != null) {
                sttBranch.end();
            }
            if (eotBranch != null) {
                eotBranch.end();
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

    /**
     * Opens non-reused streams. When {@link TurnMode#AUTO} is configured and
     * {@code turnDetector.openStream(...)} fails, emits an error and degrades gracefully to VAD
     * mode instead of crash-looping the input pump (P0-07).
     */
    private void openStreams(Attempt attempt) {
        boolean sharedVad = isSharedVad(attempt.agent, attempt.providers);
        // P0-B / P1-C: Capture the canonical 16 kHz sample origin once while pumpAudio is paused
        // so fresh VAD streams and reopened SharedVadStreams share identical session coordinates.
        long originSample = latestSampleIndex.get();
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
            VadSlot slot = new VadSlot(stream, streamToken, originSample);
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
                            adapter.openSharedStream(options, streamToken, originSample),
                            "adapter.openSharedStream() returned null");
                    stream = sharedStream;
                } else if (attempt.agent.sttNode().isPresent()) {
                    stream = attempt.agent.sttNode().orElseThrow().openStream(
                            attempt.providers.stt(), options, streamToken);
                } else if (attempt.providers.stt() instanceof SttStreamAdapter adapter) {
                    // P0-C: Align non-shared SttStreamAdapter coordinates to the session origin too.
                    stream = adapter.openStream(options, streamToken, originSample);
                } else {
                    stream = attempt.providers.stt().openStream(options, streamToken);
                }
                stream = Objects.requireNonNull(stream, "stt.openStream() returned null");
            } catch (Throwable failure) {
                streamToken.cancel();
                throw Exceptions.propagate(failure);
            }
            // P0-07: Bind immutable sttEpoch at creation time; never read eventEpoch on consume.
            SttSlot slot = new SttSlot(
                    stream, sharedStream, streamToken, attempt.eventEpoch);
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
                Throwable cause = Exceptions.unwrap(failure);
                if (attempt.providers.turnHandling().turnMode() == TurnMode.AUTO
                        && attempt.providers.vad() != null) {
                    LOGGER.warn(
                            "TurnDetector.openStream() failed in TurnMode.AUTO; degrading to VAD mode",
                            cause);
                    errorReporter.accept(cause);
                    notifyEotDegradedToVad(attempt.generationKey);
                    return;
                }
                throw Exceptions.propagate(cause);
            }
            EotActor actor = new EotActor(stream, streamToken, attempt.generationKey);
            if (!attempt.installEot(actor)) {
                throw new CancellationException("Input attempt cancelled");
            }
        }
    }

    private void notifyEotDegradedToVad(long expectedGeneration) {
        try {
            loop.execute(() -> {
                if (isCurrent(expectedGeneration)) {
                    eotDegradedToVadListener.run();
                }
            });
        } catch (IllegalStateException closedLoop) {
            // Session close already won.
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
            AudioFrame stashed = stashedFrame.getAndSet(null);
            Optional<AudioFrame> polled = stashed != null
                    ? Optional.of(stashed)
                    : frames.poll(POLL_TIMEOUT);
            if (polled.isPresent()) {
                AudioFrame raw = polled.get();
                if (source.isCancelled()) {
                    if (!closed.get() && !attempt.isFailed()) {
                        stashedFrame.compareAndSet(null, raw);
                    }
                    source.throwIfCancelled();
                }
                if (discardAudio.getAsBoolean()) {
                    discontinuityPending.set(true);
                    continue;
                }
                long previousEpoch = timeline.epoch();
                AudioFrame normalized = normalizer.normalize(raw);
                timeline.syncEpoch(normalizer.epoch());
                if (timeline.epoch() > previousEpoch) {
                    discontinuityPending.set(true);
                }
                if (normalized.samplesPerChannel() == 0) {
                    continue;
                }
                pushSharedVadAndAdvanceTimeline(stt, normalized);
                dispatchNormalizedFrame(
                        attempt, source, normalized, vadBranch, sttBranch, eotBranch);
                continue;
            }
            if (frames.isEnded()) {
                return;
            }
        }
        source.throwIfCancelled();
    }

    /**
     * Pushes normalized samples to {@link SharedVadStream} before publishing the updated session
     * timeline so observers of {@link #currentSampleIndex()} never race ahead of buffered audio.
     */
    private void pushSharedVadAndAdvanceTimeline(SttSlot stt, AudioFrame frame) {
        // B11: Push to SharedVadStream before VAD and timeline publication so samples exist first.
        if (stt != null && stt.sharedVad != null) {
            stt.sharedVad.pushFrame(frame);
        }
        advanceTimeline(frame.samplesPerChannel());
    }

    private void dispatchNormalizedFrame(
            Attempt attempt,
            CancellationToken source,
            AudioFrame frame,
            BranchQueue vadBranch,
            BranchQueue sttBranch,
            BranchQueue eotBranch) {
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
        long previousIndex = timeline.sampleIndex();
        Duration frameDuration = AudioTimeline.toDuration(
                samples, AudioTimeline.DEFAULT_SAMPLE_RATE);
        Instant now = clock.instant();
        if (clockAnchor.get() == null) {
            Instant origin = now.minus(frameDuration);
            clockAnchor.compareAndSet(null, new ClockAnchor(previousIndex, origin));
            lastMappedInstant.compareAndSet(null, now);
        } else if (discontinuityPending.compareAndSet(true, false)) {
            Instant candidate = now.minus(frameDuration);
            Instant prevMapped = lastMappedInstant.get();
            Instant monotonic = prevMapped != null && candidate.isBefore(prevMapped)
                    ? prevMapped
                    : candidate;
            clockAnchor.set(new ClockAnchor(previousIndex, monotonic));
            lastMappedInstant.set(monotonic.plus(frameDuration));
        } else {
            Instant mapped = sampleToInstant(previousIndex + samples);
            if (mapped != null) {
                lastMappedInstant.accumulateAndGet(
                        mapped, (a, b) -> a == null || b.isAfter(a) ? b : a);
            }
        }
        long index = timeline.advance(samples);
        latestSampleIndex.set(index);
        latestElapsedNanos.set(timeline.elapsed().toNanos());
    }

    /** Drains all queued VAD frames before invoking flush() + endInput() exactly once on clean EOF. */
    private void runVadBranch(Attempt attempt, VadSlot slot, BranchQueue branch) {
        boolean endedCleanly = false;
        try {
            while (!attempt.source.isCancelled()) {
                Optional<AudioFrame> next = branch.next();
                if (next.isEmpty()) {
                    endedCleanly = true;
                    break;
                }
                slot.stream.pushFrame(next.get());
            }
        } catch (CancellationException cancelled) {
            if (!attempt.source.isCancelled() && !attempt.isCancelled()) {
                throw cancelled;
            }
            return;
        }
        if (endedCleanly && !attempt.source.isCancelled() && !attempt.isCancelled()) {
            slot.stream.flush();
            slot.stream.endInput();
        }
    }

    /** Drains all queued STT frames before invoking flush() + endInput() exactly once on clean EOF. */
    private void runSttBranch(Attempt attempt, SttSlot slot, BranchQueue branch) {
        boolean endedCleanly = false;
        try {
            while (!attempt.source.isCancelled()) {
                Optional<AudioFrame> next = branch.next();
                if (next.isEmpty()) {
                    endedCleanly = true;
                    break;
                }
                slot.stream.pushFrame(next.get());
            }
        } catch (CancellationException cancelled) {
            if (!attempt.source.isCancelled() && !attempt.isCancelled()) {
                throw cancelled;
            }
            return;
        }
        if (endedCleanly && !attempt.source.isCancelled() && !attempt.isCancelled()) {
            slot.stream.flush();
            slot.stream.endInput();
        }
    }

    /** Forwards buffered audio frames non-blockingly into the dedicated {@link EotActor}. */
    private void runEotBranch(Attempt attempt, EotActor actor, BranchQueue branch) {
        try {
            while (!attempt.source.isCancelled()) {
                Optional<AudioFrame> next = branch.channel.next();
                if (next.isEmpty()) {
                    return;
                }
                actor.pushAudio(next.get());
            }
        } catch (CancellationException cancelled) {
            if (!attempt.source.isCancelled() && !attempt.isCancelled()) {
                throw cancelled;
            }
        }
    }

    /**
     * Drains VAD events, feeding shared-VAD batch STT synchronously, detecting unexpected early
     * EOF, and queueing ordered coalesced progress/boundary batches (B11, B12, B27, P1-01).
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
                VadEvent event = normalizeVadEvent(next.get(), slot.originSample);
                long epoch = eventEpoch.get();
                if (shared != null) {
                    shared.onVadEvent(event);
                }
                if (event.sampleIndex() > 0 && event.sampleIndex() <= sampleFence.get()) {
                    continue;
                }
                enqueueVadEvent(attempt.generationKey, epoch, event);
            }
        } finally {
            if (shared != null && completedCleanly && !attempt.source.isCancelled()) {
                shared.completeVadEvents();
            }
        }
    }

    /**
     * Appends a VAD event preserving strict causal order across {@code INFERENCE_DONE} progress
     * and speech boundaries: consecutive progress events coalesce only into an unsealed trailing
     * batch, which is sealed before appending {@code START_OF_SPEECH} or {@code END_OF_SPEECH}
     * (P1-01 / B27).
     */
    private void enqueueVadEvent(long generationKey, long epoch, VadEvent event) {
        boolean scheduleDrain = false;
        vadQueueLock.lock();
        try {
            if (event.type() == VadEvent.Type.INFERENCE_DONE) {
                PendingVadBatch tail = vadQueue.peekLast();
                if (tail != null
                        && tail.isUnsealedProgress()
                        && tail.generationKey == generationKey
                        && tail.epoch == epoch) {
                    tail.event = event;
                } else {
                    vadQueue.addLast(PendingVadBatch.progress(generationKey, epoch, event));
                }
            } else {
                PendingVadBatch tail = vadQueue.peekLast();
                if (tail != null) {
                    tail.sealed = true;
                }
                vadQueue.addLast(PendingVadBatch.boundary(generationKey, epoch, event));
            }
            if (!vadDrainScheduled) {
                vadDrainScheduled = true;
                scheduleDrain = true;
            }
        } finally {
            vadQueueLock.unlock();
        }
        if (scheduleDrain) {
            try {
                loop.execute(this::deliverVadBatches);
            } catch (IllegalStateException closedLoop) {
                clearVadQueue();
            }
        }
    }

    /** Delivers queued VAD progress and boundary batches on the session loop in exact FIFO order. */
    private void deliverVadBatches() {
        List<PendingVadEvent> snapshot = new ArrayList<>();
        vadQueueLock.lock();
        try {
            PendingVadBatch batch;
            while ((batch = vadQueue.pollFirst()) != null) {
                snapshot.add(new PendingVadEvent(batch.generationKey, batch.epoch, batch.event));
            }
            vadDrainScheduled = false;
        } finally {
            vadQueueLock.unlock();
        }
        for (PendingVadEvent item : snapshot) {
            if (isCurrent(item.generationKey()) && eventEpoch.get() == item.epoch()) {
                vadListener.accept(item.event());
            }
        }
    }

    private void clearVadQueue() {
        vadQueueLock.lock();
        try {
            vadQueue.clear();
            vadDrainScheduled = false;
        } finally {
            vadQueueLock.unlock();
        }
    }

    /**
     * Drains STT events fenced by the immutable {@link SttSlot#sttEpoch} captured at stream
     * creation time, without substituting configured language for absent detected language
     * (P0-07, P2-06).
     */
    private void drainStt(Attempt attempt, SttSlot slot) {
        AsyncStream<SpeechEvent> events = slot.stream.events();
        long boundEpoch = slot.sttEpoch;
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
            try {
                loop.execute(() -> {
                    if (isCurrent(attempt.generationKey) && eventEpoch.get() == boundEpoch) {
                        // P2-06: Do not substitute configured STT language for missing detections.
                        String detected = event.data().language();
                        String language = detected != null && !detected.isBlank() ? detected : null;
                        sttListener.accept(event, language);
                    }
                });
            } catch (IllegalStateException closedLoop) {
                return;
            }
        }
    }

    private EotActor activeEotActor() {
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

    private static void closeSlot(EotActor actor) {
        if (actor != null) {
            actor.close();
        }
    }

    /**
     * Normalizes a detector {@link VadEvent} into canonical 16 kHz session sample coordinates
     * (P0-B, P1-C). Detectors running at non-16 kHz rates (such as 8 kHz Silero) report an exact
     * media {@code timestamp} whose canonical sample count differs materially from the raw local
     * {@code sampleIndex}; sub-millisecond 16 kHz coordinates are preserved without truncation.
     */
    static VadEvent normalizeVadEvent(VadEvent event, long originSample) {
        long localCanonical = canonicalLocalSample(event);
        if (localCanonical == 0L && event.sampleIndex() == 0L && event.timestamp().isZero()) {
            return event;
        }
        long canonicalSample = Math.addExact(Math.max(0L, originSample), localCanonical);
        Duration canonicalTimestamp = originSample == 0L && localCanonical == event.sampleIndex()
                ? event.timestamp()
                : AudioTimeline.toDuration(canonicalSample, AudioTimeline.DEFAULT_SAMPLE_RATE);
        if (canonicalSample == event.sampleIndex() && canonicalTimestamp.equals(event.timestamp())) {
            return event;
        }
        return new VadEvent(
                event.type(),
                canonicalSample,
                canonicalTimestamp,
                event.probability(),
                event.speaking(),
                event.speechDuration(),
                event.silenceDuration(),
                event.rawAccumulatedSpeech(),
                event.rawAccumulatedSilence(),
                event.inferenceDuration());
    }

    /** Scales a local detector event sample index to canonical 16 kHz using explicit media time. */
    static long normalizeSampleToCanonical(long sampleIndex, int vadSampleRate) {
        if (sampleIndex <= 0L) {
            return 0L;
        }
        if (vadSampleRate <= 0 || vadSampleRate == AudioTimeline.DEFAULT_SAMPLE_RATE) {
            return sampleIndex;
        }
        return Math.multiplyExact(sampleIndex, AudioTimeline.DEFAULT_SAMPLE_RATE) / vadSampleRate;
    }

    private static long canonicalLocalSample(VadEvent event) {
        long sampleIndex = event.sampleIndex();
        Duration timestamp = event.timestamp();
        if (!timestamp.isZero() && sampleIndex > 0L) {
            long fromTimestamp = AudioTimeline.toSamples(
                    timestamp, AudioTimeline.DEFAULT_SAMPLE_RATE);
            long expectedAt16kNanos = AudioTimeline.toDuration(
                    sampleIndex, AudioTimeline.DEFAULT_SAMPLE_RATE).toNanos();
            if (Math.abs(fromTimestamp - sampleIndex) >= AudioTimeline.DEFAULT_SAMPLE_RATE / 1_000L
                    && Math.abs(timestamp.toNanos() - expectedAt16kNanos) > 1_000_000L) {
                return fromTimestamp;
            }
            return sampleIndex;
        }
        if (sampleIndex > 0L) {
            return sampleIndex;
        }
        if (!timestamp.isZero()) {
            return AudioTimeline.toSamples(timestamp, AudioTimeline.DEFAULT_SAMPLE_RATE);
        }
        return 0L;
    }

    private record ClockAnchor(long sampleIndex, Instant instant) {
    }

    private record PendingVadEvent(long generationKey, long epoch, VadEvent event) {
    }

    private static final class PendingVadBatch {
        private final long generationKey;
        private final long epoch;
        private final boolean boundary;
        private VadEvent event;
        private boolean sealed;

        private PendingVadBatch(long generationKey, long epoch, boolean boundary, VadEvent event) {
            this.generationKey = generationKey;
            this.epoch = epoch;
            this.boundary = boundary;
            this.event = event;
            this.sealed = boundary;
        }

        private static PendingVadBatch progress(long generationKey, long epoch, VadEvent event) {
            return new PendingVadBatch(generationKey, epoch, false, event);
        }

        private static PendingVadBatch boundary(long generationKey, long epoch, VadEvent event) {
            return new PendingVadBatch(generationKey, epoch, true, event);
        }

        private boolean isUnsealedProgress() {
            return !boundary && !sealed;
        }
    }

    /**
     * Bounded branch queue using {@link AsyncChannel#complete()} directly for lossless EOF.
     *
     * <p>Unlike a sentinel item sent through {@code trySend}, {@code complete()} never drops EOF
     * when the 256-frame queue is saturated; consumers drain every accepted frame and then observe
     * {@code Optional.empty()} exactly once (P0-02 / B10).
     */
    private static final class BranchQueue {
        private final AsyncChannel<AudioFrame> channel;
        private final AtomicBoolean overflowLogged = new AtomicBoolean();

        private BranchQueue(int capacity) {
            this.channel = new AsyncChannel<>(capacity);
        }

        private void send(AudioFrame frame, CancellationToken token) {
            channel.send(frame, token);
        }

        private boolean trySendFrame(AudioFrame frame) {
            boolean accepted = channel.trySend(frame);
            if (accepted) {
                overflowLogged.set(false);
            }
            return accepted;
        }

        private Optional<AudioFrame> next() {
            return channel.next();
        }

        private boolean hasQueuedFrames() {
            return channel.size() > 0;
        }

        private void end() {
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
        private final long eventEpoch;
        private final long configVersion;
        private final CancellationToken.Source source;
        private final Agent agent;
        private final ProviderSet providers;
        private final ReentrantLock lock = new ReentrantLock();
        private final List<TaskGroup.Task> workers = new ArrayList<>();
        private final List<BranchQueue> branches = new ArrayList<>();
        private volatile BranchQueue vadBranch;
        private final CompletableFuture<Void> mainCompleted = new CompletableFuture<>();
        private final AtomicBoolean failureClaimed = new AtomicBoolean();
        private final AtomicBoolean drainCompleted = new AtomicBoolean();
        private final AtomicBoolean inputEnded = new AtomicBoolean();

        private VadSlot vad;
        private SttSlot stt;
        private EotActor eot;
        private boolean cancelled;
        private boolean keepVad;
        private boolean keepStt;
        private boolean keepEot;
        private TaskGroup.Task mainTask;

        private Attempt(
                long generationKey,
                long eventEpoch,
                long configVersion,
                CancellationToken.Source source,
                Agent agent,
                ProviderSet providers,
                VadSlot reusedVad,
                EotActor reusedEot) {
            this.generationKey = generationKey;
            this.eventEpoch = eventEpoch;
            this.configVersion = configVersion;
            this.source = source;
            this.agent = agent;
            this.providers = providers;
            this.vad = reusedVad;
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

        private EotActor getEot() {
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

        private void setVadBranch(BranchQueue branch) {
            this.vadBranch = branch;
        }

        private boolean hasPendingVadAudio() {
            BranchQueue branch = this.vadBranch;
            return branch != null && branch.hasQueuedFrames();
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

        private boolean installEot(EotActor actor) {
            boolean accepted;
            lock.lock();
            try {
                accepted = !cancelled && eot == null;
                if (accepted) {
                    eot = actor;
                }
            } finally {
                lock.unlock();
            }
            if (!accepted) {
                actor.close();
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

        private EotActor claimEotForTransfer() {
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
            EotActor closeEot = null;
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

    /** Stream plus its provider-lifetime token and canonical session sample origin. */
    private static final class VadSlot {
        private final VadStream stream;
        private final CancellationToken.Source token;
        private final long originSample;
        private final AtomicBoolean closed = new AtomicBoolean();

        private VadSlot(VadStream stream, CancellationToken.Source token, long originSample) {
            this.stream = stream;
            this.token = token;
            this.originSample = Math.max(0L, originSample);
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

    /** STT stream with optional shared-VAD handle and immutable creation-time epoch fence. */
    private static final class SttSlot {
        private final SttStream stream;
        private final SharedVadStream sharedVad;
        private final CancellationToken.Source token;
        private final long sttEpoch;
        private final AtomicBoolean closed = new AtomicBoolean();

        private SttSlot(
                SttStream stream,
                SharedVadStream sharedVad,
                CancellationToken.Source token,
                long sttEpoch) {
            this.stream = stream;
            this.sharedVad = sharedVad;
            this.token = token;
            this.sttEpoch = sttEpoch;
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

    /**
     * Dedicated single virtual-thread actor owning one {@link TurnDetector.Stream} (P0-F, P1-A).
     *
     * <p>Neither {@link SessionLoop} nor {@link #close()} ever holds a lock across provider calls
     * or executes provider {@link CancellationToken} listeners synchronously. Audio frames, speech
     * boundaries, resets, and predictions share ONE FIFO command queue so {@code predict()} never
     * overtakes queued PCM audio (dropping only the oldest queued audio frame on overflow). Only
     * cancellation and close run out-of-band.
     */
    private static final class EotActor implements AutoCloseable {
        private final TurnDetector.Stream stream;
        private final CancellationToken.Source streamToken;
        private final long generationKey;
        private final ReentrantLock queueLock = new ReentrantLock();
        private final Condition notEmpty = queueLock.newCondition();
        private final ArrayDeque<EotCommand> cancelQueue = new ArrayDeque<>();
        private final ArrayDeque<QueuedItem> commandQueue = new ArrayDeque<>();
        private final ConcurrentHashMap<Long, PendingPrediction> activePredictions =
                new ConcurrentHashMap<>();
        private final AtomicBoolean closed = new AtomicBoolean();
        private final AtomicBoolean streamCancelDispatched = new AtomicBoolean();
        private final AtomicBoolean audioOverflowLogged = new AtomicBoolean();
        private final Thread worker;
        private int queuedAudioCount;
        private boolean closeRequested;

        private EotActor(
                TurnDetector.Stream stream,
                CancellationToken.Source streamToken,
                long generationKey) {
            this.stream = stream;
            this.streamToken = streamToken;
            this.generationKey = generationKey;
            this.worker = Thread.ofVirtual()
                    .name("eot-actor-" + generationKey)
                    .start(this::runLoop);
        }

        private void pushAudio(AudioFrame frame) {
            if (closed.get()) {
                return;
            }
            queueLock.lock();
            try {
                if (closeRequested) {
                    return;
                }
                if (queuedAudioCount >= BRANCH_CAPACITY) {
                    dropOldestAudioLocked();
                    if (audioOverflowLogged.compareAndSet(false, true)) {
                        LOGGER.warn("EOT actor audio queue saturated; dropping oldest frame to keep FIFO order");
                    }
                } else {
                    audioOverflowLogged.set(false);
                }
                commandQueue.addLast(new QueuedItem(true, () -> stream.pushAudio(frame)));
                queuedAudioCount++;
                notEmpty.signal();
            } finally {
                queueLock.unlock();
            }
        }

        private int queuedAudioCount() {
            queueLock.lock();
            try {
                return queuedAudioCount;
            } finally {
                queueLock.unlock();
            }
        }

        private void dropOldestAudioLocked() {
            var iterator = commandQueue.iterator();
            while (iterator.hasNext()) {
                if (iterator.next().audio()) {
                    iterator.remove();
                    queuedAudioCount--;
                    return;
                }
            }
        }

        private void onUserSpeechStart(TurnDetector.SpeechBoundary boundary) {
            enqueueCommand(() -> stream.onUserSpeechStart(boundary));
        }

        private void onUserSpeechEnd(TurnDetector.SpeechBoundary boundary) {
            enqueueCommand(() -> stream.onUserSpeechEnd(boundary));
        }

        private void onAgentSpeechStart(long sampleIndex) {
            enqueueCommand(() -> stream.onAgentSpeechStart(sampleIndex));
        }

        private void onAgentSpeechEnd(long sampleIndex) {
            enqueueCommand(() -> stream.onAgentSpeechEnd(sampleIndex));
        }

        private void reset(long turnId) {
            enqueueCommand(() -> stream.reset(turnId));
        }

        private CompletableFuture<TurnDetector.Prediction> predict(
                TurnDetector.PredictionRequest request, CancellationToken parentToken) {
            if (closed.get() || parentToken.isCancelled()) {
                return CompletableFuture.failedFuture(
                        new CancellationException("TurnDetector prediction cancelled"));
            }
            CancellationToken.Source predictionSource = CancellationToken.source();
            CompletableFuture<TurnDetector.Prediction> future = new CompletableFuture<>();
            PendingPrediction pending = new PendingPrediction(
                    request.requestId(), predictionSource, future);
            activePredictions.put(request.requestId(), pending);
            CancellationToken.Registration reg = parentToken.onCancel(
                    () -> cancelPrediction(request.requestId()));
            future.whenComplete((ignored, failure) -> {
                activePredictions.remove(request.requestId(), pending);
                reg.close();
            });
            if (closed.get() || parentToken.isCancelled()) {
                cancelPrediction(request.requestId());
                return future;
            }
            boolean accepted = enqueueCommand(() -> executePrediction(request, pending));
            if (!accepted) {
                cancelPrediction(request.requestId());
            }
            return future;
        }

        private void cancelPrediction(long requestId) {
            PendingPrediction pending = activePredictions.remove(requestId);
            if (pending != null) {
                pending.cancel();
            }
            if (!closed.get()) {
                enqueueCancel(() -> stream.cancelPrediction(requestId));
            }
        }

        private void executePrediction(
                TurnDetector.PredictionRequest request, PendingPrediction pending) {
            if (closed.get() || pending.source.isCancelled() || pending.future.isDone()) {
                pending.cancel();
                return;
            }
            try {
                CompletableFuture<TurnDetector.Prediction> providerFuture =
                        Objects.requireNonNull(
                                stream.predict(request, pending.source),
                                "turnDetector.stream.predict() returned null");
                providerFuture.whenComplete((prediction, failure) -> {
                    if (pending.source.isCancelled()) {
                        pending.future.completeExceptionally(
                                new CancellationException("TurnDetector prediction cancelled"));
                    } else if (failure != null) {
                        pending.future.completeExceptionally(Exceptions.unwrap(failure));
                    } else {
                        pending.future.complete(prediction);
                    }
                });
            } catch (Throwable failure) {
                pending.future.completeExceptionally(Exceptions.unwrap(failure));
            }
        }

        private boolean enqueueCommand(EotCommand command) {
            if (closed.get()) {
                return false;
            }
            queueLock.lock();
            try {
                if (closeRequested) {
                    return false;
                }
                commandQueue.addLast(new QueuedItem(false, command));
                notEmpty.signal();
                return true;
            } finally {
                queueLock.unlock();
            }
        }

        private boolean enqueueCancel(EotCommand command) {
            if (closed.get()) {
                return false;
            }
            queueLock.lock();
            try {
                if (closeRequested) {
                    return false;
                }
                cancelQueue.addLast(command);
                notEmpty.signal();
                return true;
            } finally {
                queueLock.unlock();
            }
        }

        private void runLoop() {
            try {
                while (!closed.get()) {
                    EotCommand command;
                    queueLock.lock();
                    try {
                        while (!closeRequested && cancelQueue.isEmpty() && commandQueue.isEmpty()) {
                            notEmpty.await();
                        }
                        if (closeRequested) {
                            return;
                        }
                        EotCommand cancel = cancelQueue.pollFirst();
                        if (cancel != null) {
                            command = cancel;
                        } else {
                            QueuedItem item = commandQueue.pollFirst();
                            if (item.audio()) {
                                queuedAudioCount--;
                            }
                            command = item.command();
                        }
                    } catch (InterruptedException interrupted) {
                        if (closed.get()) {
                            return;
                        }
                        continue;
                    } finally {
                        queueLock.unlock();
                    }
                    try {
                        command.run();
                    } catch (Throwable failure) {
                        if (!closed.get()) {
                            LOGGER.warn("EOT actor command failed; stream continues", failure);
                        }
                    }
                }
            } finally {
                try {
                    stream.close();
                } catch (Throwable ignored) {
                    // Provider cleanup is best-effort.
                }
            }
        }

        @Override
        public void close() {
            if (!closed.compareAndSet(false, true)) {
                return;
            }
            // P0-F: Dispatch provider stream-token cancellation off the calling thread so blocking
            // listeners can never wedge SessionLoop or close().
            if (streamCancelDispatched.compareAndSet(false, true)) {
                Thread.ofVirtual()
                        .name("eot-stream-cancel-" + generationKey)
                        .start(() -> {
                            try {
                                streamToken.cancel();
                            } catch (Throwable ignored) {
                                // Provider cleanup is best-effort.
                            }
                        });
            }
            for (var entry : activePredictions.entrySet()) {
                PendingPrediction pending = activePredictions.remove(entry.getKey());
                if (pending != null) {
                    pending.cancel();
                }
            }
            queueLock.lock();
            try {
                closeRequested = true;
                cancelQueue.clear();
                commandQueue.clear();
                queuedAudioCount = 0;
                notEmpty.signalAll();
            } finally {
                queueLock.unlock();
            }
            worker.interrupt();
        }

        @FunctionalInterface
        private interface EotCommand {
            void run();
        }

        private record QueuedItem(boolean audio, EotCommand command) {
        }

        private static final class PendingPrediction {
            private final long requestId;
            private final CancellationToken.Source source;
            private final CompletableFuture<TurnDetector.Prediction> future;
            private final AtomicBoolean providerCancelDispatched = new AtomicBoolean();

            private PendingPrediction(
                    long requestId,
                    CancellationToken.Source source,
                    CompletableFuture<TurnDetector.Prediction> future) {
                this.requestId = requestId;
                this.source = source;
                this.future = future;
            }

            /** Completes the exposed future immediately and revokes provider token off-thread. */
            private void cancel() {
                future.completeExceptionally(
                        new CancellationException("TurnDetector prediction cancelled"));
                if (providerCancelDispatched.compareAndSet(false, true)) {
                    Thread.ofVirtual()
                            .name("eot-cancel-" + requestId)
                            .start(() -> {
                                try {
                                    source.cancel();
                                } catch (Throwable ignored) {
                                    // Token cancellation is best-effort.
                                }
                            });
                }
            }
        }
    }
}
