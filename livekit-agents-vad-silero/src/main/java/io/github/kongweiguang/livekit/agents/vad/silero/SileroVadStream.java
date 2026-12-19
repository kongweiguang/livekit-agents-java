/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.vad.silero;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.vad.silero.internal.AudioDownmixer;
import io.github.kongweiguang.livekit.agents.vad.silero.internal.ExpFilter;
import io.github.kongweiguang.livekit.agents.vad.silero.internal.FloatQueue;
import io.github.kongweiguang.livekit.agents.vad.silero.internal.LinearResampler;
import io.github.kongweiguang.livekit.agents.vad.silero.internal.SileroModelState;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.Arrays;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Push-based per-stream Silero VAD state machine.
 *
 * <p>Frame processing runs synchronously on the pushing virtual thread so {@link #flush()}, {@link
 * #endInput()}, and {@link #reset()} ordering is deterministic without extra worker threads. Raw
 * speech/silence accumulation, sample indices, and inference timings are emitted on every event,
 * while audio caching is delegated to the shared core ring buffer. Input sample-rate changes
 * rebuild the internal linear resampler seamlessly without dropping frames.
 *
 * <p><strong>Locking invariant:</strong> {@code stateLock} is intentionally held across window
 * inference and bounded {@code output.send(...)} so concurrent callers cannot reorder events or
 * emit after {@code output.complete()}. {@link #close()} and token cancellation bypass {@code
 * stateLock} and abort {@code output} directly, guaranteeing blocked producers wake promptly
 * without deadlock.
 */
final class SileroVadStream implements Vad.VadStream {
    private static final int EVENT_CHANNEL_CAPACITY = 512;
    private static final double EXP_FILTER_ALPHA = 0.35;

    private final SileroVad vad;
    private final SileroVadOptions options;
    private final SileroModelState modelState;
    private final CancellationToken cancellationToken;
    private final AsyncStream.Channel<VadEvent> output;
    private final ReentrantLock stateLock = new ReentrantLock();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean inputEnded = new AtomicBoolean();
    private final ExpFilter expFilter = new ExpFilter(EXP_FILTER_ALPHA);
    private final FloatQueue inferenceSamples = new FloatQueue();
    private final float[] window;

    private final double minSpeechSeconds;
    private final double minSilenceSeconds;
    private final double activationThreshold;
    private final double deactivationThreshold;

    private final AtomicReference<CancellationToken.Registration> cancellationRegistration =
            new AtomicReference<>();
    private int inputSampleRate;
    private LinearResampler resampler;

    private boolean pubSpeaking;
    private double pubSpeechDuration;
    private double pubSilenceDuration;
    private long pubCurrentSample;
    private double speechThresholdDuration;
    private double silenceThresholdDuration;

    SileroVadStream(
            SileroVad vad,
            SileroVadOptions options,
            SileroModelState modelState,
            CancellationToken cancellationToken) {
        this.vad = Objects.requireNonNull(vad, "vad");
        this.options = Objects.requireNonNull(options, "options");
        this.modelState = Objects.requireNonNull(modelState, "modelState");
        this.cancellationToken = Objects.requireNonNull(cancellationToken, "cancellationToken");
        this.output = AsyncStream.channel(EVENT_CHANNEL_CAPACITY);
        this.window = new float[modelState.windowSize()];
        this.minSpeechSeconds = toSeconds(options.minSpeechDuration());
        this.minSilenceSeconds = toSeconds(options.minSilenceDuration());
        this.activationThreshold = options.activationThreshold();
        this.deactivationThreshold = options.deactivationThreshold();
    }

    /**
     * Attaches the stream cancellation callback after {@code SileroVad} adds this stream to
     * {@code activeStreams}, preventing a synchronous cancel during open from leaking the stream.
     */
    void attachCancellation() {
        CancellationToken.Registration registration =
                cancellationToken.onCancel(this::onCancellation);
        if (closed.get() || inputEnded.get()) {
            registration.close();
            return;
        }
        CancellationToken.Registration previous = cancellationRegistration.getAndSet(registration);
        if (previous != null) {
            previous.close();
        }
    }

    boolean isClosed() {
        return closed.get();
    }

    @Override
    public void pushFrame(AudioFrame frame) {
        Objects.requireNonNull(frame, "frame");
        cancellationToken.throwIfCancelled();
        stateLock.lock();
        try {
            ensureActive();
            if (frame.samplesPerChannel() == 0) {
                return;
            }
            int frameRate = frame.sampleRate();
            configureInputRate(frameRate);
            float[] mono = AudioDownmixer.toMonoNormalized(frame);
            if (resampler == null) {
                inferenceSamples.add(mono, 0, mono.length);
            } else {
                resampler.process(mono, mono.length, inferenceSamples);
            }
            drainReadyWindows();
        } finally {
            stateLock.unlock();
        }
    }

    /**
     * Drains all complete pending inference windows while keeping the stream active and preserving
     * RNN state, filters, and speech/silence counters.
     */
    @Override
    public void flush() {
        cancellationToken.throwIfCancelled();
        stateLock.lock();
        try {
            ensureActive();
            drainReadyWindows();
        } finally {
            stateLock.unlock();
        }
    }

    /**
     * Resets RNN state, context, smoothing filter, resampler, and counters for clean stream reuse.
     */
    @Override
    public void reset() {
        cancellationToken.throwIfCancelled();
        stateLock.lock();
        try {
            ensureActive();
            resetState();
        } finally {
            stateLock.unlock();
        }
    }

    /**
     * Drains all complete pending windows, zero-pads and scores any non-empty trailing partial
     * window (including tentative speech that may cross {@code minSpeechDuration} at EOF), and
     * emits a closing {@code END_OF_SPEECH} if speech is active before completing the output stream.
     */
    @Override
    public void endInput() {
        if (closed.get() || inputEnded.get()) {
            return;
        }
        stateLock.lock();
        try {
            if (closed.get() || inputEnded.get()) {
                return;
            }
            inputEnded.set(true);
            drainReadyWindows();
            if (!inferenceSamples.isEmpty()
                    && !closed.get()
                    && !cancellationToken.isCancelled()) {
                int remainder = inferenceSamples.size();
                // Zero-pad any incomplete trailing window so tentative speech near EOF can cross
                // minSpeechDuration and active speech frames are evaluated before closing.
                inferenceSamples.pollInto(window, remainder);
                Arrays.fill(window, remainder, window.length, 0.0f);
                processWindow(remainder);
            }
            if (pubSpeaking && !closed.get() && !cancellationToken.isCancelled()) {
                double finalSpeech = Math.max(0.0, pubSpeechDuration - silenceThresholdDuration);
                pubSpeaking = false;
                pubSilenceDuration = silenceThresholdDuration;
                pubSpeechDuration = 0.0;
                speechThresholdDuration = 0.0;
                send(new VadEvent(
                        VadEvent.Type.END_OF_SPEECH,
                        pubCurrentSample,
                        samplesToDuration(pubCurrentSample, options.sampleRate()),
                        0.0,
                        false,
                        toDuration(finalSpeech),
                        toDuration(pubSilenceDuration),
                        Duration.ZERO,
                        toDuration(silenceThresholdDuration),
                        Duration.ZERO));
            }
            output.complete();
            closeRegistration();
        } finally {
            stateLock.unlock();
        }
    }

    @Override
    public AsyncStream<VadEvent> events() {
        return output;
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        closeRegistration();
        output.close();
        vad.unregister(this);
    }

    private void onCancellation() {
        close();
    }

    private void closeRegistration() {
        CancellationToken.Registration registration = cancellationRegistration.getAndSet(null);
        if (registration != null) {
            registration.close();
        }
    }

    private void ensureActive() {
        cancellationToken.throwIfCancelled();
        if (closed.get()) {
            throw new IllegalStateException("Silero VAD stream is closed");
        }
        if (inputEnded.get()) {
            throw new IllegalStateException("Silero VAD input has ended");
        }
    }

    /**
     * Initializes or rebuilds the resampler when input sample rate changes so mid-stream rate
     * switches never drop frames.
     */
    private void configureInputRate(int frameRate) {
        if (inputSampleRate == frameRate) {
            return;
        }
        if (resampler != null) {
            resampler.reset();
        }
        inputSampleRate = frameRate;
        resampler = frameRate == options.sampleRate()
                ? null
                : new LinearResampler(frameRate, options.sampleRate());
    }

    private void drainReadyWindows() {
        while (inferenceSamples.size() >= modelState.windowSize()) {
            cancellationToken.throwIfCancelled();
            if (closed.get()) {
                throw new CancellationException("Silero VAD stream is closed");
            }
            inferenceSamples.pollInto(window, modelState.windowSize());
            processWindow(modelState.windowSize());
        }
    }

    /**
     * Executes one Silero window with hysteresis, raw silence/speech tracking, and timings.
     *
     * @param validSamples number of real audio samples inside {@link #window}; equals
     *     {@code windowSize} for normal frames and {@code remainder} for zero-padded EOF tails so
     *     reported sample indices and durations never include synthetic padding.
     */
    private void processWindow(int validSamples) {
        modelState.prepareInput(window);
        long inferStartNanos = System.nanoTime();
        float raw = vad.score(modelState);
        Duration inferenceDuration =
                Duration.ofNanos(Math.max(0L, System.nanoTime() - inferStartNanos));
        modelState.commitContext();

        double probability = expFilter.apply(raw);
        if (!Double.isFinite(probability)) {
            throw new IllegalStateException(
                    "Silero VAD model returned a non-finite probability: " + probability);
        }
        double eventProbability = clamp(probability);

        double stepDuration = validSamples / (double) options.sampleRate();
        pubCurrentSample += validSamples;
        Duration timestamp = samplesToDuration(pubCurrentSample, options.sampleRate());

        boolean isSpeech = probability >= activationThreshold
                || (pubSpeaking && probability > deactivationThreshold);
        if (pubSpeaking) {
            pubSpeechDuration += stepDuration;
        } else {
            pubSilenceDuration += stepDuration;
        }
        /*
         * Silence after the last speech window only counts once speech resumes; subtracting it
         * prevents trailing silence from inflating speechDuration and triggering false barge-in.
         */
        double trailingSilence =
                isSpeech ? 0.0 : silenceThresholdDuration + stepDuration;
        double reportedSpeechDuration =
                Math.max(0.0, pubSpeechDuration - trailingSilence);
        double currentRawSpeech = isSpeech ? speechThresholdDuration + stepDuration : 0.0;
        double currentRawSilence = isSpeech ? 0.0 : silenceThresholdDuration + stepDuration;

        send(new VadEvent(
                VadEvent.Type.INFERENCE_DONE,
                pubCurrentSample,
                timestamp,
                eventProbability,
                pubSpeaking,
                toDuration(reportedSpeechDuration),
                toDuration(pubSilenceDuration),
                toDuration(currentRawSpeech),
                toDuration(currentRawSilence),
                inferenceDuration));

        if (isSpeech) {
            speechThresholdDuration += stepDuration;
            silenceThresholdDuration = 0.0;
            if (!pubSpeaking && speechThresholdDuration >= minSpeechSeconds) {
                pubSpeaking = true;
                pubSilenceDuration = 0.0;
                pubSpeechDuration = speechThresholdDuration;
                send(new VadEvent(
                        VadEvent.Type.START_OF_SPEECH,
                        pubCurrentSample,
                        timestamp,
                        eventProbability,
                        true,
                        toDuration(pubSpeechDuration),
                        Duration.ZERO,
                        toDuration(speechThresholdDuration),
                        Duration.ZERO,
                        inferenceDuration));
            }
        } else {
            silenceThresholdDuration += stepDuration;
            speechThresholdDuration = 0.0;
            if (pubSpeaking && silenceThresholdDuration >= minSilenceSeconds) {
                pubSpeaking = false;
                pubSilenceDuration = silenceThresholdDuration;
                double finalSpeech = Math.max(0.0, pubSpeechDuration - silenceThresholdDuration);
                send(new VadEvent(
                        VadEvent.Type.END_OF_SPEECH,
                        pubCurrentSample,
                        timestamp,
                        eventProbability,
                        false,
                        toDuration(finalSpeech),
                        toDuration(pubSilenceDuration),
                        Duration.ZERO,
                        toDuration(silenceThresholdDuration),
                        inferenceDuration));
                pubSpeechDuration = 0.0;
            }
        }
    }

    private void resetState() {
        modelState.reset();
        expFilter.reset();
        pubSpeaking = false;
        pubSpeechDuration = 0.0;
        pubSilenceDuration = 0.0;
        pubCurrentSample = 0L;
        speechThresholdDuration = 0.0;
        silenceThresholdDuration = 0.0;
        inferenceSamples.clear();
        if (inputSampleRate != 0 && inputSampleRate != options.sampleRate()) {
            resampler = new LinearResampler(inputSampleRate, options.sampleRate());
        } else {
            resampler = null;
        }
    }

    private void send(VadEvent event) {
        output.send(event, cancellationToken);
    }

    private static double clamp(double value) {
        if (value < 0.0) {
            return 0.0;
        }
        if (value > 1.0) {
            return 1.0;
        }
        return value;
    }

    private static double toSeconds(Duration duration) {
        return duration.getSeconds() + duration.getNano() / 1_000_000_000.0;
    }

    private static Duration toDuration(double seconds) {
        if (!(seconds > 0.0)) {
            return Duration.ZERO;
        }
        long nanos = Math.round(seconds * 1_000_000_000.0);
        return Duration.ofNanos(Math.max(0L, nanos));
    }

    private static Duration samplesToDuration(long samples, int sampleRate) {
        if (samples <= 0) {
            return Duration.ZERO;
        }
        long seconds = samples / sampleRate;
        long remainder = samples % sampleRate;
        long nanos = (remainder * 1_000_000_000L) / sampleRate;
        return Duration.ofSeconds(seconds, nanos);
    }
}
