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
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Push-based per-stream Silero VAD state machine mirroring the official Python stream.
 *
 * <p>Frame processing is synchronous on the pushing virtual thread so flush/endInput ordering is
 * deterministic and no extra threads are required. Backpressure is bounded by the output event
 * channel; cancellation or close aborts that channel so blocked producers and consumers wake
 * immediately. All mutable buffers are stream-local, allowing one {@link SileroVad} session to be
 * shared concurrently.
 */
final class SileroVadStream implements Vad.VadStream {
    private static final Logger LOGGER = LoggerFactory.getLogger(SileroVadStream.class);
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
    private final FloatQueue pendingInput = new FloatQueue();
    private final FloatQueue inferenceSamples = new FloatQueue();
    private final float[] window;

    private final double minSpeechSeconds;
    private final double minSilenceSeconds;
    private final double prefixPaddingSeconds;
    private final double maxBufferedSpeechSeconds;
    private final double activationThreshold;
    private final double deactivationThreshold;
    private final double windowDuration;

    private volatile CancellationToken.Registration cancellationRegistration;
    private int inputSampleRate;
    private int prefixPaddingSamples;
    private short[] speechBuffer;
    private int speechBufferIndex;
    private boolean speechBufferMaxReached;
    private LinearResampler resampler;
    private double inputCopyRemainingFract;

    private boolean pubSpeaking;
    private double pubSpeechDuration;
    private double pubSilenceDuration;
    private double pubTimestamp;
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
        this.prefixPaddingSeconds = toSeconds(options.prefixPaddingDuration());
        this.maxBufferedSpeechSeconds = toSeconds(options.maxBufferedSpeech());
        this.activationThreshold = options.activationThreshold();
        this.deactivationThreshold = options.deactivationThreshold();
        this.windowDuration = modelState.windowSize() / (double) options.sampleRate();
        this.cancellationRegistration = cancellationToken.onCancel(this::onCancellation);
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
            if (inputSampleRate == 0) {
                initializeInput(frameRate);
            } else if (inputSampleRate != frameRate) {
                LOGGER.error(
                        "A frame with sample rate {} was pushed to a Silero VAD stream already using {}",
                        frameRate,
                        inputSampleRate);
                return;
            }
            float[] mono = AudioDownmixer.toMonoNormalized(frame);
            pendingInput.add(mono, 0, mono.length);
            if (resampler == null) {
                inferenceSamples.add(mono, 0, mono.length);
            } else {
                resampler.process(mono, mono.length, inferenceSamples);
            }
            while (inferenceSamples.size() >= modelState.windowSize()) {
                cancellationToken.throwIfCancelled();
                if (closed.get()) {
                    throw new CancellationException("Silero VAD stream is closed");
                }
                inferenceSamples.pollInto(window, modelState.windowSize());
                processWindow();
            }
        } finally {
            stateLock.unlock();
        }
    }

    /** Resets RNN state, context, filter, buffers, and published counters per Python sentinel. */
    @Override
    public void flush() {
        cancellationToken.throwIfCancelled();
        stateLock.lock();
        try {
            ensureActive();
            resetState();
        } finally {
            stateLock.unlock();
        }
    }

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
        CancellationToken.Registration registration = cancellationRegistration;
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

    /** Allocates buffers at the first input geometry, matching Python's lazy frame setup. */
    private void initializeInput(int sampleRate) {
        inputSampleRate = sampleRate;
        long prefix = (long) (prefixPaddingSeconds * sampleRate);
        long total = (long) (maxBufferedSpeechSeconds * sampleRate) + prefix;
        if (prefix < 0 || total <= 0 || total > Integer.MAX_VALUE - 8) {
            throw new IllegalArgumentException(
                    "Speech buffer size is out of range for sample rate " + sampleRate);
        }
        prefixPaddingSamples = (int) prefix;
        speechBuffer = new short[(int) total];
        resampler = sampleRate == options.sampleRate()
                ? null
                : new LinearResampler(sampleRate, options.sampleRate());
    }

    /** Executes one Silero window with exact Python hysteresis and trailing-silence accounting. */
    private void processWindow() {
        modelState.prepareInput(window);
        float raw = vad.score(modelState);
        modelState.commitContext();

        double probability = expFilter.apply(raw);
        if (!Double.isFinite(probability)) {
            throw new IllegalStateException(
                    "Silero VAD model returned a non-finite probability: " + probability);
        }
        double eventProbability = clamp(probability);

        pubCurrentSample += modelState.windowSize();
        pubTimestamp += windowDuration;
        advanceSpeechBuffer();

        boolean isSpeech = probability >= activationThreshold
                || (pubSpeaking && probability > deactivationThreshold);
        if (pubSpeaking) {
            pubSpeechDuration += windowDuration;
        } else {
            pubSilenceDuration += windowDuration;
        }
        /*
         * Silence after the last speech window only counts once speech resumes; subtracting it
         * prevents trailing silence from inflating speechDuration and triggering false barge-in.
         */
        double trailingSilence =
                isSpeech ? 0.0 : silenceThresholdDuration + windowDuration;
        double reportedSpeechDuration =
                Math.max(0.0, pubSpeechDuration - trailingSilence);
        send(new VadEvent(
                VadEvent.Type.INFERENCE_DONE,
                toDuration(pubTimestamp),
                eventProbability,
                toDuration(reportedSpeechDuration)));

        if (isSpeech) {
            speechThresholdDuration += windowDuration;
            silenceThresholdDuration = 0.0;
            if (!pubSpeaking && speechThresholdDuration >= minSpeechSeconds) {
                pubSpeaking = true;
                pubSilenceDuration = 0.0;
                pubSpeechDuration = speechThresholdDuration;
                send(new VadEvent(
                        VadEvent.Type.START_OF_SPEECH,
                        toDuration(pubTimestamp),
                        toDuration(pubSpeechDuration)));
            }
        } else {
            silenceThresholdDuration += windowDuration;
            speechThresholdDuration = 0.0;
            if (!pubSpeaking) {
                resetWriteCursor();
            }
            if (pubSpeaking && silenceThresholdDuration >= minSilenceSeconds) {
                pubSpeaking = false;
                pubSilenceDuration = silenceThresholdDuration;
                send(new VadEvent(
                        VadEvent.Type.END_OF_SPEECH,
                        toDuration(pubTimestamp),
                        toDuration(Math.max(0.0, pubSpeechDuration - silenceThresholdDuration))));
                pubSpeechDuration = 0.0;
                resetWriteCursor();
            }
        }
    }

    /**
     * Copies input samples corresponding to the inference window into the speech buffer using the
     * same fractional drift compensation as the Python plugin.
     */
    private void advanceSpeechBuffer() {
        if (speechBuffer == null) {
            return;
        }
        double resamplingRatio = inputSampleRate / (double) options.sampleRate();
        double toCopy = modelState.windowSize() * resamplingRatio + inputCopyRemainingFract;
        int toCopyInt = (int) toCopy;
        inputCopyRemainingFract = toCopy - toCopyInt;

        int availableSpace = speechBuffer.length - speechBufferIndex;
        int toCopyBuffer = Math.min(toCopyInt, availableSpace);
        if (toCopyBuffer > 0) {
            int copied = pendingInput.copyAndDrop(
                    toCopyBuffer, speechBuffer, speechBufferIndex);
            speechBufferIndex += copied;
            int remaining = toCopyInt - copied;
            if (remaining > 0) {
                pendingInput.drop(Math.min(remaining, pendingInput.size()));
            }
        } else {
            pendingInput.drop(Math.min(toCopyInt, pendingInput.size()));
            if (!speechBufferMaxReached) {
                speechBufferMaxReached = true;
                LOGGER.warn(
                        "max_buffered_speech reached, ignoring further data for the current speech input");
            }
        }
    }

    /** Retains only the prefix-padding tail and resets the write cursor after speech ends. */
    private void resetWriteCursor() {
        if (speechBuffer == null || speechBufferIndex <= prefixPaddingSamples) {
            return;
        }
        if (prefixPaddingSamples > 0) {
            System.arraycopy(
                    speechBuffer,
                    speechBufferIndex - prefixPaddingSamples,
                    speechBuffer,
                    0,
                    prefixPaddingSamples);
        }
        speechBufferMaxReached = false;
        speechBufferIndex = prefixPaddingSamples;
    }

    private void resetState() {
        modelState.reset();
        expFilter.reset();
        speechBufferIndex = 0;
        speechBufferMaxReached = false;
        if (speechBuffer != null) {
            Arrays.fill(speechBuffer, (short) 0);
        }
        pubSpeaking = false;
        pubSpeechDuration = 0.0;
        pubSilenceDuration = 0.0;
        pubTimestamp = 0.0;
        pubCurrentSample = 0L;
        speechThresholdDuration = 0.0;
        silenceThresholdDuration = 0.0;
        pendingInput.clear();
        inferenceSamples.clear();
        inputCopyRemainingFract = 0.0;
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
}
