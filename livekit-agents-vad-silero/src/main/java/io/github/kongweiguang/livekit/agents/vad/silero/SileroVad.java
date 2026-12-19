/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.vad.silero;

import ai.onnxruntime.OrtEnvironment;
import ai.onnxruntime.OrtException;
import ai.onnxruntime.OrtSession;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.vad.silero.internal.OrtSileroModel;
import io.github.kongweiguang.livekit.agents.vad.silero.internal.SileroModelState;
import io.github.kongweiguang.livekit.agents.vad.silero.internal.SileroProbabilityModel;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Optional Silero VAD v5 voice-activity detector backed by ONNX Runtime.
 *
 * <p>One instance owns a single native {@code OrtSession} that is safely shared by concurrent
 * {@link #openStream(CancellationToken)} calls; every stream owns its RNN state, context buffers,
 * smoothing filter, and resampler. The bundled model is loaded directly from the classpath as bytes
 * so no temporary file extraction or cleanup is required.
 *
 * <p>This module is independent of {@code livekit-agents} core: core remains zero-ONNX, while
 * applications opt in to this companion artifact when they want a noise-robust local VAD.
 */
public final class SileroVad implements Vad, AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(SileroVad.class);
    private static final String BUNDLED_MODEL_RESOURCE =
            "io/github/kongweiguang/livekit/agents/vad/silero/silero_vad.onnx";

    private final SileroVadOptions options;
    private final OrtSession session;
    private final SileroProbabilityModel probabilityModel;
    private final ReentrantReadWriteLock sessionLock = new ReentrantReadWriteLock();
    private final ReentrantLock lifecycleLock = new ReentrantLock();
    private final Set<SileroVadStream> activeStreams = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean closed = new AtomicBoolean();

    private SileroVad(
            SileroVadOptions options,
            OrtSession session,
            SileroProbabilityModel probabilityModel) {
        this.options = Objects.requireNonNull(options, "options");
        this.session = session;
        this.probabilityModel = Objects.requireNonNull(probabilityModel, "probabilityModel");
    }

    /** Loads the bundled Silero VAD v5 model with Python-compatible defaults. */
    public static SileroVad load() {
        return builder().build();
    }

    /** Loads a caller-supplied ONNX model file with Python-compatible defaults. */
    public static SileroVad load(Path onnxFilePath) {
        return builder().onnxFilePath(onnxFilePath).build();
    }

    /** Loads the model using a fully validated options record. */
    public static SileroVad load(SileroVadOptions options) {
        Objects.requireNonNull(options, "options");
        OrtEnvironment environment = OrtEnvironment.getEnvironment();
        OrtSession openedSession = openSession(environment, options);
        return new SileroVad(options, openedSession, new OrtSileroModel(environment, openedSession));
    }

    /** Returns a builder with Python-compatible defaults and optional ONNX thread overrides. */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Package-private seam used by tests to exercise the exact stream state machine with a
     * deterministic probability function instead of native ONNX inference.
     */
    static SileroVad withProbabilityModel(
            SileroVadOptions options, SileroProbabilityModel probabilityModel) {
        return new SileroVad(
                Objects.requireNonNull(options, "options"),
                null,
                Objects.requireNonNull(probabilityModel, "probabilityModel"));
    }

    public SileroVadOptions options() {
        return options;
    }

    @Override
    public Capabilities capabilities() {
        return new Capabilities(true, true, true);
    }

    /**
     * Opens an independent stream. The caller's cancellation token aborts blocked events and
     * inference waits and is registered only for this stream's lifetime.
     *
     * <p>The stream is registered in {@code activeStreams} before attaching its cancellation hook
     * so concurrent cancellation during open always removes the stream cleanly.
     */
    @Override
    public VadStream openStream(CancellationToken cancellationToken) {
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        cancellationToken.throwIfCancelled();
        lifecycleLock.lock();
        try {
            if (closed.get()) {
                throw new IllegalStateException("Silero VAD is closed");
            }
            SileroVadStream stream = new SileroVadStream(
                    this,
                    options,
                    new SileroModelState(options.sampleRate()),
                    cancellationToken);
            activeStreams.add(stream);
            try {
                stream.attachCancellation();
                if (cancellationToken.isCancelled() || stream.isClosed()) {
                    stream.close();
                    activeStreams.remove(stream);
                    throw new CancellationException("Operation cancelled");
                }
                return stream;
            } catch (Throwable failure) {
                activeStreams.remove(stream);
                stream.close();
                throw failure;
            }
        } finally {
            lifecycleLock.unlock();
        }
    }

    /** Package-private test seam asserting closed or cancelled streams never leak in registry. */
    int activeStreamCount() {
        return activeStreams.size();
    }

    /** Closes all streams and releases the native ONNX session; repeated calls are no-ops. */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        List<SileroVadStream> streams;
        lifecycleLock.lock();
        try {
            streams = List.copyOf(activeStreams);
            activeStreams.clear();
        } finally {
            lifecycleLock.unlock();
        }
        for (SileroVadStream stream : streams) {
            try {
                stream.close();
            } catch (RuntimeException failure) {
                LOGGER.warn("Failed to close Silero VAD stream during shutdown", failure);
            }
        }
        sessionLock.writeLock().lock();
        try {
            if (session != null) {
                try {
                    session.close();
                } catch (OrtException failure) {
                    LOGGER.warn("Failed to close Silero VAD ONNX session", failure);
                }
            }
        } finally {
            sessionLock.writeLock().unlock();
        }
    }

    /**
     * Runs one inference under the shared session read lock so {@link #close()} cannot release the
     * native session while a stream is still executing.
     */
    float score(SileroModelState state) {
        sessionLock.readLock().lock();
        try {
            if (closed.get()) {
                throw new IllegalStateException("Silero VAD is closed");
            }
            try {
                return probabilityModel.infer(state);
            } catch (RuntimeException | Error failure) {
                throw failure;
            } catch (Exception failure) {
                throw new IllegalStateException("Silero VAD inference failed", failure);
            }
        } finally {
            sessionLock.readLock().unlock();
        }
    }

    /** Removes a stream from the active set once it closes or is cancelled. */
    void unregister(SileroVadStream stream) {
        activeStreams.remove(stream);
    }

    private static OrtSession openSession(
            OrtEnvironment environment, SileroVadOptions options) {
        byte[] modelBytes = readModelBytes(options);
        try (OrtSession.SessionOptions sessionOptions = new OrtSession.SessionOptions()) {
            sessionOptions.setIntraOpNumThreads(1);
            sessionOptions.setInterOpNumThreads(1);
            sessionOptions.setExecutionMode(
                    OrtSession.SessionOptions.ExecutionMode.SEQUENTIAL);
            sessionOptions.addConfigEntry("session.intra_op.allow_spinning", "0");
            sessionOptions.addConfigEntry("session.inter_op.allow_spinning", "0");
            if (options.forceCpu()) {
                sessionOptions.addCPU(true);
            }
            return environment.createSession(modelBytes, sessionOptions);
        } catch (OrtException failure) {
            throw new IllegalStateException("Failed to initialize Silero VAD ONNX session", failure);
        }
    }

    private static byte[] readModelBytes(SileroVadOptions options) {
        Path customPath = options.onnxFilePath();
        if (customPath != null) {
            try {
                return Files.readAllBytes(customPath);
            } catch (IOException failure) {
                throw new IllegalStateException(
                        "Failed to read Silero VAD model file: " + customPath, failure);
            }
        }
        ClassLoader loader = SileroVad.class.getClassLoader();
        try (InputStream input = loader.getResourceAsStream(BUNDLED_MODEL_RESOURCE)) {
            if (input == null) {
                throw new IllegalStateException(
                        "Bundled Silero VAD model resource is missing: " + BUNDLED_MODEL_RESOURCE);
            }
            return input.readAllBytes();
        } catch (IOException failure) {
            throw new IllegalStateException(
                    "Failed to read bundled Silero VAD model resource", failure);
        }
    }

    /** Fluent wrapper over {@link SileroVadOptions.Builder} that loads the model on build. */
    public static final class Builder {
        private final SileroVadOptions.Builder options = SileroVadOptions.builder();

        public Builder sampleRate(int sampleRate) {
            options.sampleRate(sampleRate);
            return this;
        }

        public Builder minSpeechDuration(Duration minSpeechDuration) {
            options.minSpeechDuration(minSpeechDuration);
            return this;
        }

        public Builder minSilenceDuration(Duration minSilenceDuration) {
            options.minSilenceDuration(minSilenceDuration);
            return this;
        }

        public Builder activationThreshold(double activationThreshold) {
            options.activationThreshold(activationThreshold);
            return this;
        }

        public Builder deactivationThreshold(double deactivationThreshold) {
            options.deactivationThreshold(deactivationThreshold);
            return this;
        }

        public Builder forceCpu(boolean forceCpu) {
            options.forceCpu(forceCpu);
            return this;
        }

        public Builder onnxFilePath(Path onnxFilePath) {
            options.onnxFilePath(onnxFilePath);
            return this;
        }

        public SileroVad build() {
            return SileroVad.load(options.build());
        }
    }
}
