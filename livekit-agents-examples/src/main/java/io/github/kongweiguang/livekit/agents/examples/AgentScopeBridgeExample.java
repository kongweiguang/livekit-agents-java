/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.examples;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.SpeechHandle;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.eot.smartturn.SmartTurnDetector;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechData;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.vad.silero.SileroVad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.io.IOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Idiomatic bridge between an external Agent framework (AgentScope Java, Spring AI, LangChain4j)
 * and the realtime voice pipeline in {@code livekit-agents-java}.
 *
 * <p>Ownership is deliberately split:
 * <ul>
 *   <li><strong>External agent framework</strong> — owns its model, tools, memory, and ReAct loop.</li>
 *   <li><strong>{@code livekit-agents-java}</strong> — owns only the realtime voice path:
 *       {@code RoomIO -> SileroVad -> Stt -> audio EOT/barge-in -> external agent bridge -> Tts ->
 *       synchronized transcript}.</li>
 * </ul>
 *
 * <p>Speech-to-text and text-to-speech remain ordinary SPIs; the only integration point for the
 * external agent is the streaming text bridge built from {@link Llm#of} and
 * {@link AsyncStream#channel(int)}. Proactive announcements and tool progress can stream back
 * through {@link AgentSession#say(AsyncStream)}, and external tools can call {@link VoiceControls}
 * for direct in-JVM control without leaving the process.
 */
public final class AgentScopeBridgeExample implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(AgentScopeBridgeExample.class);
    private static final int BRIDGE_CHANNEL_CAPACITY = 32;
    private static final String DEFAULT_ROOM = "agentscope-bridge-demo";
    private static final String DEFAULT_IDENTITY = "agentscope-agent";
    private static final String SMART_TURN_MODEL_DIR_ENV = "SMART_TURN_MODEL_DIR";

    /**
     * Minimal streaming surface an AgentScope Java / Spring AI / LangChain4j adapter implements.
     *
     * <p>The framework keeps tools, memory, and its ReAct loop; this callback only turns a
     * conversation snapshot into plain-text deltas.
     */
    @FunctionalInterface
    public interface ExternalAgent {
        AsyncStream<String> reply(ChatContext chatContext, CancellationToken cancellationToken);
    }

    /**
     * Direct in-JVM voice controls exposed to external agent tools.
     *
     * <p>Attach once the voice session exists; tools can then speak, stream progress tokens
     * through TTS, interrupt speech, or end the session without routing through the LLM bridge.
     */
    public static final class VoiceControls {
        private volatile AgentSession session;

        /** Binds these controls to the live session (replaceable on reconnect). */
        public void attach(AgentSession session) {
            this.session = Objects.requireNonNull(session, "session");
        }

        /** Speaks text directly through the realtime pipeline. */
        public SpeechHandle say(String text) {
            return requireSession().say(text);
        }

        /** Streams an announcement or tool-progress tokens directly into TTS. */
        public SpeechHandle say(AsyncStream<String> textStream) {
            return requireSession().say(textStream);
        }

        /** Interrupts active speech from an external tool or barge-in decision. */
        public CompletableFuture<Void> interrupt() {
            return requireSession().interrupt();
        }

        /** Ends the voice session from an external tool. */
        public void close() {
            requireSession().close();
        }

        private AgentSession requireSession() {
            AgentSession current = session;
            if (current == null) {
                throw new IllegalStateException("VoiceControls is not attached to a session");
            }
            return current;
        }
    }

    private final ExternalAgent externalAgent;
    private final SileroVad vad;
    private final TurnDetector turnDetector;

    /**
     * Loads the bundled Silero VAD v5 ONNX model (250 ms default silence) and optionally loads
     * {@link SmartTurnDetector} when {@code SMART_TURN_MODEL_DIR} is set. Failures loading the
     * optional turn detector log a warning and fall back to VAD mode ({@code null}); any unexpected
     * failure during construction closes the loaded VAD before propagating.
     */
    public AgentScopeBridgeExample(ExternalAgent externalAgent) {
        this(
                externalAgent,
                System.getenv(),
                SileroVad::load,
                AgentScopeBridgeExample::loadTurnDetector);
    }

    /** Package-private constructor seam for verifying optional-EOT fallback and VAD cleanup. */
    AgentScopeBridgeExample(
            ExternalAgent externalAgent,
            Map<String, String> environment,
            Supplier<SileroVad> vadSupplier,
            TurnDetectorLoader turnDetectorLoader) {
        this.externalAgent = Objects.requireNonNull(externalAgent, "externalAgent");
        Objects.requireNonNull(environment, "environment");
        Objects.requireNonNull(vadSupplier, "vadSupplier");
        Objects.requireNonNull(turnDetectorLoader, "turnDetectorLoader");
        SileroVad loadedVad = Objects.requireNonNull(vadSupplier.get(), "vad");
        boolean initialized = false;
        try {
            TurnDetector loadedTurnDetector;
            try {
                loadedTurnDetector = turnDetectorLoader.load(environment);
            } catch (Exception failure) {
                LOGGER.warn(
                        "Failed to load SmartTurnDetector from {}; falling back to VAD mode",
                        SMART_TURN_MODEL_DIR_ENV,
                        unwrap(failure));
                loadedTurnDetector = null;
            }
            this.turnDetector = loadedTurnDetector;
            this.vad = loadedVad;
            initialized = true;
        } finally {
            if (!initialized) {
                loadedVad.close();
            }
        }
    }

    @FunctionalInterface
    interface TurnDetectorLoader {
        TurnDetector load(Map<String, String> environment) throws IOException;
    }

    /**
     * Loads local Smart Turn v3 audio EOT when {@code SMART_TURN_MODEL_DIR} is configured; returns
     * {@code null} otherwise so {@link TurnMode#AUTO} falls back cleanly to VAD mode.
     */
    static TurnDetector loadTurnDetector(Map<String, String> environment) throws IOException {
        Objects.requireNonNull(environment, "environment");
        String directory = env(environment, SMART_TURN_MODEL_DIR_ENV);
        if (directory == null) {
            return null;
        }
        return SmartTurnDetector.fromDirectory(Path.of(directory.strip()));
    }

    /** Releases the bundled Silero ONNX session and an optional ONNX turn detector. */
    @Override
    public void close() {
        vad.close();
        if (turnDetector instanceof AutoCloseable resource) {
            try {
                resource.close();
            } catch (Exception ignored) {
                // Best-effort resource release during shutdown.
            }
        }
    }

    /**
     * The idiomatic bridge: adapts any external streaming agent into the plain core {@link Llm}
     * SPI.
     *
     * <p>This intentionally returns a plain {@link Llm} rather than {@code SpeculativeLlm}:
     * external Agent frameworks may invoke tools or mutate memory/state, so they must not run on
     * speculative preemptive generation before a user turn is formally committed.
     *
     * <p>A bounded channel decouples the framework's thread/callback model from the runtime's
     * single-consumer stream contract; cancellation closes the channel immediately so the engine
     * wakes even if the external framework is slow to react to its token.
     */
    public static Llm bridge(ExternalAgent externalAgent) {
        Objects.requireNonNull(externalAgent, "externalAgent");
        // Plain Llm (not SpeculativeLlm): external Agent frameworks may trigger tool side effects.
        return Llm.of((chatContext, cancellationToken) -> {
            AsyncStream.Channel<String> out = AsyncStream.channel(BRIDGE_CHANNEL_CAPACITY);
            CancellationToken.Registration registration = cancellationToken.onCancel(out::close);
            Thread.ofVirtual().name("agentscope-bridge").start(() -> {
                try (AsyncStream<String> tokens =
                        externalAgent.reply(chatContext, cancellationToken)) {
                    for (String token : tokens) {
                        cancellationToken.throwIfCancelled();
                        out.send(token, cancellationToken);
                    }
                    out.complete();
                } catch (CancellationException cancelled) {
                    out.close();
                } catch (Throwable failure) {
                    if (cancellationToken.isCancelled()) {
                        out.close();
                    } else {
                        out.fail(failure);
                    }
                } finally {
                    registration.close();
                }
            });
            return out;
        });
    }

    /**
     * Builds session options using unified {@link TurnHandlingOptions}, Silero VAD (250 ms default
     * silence), optional Smart Turn audio EOT, and the side-effect-safe external agent bridge.
     */
    public SessionOptions sessionOptions() {
        return SessionOptions.builder()
                .vad(vad)
                .stt(Stt.adaptWithVad(new DemoBatchStt(), vad))
                .llm(bridge(externalAgent))
                .tts(EchoVoiceAgentDemo.echoToneTts())
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.AUTO)
                        .turnDetector(turnDetector)
                        .endpointing(EndpointingOptions.dynamic(
                                Duration.ofMillis(300), Duration.ofMillis(2500)))
                        .interruption(InterruptionOptions.builder()
                                .enabled(true)
                                .minDuration(Duration.ofMillis(350))
                                .minWords(1)
                                .resumeFalseInterruption(true)
                                .falseInterruptionTimeout(Duration.ofSeconds(2))
                                .backchannelBoundary(Duration.ofSeconds(1), Duration.ofSeconds(1))
                                .build())
                        .build())
                .sessionCloseTimeout(Duration.ofSeconds(5))
                .build();
    }

    /**
     * Builds the agent wrapper owned by the voice runtime. The greeting demonstrates streaming
     * {@code session.say(AsyncStream<String>)} for proactive announcements.
     */
    public static Agent buildAgent() {
        return Agent.builder()
                .id("agentscope-bridge-agent")
                .instructions("Realtime voice transport for an external AgentScope Java agent.")
                .onEnter(context -> context.session().say(streamTokens(
                        List.of("AgentScope bridge ready. ", "Ask me anything."))))
                .build();
    }

    /**
     * Creates a bounded token stream for proactive announcements or tool progress.
     *
     * <p>External frameworks can push tokens asynchronously into {@link AsyncStream#channel(int)}
     * and pass that stream to {@code session.say(stream)}; this helper shows the same pattern
     * without leaving a producer thread alive.
     */
    public static AsyncStream<String> streamTokens(List<String> pieces) {
        Objects.requireNonNull(pieces, "pieces");
        AsyncStream.Channel<String> channel = AsyncStream.channel(Math.max(1, pieces.size()));
        for (String piece : pieces) {
            channel.trySend(Objects.requireNonNull(piece, "piece"));
        }
        channel.complete();
        return channel;
    }

    /**
     * Simulated external AgentScope/ReAct agent used by {@link #main(String[])}. Its tools can
     * receive {@link VoiceControls} to call {@code session.say(...)}, {@code interrupt()}, or
     * {@code close()} directly in the JVM.
     */
    public static ExternalAgent demoExternalAgent(VoiceControls controls) {
        Objects.requireNonNull(controls, "controls");
        return (chatContext, cancellationToken) -> {
            cancellationToken.throwIfCancelled();
            String userText = latestUserText(chatContext);
            String command = userText == null ? "" : userText.strip();
            if (command.equalsIgnoreCase("announce")) {
                // External tool path: stream a proactive announcement directly through the session.
                // Tools can likewise call controls.interrupt() or controls.close() in-JVM.
                controls.say(streamTokens(List.of(
                        "Proactive announcement ", "from an external AgentScope tool.")));
                return AsyncStream.empty();
            }
            String answer = userText == null || userText.isBlank()
                    ? "I am listening. Tell me what you need."
                    : "AgentScope bridge received: " + userText;
            return AsyncStream.of(splitTokens(answer));
        };
    }

    public static void main(String[] args) {
        try {
            runMain();
        } catch (Throwable failure) {
            Throwable cause = unwrap(failure);
            LOGGER.error("AgentScope bridge example stopped: {}", cause.getMessage(), cause);
            System.exit(1);
        }
    }

    /** Resolves connection settings and runs until Ctrl+C or disconnect. */
    private static void runMain() throws Exception {
        Map<String, String> environment = System.getenv();
        String url = requireEnv(environment, "LIVEKIT_URL");
        String configuredRoom = env(environment, "LIVEKIT_ROOM");
        String room = configuredRoom == null ? DEFAULT_ROOM : configuredRoom;
        String token = env(environment, "LIVEKIT_TOKEN");
        if (token == null) {
            token = DevAccessToken.generateAgent(
                    envOrDefault(environment, "LIVEKIT_API_KEY", "devkey"),
                    envOrDefault(environment, "LIVEKIT_API_SECRET", "secret"),
                    room,
                    envOrDefault(environment, "LIVEKIT_IDENTITY", DEFAULT_IDENTITY));
        }
        VoiceControls controls = new VoiceControls();
        try (AgentScopeBridgeExample example =
                new AgentScopeBridgeExample(demoExternalAgent(controls))) {
            example.runDirectRoom(url, token, room, controls);
        }
    }

    /**
     * Connects a caller-owned Room, attaches direct voice controls, and runs the voice session in
     * Direct Room mode. Teardown is shared by the shutdown hook and the finally block behind one
     * {@link AtomicBoolean} guard to avoid concurrent native cleanup on Ctrl+C.
     */
    public void runDirectRoom(
            String url, String token, String roomName, VoiceControls controls) throws Exception {
        Objects.requireNonNull(url, "url");
        Objects.requireNonNull(token, "token");
        Objects.requireNonNull(controls, "controls");
        Room room = new Room();
        AgentSession session = null;
        Thread shutdownHook = null;
        boolean hookAdded = false;
        AtomicReference<AgentSession> sessionRef = new AtomicReference<>();
        AtomicBoolean teardownStarted = new AtomicBoolean();
        Runnable teardown = () -> {
            if (!teardownStarted.compareAndSet(false, true)) {
                return;
            }
            AgentSession activeSession = sessionRef.get();
            if (activeSession != null) {
                try {
                    activeSession.close();
                    activeSession.closed().get(3, TimeUnit.SECONDS);
                } catch (Throwable ignored) {
                    // Best-effort cleanup after a failed run or during JVM termination.
                }
            }
            try {
                if (room.isConnected()) {
                    room.disconnect().get(3, TimeUnit.SECONDS);
                }
            } catch (Throwable ignored) {
                // The room may already be disconnected or this is JVM termination.
            }
            try {
                room.close();
            } catch (Throwable ignored) {
                // Best-effort native handle release.
            }
            LiveKitRtc.shutdown();
        };
        try {
            room.connect(url, token).get(15, TimeUnit.SECONDS);
            session = new AgentSession(sessionOptions());
            sessionRef.set(session);
            controls.attach(session);
            session.onEvent(AgentScopeBridgeExample::logEvent);
            shutdownHook = new Thread(teardown, "agentscope-bridge-shutdown");
            Runtime.getRuntime().addShutdownHook(shutdownHook);
            hookAdded = true;
            session.start(buildAgent(), room).get(15, TimeUnit.SECONDS);
            String destination = roomName == null || roomName.isBlank()
                    ? ""
                    : " to room " + roomName;
            System.out.println("AgentScope bridge connected" + destination
                    + " — press Ctrl+C to stop.");
            session.closed().join();
        } finally {
            teardown.run();
            if (hookAdded) {
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook);
                } catch (IllegalStateException ignored) {
                    // JVM shutdown is already running the hook.
                }
            }
        }
    }

    /** Overload for hosts that drive the external agent without direct voice tool controls. */
    public void runDirectRoom(String url, String token, String roomName) throws Exception {
        runDirectRoom(url, token, roomName, new VoiceControls());
    }

    private static void logEvent(SessionEvent event) {
        switch (event) {
            case SessionEvent.AgentStateChanged changed ->
                    System.out.println("[agent] state=" + changed.state());
            case SessionEvent.UserStateChanged changed ->
                    System.out.println("[user] state=" + changed.state());
            case SessionEvent.UserInputTranscribed transcribed ->
                    System.out.println("[transcript" + (transcribed.finalTranscript() ? "" : " interim")
                            + "] " + transcribed.text());
            case SessionEvent.ConversationItemAdded added ->
                    LOGGER.debug("conversation item: {}", added.item());
            case SessionEvent.SpeechCreated created ->
                    LOGGER.debug("speech created: {}", created.speech().id());
            case SessionEvent.EotPredicted predicted ->
                    LOGGER.debug("eot predicted: model={}, p={}, threshold={}, duration={}ms",
                            predicted.model(), predicted.probability(), predicted.threshold(),
                            predicted.inferenceDuration().toMillis());
            case SessionEvent.EotPredictionSkipped skipped ->
                    LOGGER.debug("eot skipped: reason={}, language={}",
                            skipped.reason(), skipped.language());
            case SessionEvent.FalseInterruptionDetected detected ->
                    LOGGER.debug("false interruption candidate: speechGen={}",
                            detected.speechGeneration());
            case SessionEvent.FalseInterruptionResumed resumed ->
                    LOGGER.debug("false interruption resumed: speechGen={}",
                            resumed.speechGeneration());
            case SessionEvent.BackchannelDetected backchannel ->
                    LOGGER.debug("backchannel detected: text={}", backchannel.text());
            case SessionEvent.ErrorOccurred error ->
                    LOGGER.warn("Session error", error.error());
            case SessionEvent.SessionClosed closed ->
                    System.out.println("[agent] session closed");
        }
    }

    private static String latestUserText(ChatContext chatContext) {
        for (int index = chatContext.items().size() - 1; index >= 0; index--) {
            ChatItem item = chatContext.items().get(index);
            if (item instanceof ChatMessage message && message.role() == ChatRole.USER) {
                return message.content();
            }
        }
        return null;
    }

    /** Splits text into small word-like tokens to exercise true delta streaming through TTS. */
    private static List<String> splitTokens(String text) {
        String[] pieces = text.split("(?<=\\s)");
        List<String> tokens = new ArrayList<>(pieces.length);
        for (String piece : pieces) {
            if (!piece.isEmpty()) {
                tokens.add(piece);
            }
        }
        return tokens;
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof ExecutionException
                || current instanceof java.util.concurrent.CompletionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static String envOrDefault(
            Map<String, String> environment, String name, String fallback) {
        String value = env(environment, name);
        return value == null ? fallback : value;
    }

    private static String requireEnv(Map<String, String> environment, String name) {
        String value = env(environment, name);
        if (value == null) {
            throw new IllegalArgumentException(name + " must be set");
        }
        return value;
    }

    private static String env(Map<String, String> environment, String name) {
        String value = environment.get(name);
        return value == null || value.isBlank() ? null : value;
    }

    /** Placeholder batch recognizer; replace with your real streaming or batch ASR provider. */
    private static final class DemoBatchStt implements Stt.BatchStt {
        @Override
        public CompletableFuture<SpeechData> transcribe(
                AudioFrame audio, Stt.SttOptions options, CancellationToken cancellationToken) {
            cancellationToken.throwIfCancelled();
            Objects.requireNonNull(audio, "audio");
            Objects.requireNonNull(options, "options");
            double seconds = audio.duration().toNanos() / 1_000_000_000.0;
            return CompletableFuture.completedFuture(new SpeechData(
                    String.format(java.util.Locale.ROOT, "voice input (%.2f s)", seconds),
                    0.9));
        }
    }
}
