/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.examples;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechData;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Local zero-API-key, full-duplex barge-in voice agent demo.
 *
 * <p>Audio flows through {@link EnergyVad} and {@link Stt#adaptWithVad} for turn detection, a
 * deterministic echo {@link Llm}, and {@link Tts#adaptWithTokenizer} backed by a clear tone-based
 * synthetic voice. Output plays through the Direct Room audio track, and user speech can interrupt
 * playback at any time through the standard barge-in pipeline.
 *
 * <p>Run against a local {@code livekit-server --dev} with {@code --dev}, or point
 * {@code LIVEKIT_URL} and {@code LIVEKIT_TOKEN} at an existing deployment.
 */
public final class EchoVoiceAgentDemo {
    private static final Logger LOGGER = LoggerFactory.getLogger(EchoVoiceAgentDemo.class);
    private static final String DEFAULT_DEV_URL = "ws://localhost:7880";
    private static final String DEFAULT_DEV_API_KEY = "devkey";
    private static final String DEFAULT_DEV_API_SECRET = "secret";
    private static final String DEFAULT_ROOM = "voice-demo";
    private static final String DEFAULT_IDENTITY = "java-agent";
    private static final int TTS_SAMPLE_RATE = 24_000;
    private static final double TONE_AMPLITUDE = 0.22;

    private EchoVoiceAgentDemo() {
    }

    public static void main(String[] args) {
        DemoOptions options;
        try {
            options = DemoOptions.parse(args, System.getenv());
        } catch (IllegalArgumentException failure) {
            System.err.println(failure.getMessage());
            printUsage();
            System.exit(2);
            return;
        }
        if (options.help()) {
            printUsage();
            return;
        }
        int exitCode = 0;
        try {
            run(options);
        } catch (Throwable failure) {
            exitCode = 1;
            Throwable cause = unwrap(failure);
            System.err.println("Echo voice agent stopped: " + cause.getMessage());
            if (cause instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            if (options.verbose()) {
                cause.printStackTrace();
            } else {
                LOGGER.debug("Echo voice agent failure", cause);
            }
        }
        if (exitCode != 0) {
            System.exit(exitCode);
        }
    }

    /** Builds the complete local session configuration using unified {@link TurnHandlingOptions}. */
    public static SessionOptions buildSessionOptions() {
        Vad vad = new EnergyVad();
        return SessionOptions.builder()
                .vad(vad)
                .stt(Stt.adaptWithVad(new EnergyEchoBatchStt(), vad))
                .llm(echoLlm())
                .tts(echoToneTts())
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.AUTO)
                        .endpointing(EndpointingOptions.fixed(
                                Duration.ofMillis(350),
                                Duration.ofSeconds(2),
                                Duration.ofMillis(700)))
                        .interruption(InterruptionOptions.builder()
                                .enabled(true)
                                .minDuration(Duration.ofMillis(350))
                                .minWords(1)
                                .resumeFalseInterruption(true)
                                .build())
                        .build())
                .sessionCloseTimeout(Duration.ofSeconds(3))
                .build();
    }

    /** Builds the demo agent with a short spoken greeting on entry. */
    public static Agent buildAgent() {
        return Agent.builder()
                .id("echo-agent")
                .instructions("You are a local echo voice demo. Repeat what the user said.")
                .onEnter(context -> context.session().say(
                        "Echo demo ready. Say something and I will repeat it back."))
                .build();
    }

    /** Returns the deterministic streaming echo LLM used by the demo. */
    public static Llm echoLlm() {
        return (request, cancellationToken) -> {
            cancellationToken.throwIfCancelled();
            String userText = latestUserText(request.chatContext());
            String reply = userText == null || userText.isBlank()
                    ? "I did not hear any speech yet."
                    : "You said: " + userText + ". Echoing it back from the local Java agent demo.";
            return AsyncStream.of(chunkForStreaming(reply));
        };
    }

    /**
     * Returns the tokenizer-backed batch TTS adapter that synthesizes clear, click-free tone PCM.
     * The signal is intentionally synthetic so the demo stays deterministic and dependency-free.
     */
    public static Tts echoToneTts() {
        return Tts.adaptWithTokenizer(new Tts.BatchTts() {
            @Override
            public CompletableFuture<AudioFrame> synthesize(
                    String text, Tts.TtsOptions options, CancellationToken cancellationToken) {
                cancellationToken.throwIfCancelled();
                return CompletableFuture.completedFuture(synthesizeToneFrame(text));
            }

            @Override
            public int sampleRate() {
                return TTS_SAMPLE_RATE;
            }

            @Override
            public int numChannels() {
                return 1;
            }
        });
    }

    private static List<LlmChunk> chunkForStreaming(String reply) {
        String[] pieces = reply.split("(?<=\\s)");
        List<LlmChunk> chunks = new ArrayList<>();
        StringBuilder chunk = new StringBuilder();
        int tokens = 0;
        for (String piece : pieces) {
            chunk.append(piece);
            tokens++;
            if (tokens == 4) {
                chunks.add(LlmChunk.text(chunk.toString()));
                chunk.setLength(0);
                tokens = 0;
            }
        }
        if (chunk.length() > 0) {
            chunks.add(LlmChunk.text(chunk.toString()));
        }
        return chunks;
    }

    private static String latestUserText(ChatContext chatContext) {
        List<ChatMessage> items = new ArrayList<>();
        for (var item : chatContext.items()) {
            if (item instanceof ChatMessage message && message.role() == ChatRole.USER) {
                items.add(message);
            }
        }
        return items.isEmpty() ? null : items.getLast().content();
    }

    private static AudioFrame synthesizeToneFrame(String text) {
        String clean = Objects.requireNonNullElse(text, "").strip();
        if (clean.isEmpty()) {
            return AudioFrame.fromPcm16(new short[1], TTS_SAMPLE_RATE, 1);
        }
        int[] codePoints = clean.codePoints().toArray();
        long rawSamples = 0;
        for (int codePoint : codePoints) {
            rawSamples += Character.isWhitespace(codePoint)
                    ? samplesForMillis(25)
                    : samplesForMillis(55);
        }
        int totalSamples = (int) Math.max(
                samplesForMillis(220),
                Math.min(samplesForMillis(5_000), rawSamples));
        short[] pcm = new short[totalSamples];
        int position = 0;
        for (int codePoint : codePoints) {
            if (position >= totalSamples) {
                break;
            }
            boolean whitespace = Character.isWhitespace(codePoint);
            int segmentSamples = whitespace
                    ? samplesForMillis(25)
                    : samplesForMillis(55);
            if (whitespace) {
                position += Math.min(segmentSamples, totalSamples - position);
                continue;
            }
            double frequency = 320.0 + Math.floorMod(codePoint, 12) * 45.0;
            for (int index = 0;
                    index < segmentSamples && position < totalSamples;
                    index++, position++) {
                double envelope = envelope(index, segmentSamples);
                double value = Math.sin(2.0 * Math.PI * frequency * index / TTS_SAMPLE_RATE)
                        * TONE_AMPLITUDE * Short.MAX_VALUE * envelope;
                pcm[position] = (short) Math.max(
                        Short.MIN_VALUE,
                        Math.min(Short.MAX_VALUE, Math.round(value)));
            }
        }
        return AudioFrame.fromPcm16(pcm, TTS_SAMPLE_RATE, 1);
    }

    private static int samplesForMillis(int millis) {
        return TTS_SAMPLE_RATE * millis / 1000;
    }

    private static double envelope(int index, int segmentSamples) {
        int fade = Math.max(1, Math.min(segmentSamples / 4, samplesForMillis(4)));
        if (index < fade) {
            return index / (double) fade;
        }
        if (index >= segmentSamples - fade) {
            return (segmentSamples - index) / (double) fade;
        }
        return 1.0;
    }

    private static void run(DemoOptions options) throws Exception {
        Room room = new Room();
        AgentSession session = null;
        Thread shutdownHook = null;
        boolean hookAdded = false;
        AtomicReference<AgentSession> sessionRef = new AtomicReference<>();
        AtomicBoolean teardownStarted = new AtomicBoolean();
        /*
         * One idempotent teardown path is shared by the Ctrl+C hook and main's finally block.
         * The AtomicBoolean guard prevents concurrent session/room/native shutdown races when
         * the JVM is terminating while the main thread unwinds.
         */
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
            closeRoom(room);
            LiveKitRtc.shutdown();
        };
        try {
            room.connect(options.url(), options.token()).get(15, TimeUnit.SECONDS);
            session = new AgentSession(buildSessionOptions());
            sessionRef.set(session);
            session.onEvent(EchoVoiceAgentDemo::logEvent);
            shutdownHook = new Thread(teardown, "echo-agent-shutdown");
            Runtime.getRuntime().addShutdownHook(shutdownHook);
            hookAdded = true;
            session.start(buildAgent(), room).get(15, TimeUnit.SECONDS);
            System.out.println("Echo agent connected to " + options.room()
                    + " as " + options.identity() + " — press Ctrl+C to stop.");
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

    private static void closeRoom(Room room) {
        try {
            room.close();
        } catch (Throwable ignored) {
            // Native handles are released on a best-effort basis during teardown.
        }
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

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof ExecutionException
                || current instanceof java.util.concurrent.CompletionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static void printUsage() {
        System.out.println("""
                Usage: EchoVoiceAgentDemo [--dev] [options]

                Connection (choose one):
                  LIVEKIT_URL + LIVEKIT_TOKEN   Use an existing LiveKit deployment
                  --dev                        Mint a devkey/secret token locally

                Options:
                  --room <name>       Room name (default: voice-demo)
                  --identity <id>     Participant identity (default: java-agent)
                  --verbose           Show diagnostic failures
                  --help, -h          Show this help

                Examples:
                  EchoVoiceAgentDemo --dev --room voice-demo
                  LIVEKIT_URL=wss://example.livekit.cloud LIVEKIT_TOKEN=... EchoVoiceAgentDemo
                """);
    }

    /** Deterministic batch recognizer that turns captured speech into a short report. */
    private static final class EnergyEchoBatchStt implements Stt.BatchStt {
        @Override
        public CompletableFuture<SpeechData> transcribe(
                AudioFrame audio, Stt.SttOptions options, CancellationToken cancellationToken) {
            cancellationToken.throwIfCancelled();
            Objects.requireNonNull(audio, "audio");
            if (audio.samplesPerChannel() == 0) {
                return CompletableFuture.completedFuture(new SpeechData("", 0.0));
            }
            double rms = normalizedRms(audio);
            if (rms < 1e-4) {
                return CompletableFuture.completedFuture(new SpeechData("", 0.0));
            }
            double seconds = audio.duration().toNanos() / 1_000_000_000.0;
            String text = String.format(
                    Locale.ROOT, "I heard %.2f seconds of speech", Math.max(0.01, seconds));
            double confidence = Math.min(0.99, Math.max(0.5, rms * 2.0));
            return CompletableFuture.completedFuture(new SpeechData(text, confidence));
        }

        private static double normalizedRms(AudioFrame frame) {
            short[] samples = frame.pcm16();
            if (samples.length == 0) {
                return 0.0;
            }
            double sumSquares = 0.0;
            for (short sample : samples) {
                double normalized = sample / 32768.0;
                sumSquares += normalized * normalized;
            }
            return Math.sqrt(sumSquares / samples.length);
        }
    }

    /** CLI parsing is environment-injectable and never accepts secrets as arguments. */
    record DemoOptions(
            String url,
            String token,
            String room,
            String identity,
            boolean devMode,
            boolean verbose,
            boolean help) {

        static DemoOptions parse(String[] args, Map<String, String> environment) {
            Objects.requireNonNull(args, "args");
            Objects.requireNonNull(environment, "environment");
            String room = DEFAULT_ROOM;
            String identity = DEFAULT_IDENTITY;
            boolean dev = false;
            boolean verbose = false;
            boolean help = false;

            for (int index = 0; index < args.length; index++) {
                String arg = args[index];
                switch (arg) {
                    case "--dev" -> dev = true;
                    case "--verbose" -> verbose = true;
                    case "--help", "-h" -> help = true;
                    case "--room" -> room = requiredValue(args, ++index, arg, "room");
                    case "--identity" -> identity = requiredValue(args, ++index, arg, "identity");
                    default -> throw new IllegalArgumentException("Unknown argument: " + arg);
                }
            }

            if (help) {
                return new DemoOptions(null, null, room, identity, false, verbose, true);
            }
            String envUrl = env(environment, "LIVEKIT_URL");
            String envToken = env(environment, "LIVEKIT_TOKEN");
            if (envToken != null) {
                // Real credentials always win over --dev, avoiding accidental
                // replacement of a production token with a local dev token.
                if (envUrl == null) {
                    throw new IllegalArgumentException(
                            "LIVEKIT_URL must be set when LIVEKIT_TOKEN is used");
                }
                return new DemoOptions(envUrl, envToken, room, identity, false, verbose, false);
            }
            if (!dev) {
                throw new IllegalArgumentException(
                        "Set LIVEKIT_URL and LIVEKIT_TOKEN, or pass --dev for a local server");
            }
            String url = envUrl == null ? DEFAULT_DEV_URL : envUrl;
            String token = DevAccessToken.generateAgent(
                    DEFAULT_DEV_API_KEY,
                    DEFAULT_DEV_API_SECRET,
                    room,
                    identity);
            return new DemoOptions(url, token, room, identity, true, verbose, false);
        }

        private static String requiredValue(
                String[] args, int index, String flag, String name) {
            if (index >= args.length) {
                throw new IllegalArgumentException("Missing value for " + flag);
            }
            String value = args[index];
            if (value == null || value.isBlank()) {
                throw new IllegalArgumentException(name + " must not be blank");
            }
            return value;
        }

        private static String env(Map<String, String> environment, String name) {
            String value = environment.get(name);
            return value == null || value.isBlank() ? null : value;
        }

        @Override
        public String toString() {
            return "DemoOptions[url=" + url + ", room=" + room + ", identity=" + identity
                    + ", devMode=" + devMode + ", verbose=" + verbose + ", help=" + help
                    + ", token=<redacted>]";
        }
    }
}
