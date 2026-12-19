/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.examples;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentContext;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.AgentHandoffItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.eot.smartturn.SmartTurnDetector;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechData;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.vad.silero.SileroVad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import okhttp3.Call;
import okhttp3.Callback;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okhttp3.ResponseBody;
import okio.BufferedSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Enterprise reference example for wiring custom HTTP ASR, streaming SSE LLM, audio EOT, TTS,
 * lifecycle hooks, and Direct Room output around {@code livekit-agents}.
 *
 * <p>All HTTP providers share one {@link OkHttpClient} and one Jackson {@link ObjectMapper}.
 * Cancellation is cooperative and immediate: barge-in or session close invokes
 * {@link Call#cancel()} through {@link CancellationToken#onCancel(Runnable)}, aborting an in-flight
 * SSE response instead of waiting for its read timeout. The SSE bridge forwards deltas through the
 * public {@link AsyncStream#channel(int)} so backpressure and abort semantics match the runtime.
 *
 * <p>{@link #main(String[])} uses the bundled {@link SileroVad} model (250 ms default silence) and
 * optionally loads {@link SmartTurnDetector} when {@code SMART_TURN_MODEL_DIR} points at a local
 * directory containing {@code smart-turn-v3.2-cpu.onnx}. When unset, {@link TurnMode#AUTO} falls
 * back cleanly to VAD turn detection. The explicit-constructor overloads keep lightweight
 * {@link EnergyVad} wiring available for tests and custom hosts.
 */
public final class CustomHttpAgentExample {
    private static final Logger LOGGER = LoggerFactory.getLogger(CustomHttpAgentExample.class);
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int TTS_SAMPLE_RATE = 24_000;
    private static final int TTS_CHANNELS = 1;
    private static final Duration HTTP_TIMEOUT = Duration.ofSeconds(30);
    private static final String DEFAULT_DEV_ROOM = "http-agent-demo";
    private static final String SMART_TURN_MODEL_DIR_ENV = "SMART_TURN_MODEL_DIR";

    private final URI asrEndpoint;
    private final URI llmEndpoint;
    private final URI ttsEndpoint;
    private final String apiKey;
    private final Vad vad;
    private final TurnDetector turnDetector;
    private final OkHttpClient httpClient;

    /**
     * Creates a lightweight reference wiring with {@link EnergyVad} and no audio EOT model so
     * {@link TurnMode#AUTO} runs in VAD mode.
     */
    public CustomHttpAgentExample(
            URI asrEndpoint, URI llmEndpoint, URI ttsEndpoint, String apiKey) {
        this(asrEndpoint, llmEndpoint, ttsEndpoint, apiKey, new EnergyVad(), null);
    }

    /** Creates the reference wiring with a caller-supplied VAD and no audio EOT model. */
    public CustomHttpAgentExample(
            URI asrEndpoint, URI llmEndpoint, URI ttsEndpoint, String apiKey, Vad vad) {
        this(asrEndpoint, llmEndpoint, ttsEndpoint, apiKey, vad, null);
    }

    /**
     * Creates the reference wiring with explicit VAD and optional streaming audio
     * {@link TurnDetector} owned by the caller.
     */
    public CustomHttpAgentExample(
            URI asrEndpoint,
            URI llmEndpoint,
            URI ttsEndpoint,
            String apiKey,
            Vad vad,
            TurnDetector turnDetector) {
        this.asrEndpoint = Objects.requireNonNull(asrEndpoint, "asrEndpoint");
        this.llmEndpoint = Objects.requireNonNull(llmEndpoint, "llmEndpoint");
        this.ttsEndpoint = Objects.requireNonNull(ttsEndpoint, "ttsEndpoint");
        this.apiKey = apiKey == null || apiKey.isBlank() ? null : apiKey;
        this.vad = Objects.requireNonNull(vad, "vad");
        this.turnDetector = turnDetector;
        this.httpClient = new OkHttpClient.Builder()
                .connectTimeout(Duration.ofSeconds(5))
                .readTimeout(HTTP_TIMEOUT)
                .writeTimeout(HTTP_TIMEOUT)
                .build();
    }

    public static void main(String[] args) {
        try {
            runMain();
        } catch (Throwable failure) {
            Throwable cause = unwrap(failure);
            LOGGER.error("Custom HTTP agent stopped: {}", cause.getMessage(), cause);
            System.exit(1);
        }
    }

    /**
     * Loads optional ONNX resources once around the run, then closes them even when Room
     * connection or startup fails.
     */
    private static void runMain() throws Exception {
        URI asr = URI.create(envOrDefault("ASR_ENDPOINT", "http://localhost:8091/transcribe"));
        URI llm = URI.create(envOrDefault("LLM_ENDPOINT", "http://localhost:8092/chat"));
        URI tts = URI.create(envOrDefault("TTS_ENDPOINT", "http://localhost:8093/synthesize"));
        Connection connection = resolveConnection(System.getenv());
        SileroVad vad = SileroVad.load();
        TurnDetector turnDetector = null;
        try {
            try {
                turnDetector = loadTurnDetector();
            } catch (Throwable failure) {
                LOGGER.warn(
                        "Failed to load SmartTurnDetector from {}; falling back to VAD mode",
                        SMART_TURN_MODEL_DIR_ENV,
                        unwrap(failure));
                turnDetector = null;
            }
            CustomHttpAgentExample example = new CustomHttpAgentExample(
                    asr,
                    llm,
                    tts,
                    System.getenv("HTTP_AGENT_API_KEY"),
                    vad,
                    turnDetector);
            example.runDirectRoom(connection.url(), connection.token(), connection.room());
        } finally {
            try {
                if (turnDetector instanceof AutoCloseable resource) {
                    resource.close();
                }
            } finally {
                vad.close();
            }
        }
    }

    /**
     * Resolves connection settings from the environment. A supplied {@code LIVEKIT_TOKEN} carries
     * its own room claim; otherwise {@code LIVEKIT_ROOM} (default {@code http-agent-demo}) is
     * actually used to mint a local {@code devkey}/{@code secret} token, with optional
     * {@code LIVEKIT_API_KEY}, {@code LIVEKIT_API_SECRET}, and {@code LIVEKIT_IDENTITY} overrides.
     */
    static Connection resolveConnection(Map<String, String> environment) {
        Objects.requireNonNull(environment, "environment");
        String url = requireEnv(environment, "LIVEKIT_URL");
        String configuredRoom = env(environment, "LIVEKIT_ROOM");
        String token = env(environment, "LIVEKIT_TOKEN");
        if (token != null) {
            return new Connection(url, token, configuredRoom, false);
        }
        String room = configuredRoom == null ? DEFAULT_DEV_ROOM : configuredRoom;
        String apiKey = envOrDefault(environment, "LIVEKIT_API_KEY", "devkey");
        String apiSecret = envOrDefault(environment, "LIVEKIT_API_SECRET", "secret");
        String identity = envOrDefault(environment, "LIVEKIT_IDENTITY", "java-agent");
        String devToken = DevAccessToken.generateAgent(apiKey, apiSecret, room, identity);
        return new Connection(url, devToken, room, true);
    }

    /**
     * Loads {@link SmartTurnDetector} from {@code SMART_TURN_MODEL_DIR} when configured; returns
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

    private static TurnDetector loadTurnDetector() throws IOException {
        return loadTurnDetector(System.getenv());
    }

    /**
     * Builds session options using unified {@link TurnHandlingOptions} with dynamic EMA
     * endpointing, false-interruption pause/resume recovery, and HTTP batch ASR/TTS adapters.
     */
    public SessionOptions sessionOptions() {
        return SessionOptions.builder()
                .vad(vad)
                .stt(Stt.adaptWithVad(
                        new HttpBatchStt(httpClient, asrEndpoint, apiKey), vad))
                .llm(new StreamingHttpLlm(httpClient, llmEndpoint, apiKey))
                .tts(Tts.adaptWithTokenizer(
                        new HttpBatchTts(httpClient, ttsEndpoint, apiKey)))
                .turnHandling(TurnHandlingOptions.builder()
                        .turnMode(TurnMode.AUTO)
                        .turnDetector(turnDetector)
                        .endpointing(EndpointingOptions.dynamic(
                                Duration.ofMillis(300), Duration.ofMillis(2500)))
                        .interruption(InterruptionOptions.builder()
                                .enabled(true)
                                .minDuration(Duration.ofMillis(400))
                                .minWords(0)
                                .resumeFalseInterruption(true)
                                .falseInterruptionTimeout(Duration.ofSeconds(2))
                                .backchannelBoundary(Duration.ofSeconds(1), Duration.ofSeconds(1))
                                .build())
                        .build())
                .sessionCloseTimeout(Duration.ofSeconds(5))
                .build();
    }

    /** Builds the main triage agent with lifecycle hooks and an LLM request decorator. */
    public Agent agent() {
        return buildTriageAgent(buildSpecialistAgent());
    }

    /** Builds a specialist target agent used by direct handoff recipes. */
    public static Agent buildSpecialistAgent() {
        return Agent.builder()
                .id("billing-specialist")
                .instructions("You are a concise billing specialist. Confirm the order id and "
                        + "explain the next billing step.")
                .onEnter(context -> context.session().say("Billing specialist connected."))
                .build();
    }

    /** Builds the triage agent with lifecycle hooks and an llmNode decorator. */
    public static Agent buildTriageAgent(Agent specialist) {
        Objects.requireNonNull(specialist, "specialist");
        return Agent.builder()
                .id("http-triage-agent")
                .instructions("You are a helpful voice assistant. Answer questions about orders "
                        + "and escalate billing topics through your host agent framework.")
                .onEnter(context -> {
                    LOGGER.info("Triage agent entered for session {}", context.session() != null);
                    context.session().say("Connected. How can I help with your order?");
                })
                .onUserTurnCompleted((AgentContext context, ChatContext chatContext,
                        ChatMessage userMessage) -> {
                    String text = userMessage.content().strip();
                    if (text.isEmpty()) {
                        return;
                    }
                    if (text.startsWith("/stop")) {
                        throw new StopResponseException(
                                "Reply intentionally suppressed by onUserTurnCompleted");
                    }
                    context.userdata().put("lastUserText", text);
                })
                .llmNode((Llm delegate, LlmRequest request, CancellationToken cancellationToken) -> {
                    LOGGER.debug("Decorating LLM request: {} context items",
                            request.chatContext().items().size());
                    return delegate.chat(request, cancellationToken);
                })
                .build();
    }

    /**
     * Connects a caller-owned Room, starts the session in Direct Room mode, and logs sealed
     * session events until the room or session closes.
     */
    public void runDirectRoom(String url, String token, String roomName) throws Exception {
        Objects.requireNonNull(url, "url");
        Objects.requireNonNull(token, "token");
        Room room = new Room();
        AgentSession session = null;
        Thread shutdownHook = null;
        boolean hookAdded = false;
        AtomicReference<AgentSession> sessionRef = new AtomicReference<>();
        AtomicBoolean teardownStarted = new AtomicBoolean();
        /*
         * One idempotent teardown path is shared by Ctrl+C and main's finally block. The guard
         * prevents concurrent session close, Room disconnect, native handle close, and runtime
         * shutdown when JVM termination overlaps normal stack unwinding.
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
            room.connect(url, token).get(15, TimeUnit.SECONDS);
            session = new AgentSession(sessionOptions());
            sessionRef.set(session);
            session.onEvent(CustomHttpAgentExample::logEvent);
            shutdownHook = new Thread(teardown, "custom-http-agent-shutdown");
            Runtime.getRuntime().addShutdownHook(shutdownHook);
            hookAdded = true;
            session.start(agent(), room).get(15, TimeUnit.SECONDS);
            String destination = roomName == null || roomName.isBlank()
                    ? ""
                    : " to room " + roomName;
            System.out.println("Custom HTTP agent connected" + destination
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

    private static void closeRoom(Room room) {
        try {
            room.close();
        } catch (Throwable ignored) {
            // Best-effort native handle release.
        }
    }

    private static void logEvent(SessionEvent event) {
        switch (event) {
            case SessionEvent.AgentStateChanged changed ->
                    LOGGER.info("agent state -> {}", changed.state());
            case SessionEvent.UserStateChanged changed ->
                    LOGGER.debug("user state -> {}", changed.state());
            case SessionEvent.UserInputTranscribed transcribed ->
                    LOGGER.info("transcript{}: {}",
                            transcribed.finalTranscript() ? "" : " (interim)",
                            transcribed.text());
            case SessionEvent.ConversationItemAdded added ->
                    LOGGER.debug("conversation item added: {}", added.item());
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
                    LOGGER.info("session closed");
        }
    }

    /** Reads a successful OkHttp response body while the response is still open. */
    @FunctionalInterface
    private interface ResponseReader<T> {
        T read(Response response) throws IOException;
    }

    /**
     * Executes one OkHttp call asynchronously. Cancellation cancels the call itself and completes
     * the future with cancellation so a blocked socket read cannot hold a virtual thread.
     */
    private static <T> CompletableFuture<T> executeAsync(
            OkHttpClient client,
            Request request,
            CancellationToken cancellationToken,
            ResponseReader<T> reader) {
        cancellationToken.throwIfCancelled();
        CompletableFuture<T> result = new CompletableFuture<>();
        Call call = client.newCall(request);
        CancellationToken.Registration registration = cancellationToken.onCancel(() -> {
            call.cancel();
            result.completeExceptionally(new CancellationException("HTTP request cancelled"));
        });
        call.enqueue(new Callback() {
            @Override
            public void onFailure(Call call, IOException failure) {
                registration.close();
                result.completeExceptionally(asCompletion(failure, cancellationToken));
            }

            @Override
            public void onResponse(Call call, Response response) {
                try (response) {
                    if (!response.isSuccessful()) {
                        result.completeExceptionally(
                                new IllegalStateException("HTTP " + response.code()));
                        return;
                    }
                    result.complete(reader.read(response));
                } catch (Throwable failure) {
                    result.completeExceptionally(asCompletion(failure, cancellationToken));
                } finally {
                    registration.close();
                }
            }
        });
        return result;
    }

    /** Batch HTTP ASR: raw PCM16LE request body in, plain-text transcript out. */
    private static final class HttpBatchStt implements Stt.BatchStt {
        private final OkHttpClient httpClient;
        private final URI endpoint;
        private final String apiKey;

        private HttpBatchStt(OkHttpClient httpClient, URI endpoint, String apiKey) {
            this.httpClient = httpClient;
            this.endpoint = endpoint;
            this.apiKey = apiKey;
        }

        @Override
        public CompletableFuture<SpeechData> transcribe(
                AudioFrame audio, Stt.SttOptions options, CancellationToken cancellationToken) {
            cancellationToken.throwIfCancelled();
            Objects.requireNonNull(audio, "audio");
            Objects.requireNonNull(options, "options");
            byte[] pcm16le = toPcm16Le(audio.pcm16());
            Request.Builder builder = new Request.Builder()
                    .url(endpoint.toString())
                    .header("Content-Type", "application/octet-stream")
                    .header("Accept", "text/plain")
                    .header("X-Audio-Sample-Rate", Integer.toString(audio.sampleRate()))
                    .header("X-Audio-Channels", Integer.toString(audio.numChannels()))
                    .header("X-Language", options.language());
            if (apiKey != null) {
                builder.header("Authorization", "Bearer " + apiKey);
            }
            Request request = builder
                    .post(RequestBody.create(
                            pcm16le, MediaType.get("application/octet-stream")))
                    .build();
            return executeAsync(httpClient, request, cancellationToken, response -> {
                ResponseBody body = response.body();
                String text = body == null ? "" : body.string().strip();
                return new SpeechData(text, 0.9);
            });
        }
    }

    /** Batch HTTP TTS: UTF-8 text request body in, raw PCM16LE mono audio out. */
    private static final class HttpBatchTts implements Tts.BatchTts {
        private final OkHttpClient httpClient;
        private final URI endpoint;
        private final String apiKey;

        private HttpBatchTts(OkHttpClient httpClient, URI endpoint, String apiKey) {
            this.httpClient = httpClient;
            this.endpoint = endpoint;
            this.apiKey = apiKey;
        }

        @Override
        public CompletableFuture<AudioFrame> synthesize(
                String text, Tts.TtsOptions options, CancellationToken cancellationToken) {
            cancellationToken.throwIfCancelled();
            Objects.requireNonNull(text, "text");
            Objects.requireNonNull(options, "options");
            Request.Builder builder = new Request.Builder()
                    .url(endpoint.toString())
                    .header("Content-Type", "text/plain; charset=utf-8")
                    .header("Accept", "application/octet-stream")
                    .header("X-Language", options.language())
                    .header("X-Voice", options.voice());
            if (apiKey != null) {
                builder.header("Authorization", "Bearer " + apiKey);
            }
            Request request = builder
                    .post(RequestBody.create(
                            text, MediaType.get("text/plain; charset=utf-8")))
                    .build();
            return executeAsync(httpClient, request, cancellationToken, response -> {
                ResponseBody body = response.body();
                byte[] bytes = body == null ? new byte[0] : body.bytes();
                if (bytes.length == 0) {
                    throw new IllegalStateException("TTS returned no audio");
                }
                return AudioFrame.fromPcm16(
                        fromPcm16Le(bytes), sampleRate(), numChannels());
            });
        }

        @Override
        public int sampleRate() {
            return TTS_SAMPLE_RATE;
        }

        @Override
        public int numChannels() {
            return TTS_CHANNELS;
        }
    }

    /**
     * Streaming HTTP LLM that reads Server-Sent Events where each {@code data:} payload is a text
     * delta (adapt JSON envelope decoding inside {@link #decodeDelta(String)} for your vendor).
     *
     * <p>The reader runs on a virtual thread and pushes into a bounded
     * {@link AsyncStream.Channel}; the cancellation token cancels the OkHttp {@link Call} directly
     * so barge-in unblocks an idle SSE read immediately.
     */
    private static final class StreamingHttpLlm implements Llm {
        private final OkHttpClient httpClient;
        private final URI endpoint;
        private final String apiKey;

        private StreamingHttpLlm(OkHttpClient httpClient, URI endpoint, String apiKey) {
            this.httpClient = httpClient;
            this.endpoint = endpoint;
            this.apiKey = apiKey;
        }

        @Override
        public AsyncStream<LlmChunk> chat(
                LlmRequest request, CancellationToken cancellationToken) {
            cancellationToken.throwIfCancelled();
            Objects.requireNonNull(request, "request");
            Request.Builder builder = new Request.Builder()
                    .url(endpoint.toString())
                    .header("Content-Type", "application/json; charset=utf-8")
                    .header("Accept", "text/event-stream")
                    .post(RequestBody.create(
                            requestJson(request),
                            MediaType.get("application/json; charset=utf-8")));
            if (apiKey != null) {
                builder.header("Authorization", "Bearer " + apiKey);
            }
            Request httpRequest = builder.build();
            AsyncStream.Channel<LlmChunk> channel = AsyncStream.channel(64);
            Call call = httpClient.newCall(httpRequest);
            /*
             * Cancelling the token cancels the socket call; the reader observes the IOException,
             * closes the channel, and wakes the pipeline even while the server holds SSE open.
             */
            CancellationToken.Registration registration =
                    cancellationToken.onCancel(call::cancel);
            Thread.ofVirtual().name("custom-http-llm").start(() -> {
                try {
                    if (cancellationToken.isCancelled()) {
                        channel.close();
                        return;
                    }
                    try (Response response = call.execute()) {
                        if (!response.isSuccessful()) {
                            channel.fail(new IllegalStateException(
                                    "LLM HTTP " + response.code()));
                            return;
                        }
                        ResponseBody body = response.body();
                        if (body == null) {
                            channel.complete();
                            return;
                        }
                        BufferedSource source = body.source();
                        String line;
                        while ((line = source.readUtf8Line()) != null) {
                            cancellationToken.throwIfCancelled();
                            String delta = decodeDelta(line);
                            if (!delta.isEmpty()) {
                                channel.send(LlmChunk.text(delta), cancellationToken);
                            }
                        }
                    }
                    channel.complete();
                } catch (CancellationException cancelled) {
                    channel.close();
                } catch (Throwable failure) {
                    if (cancellationToken.isCancelled()) {
                        channel.close();
                    } else {
                        channel.fail(unwrap(failure));
                    }
                } finally {
                    registration.close();
                }
            });
            return new AsyncStream<>() {
                @Override
                public Optional<LlmChunk> next() {
                    return channel.next();
                }

                @Override
                public Optional<LlmChunk> poll(Duration timeout) {
                    return channel.poll(timeout);
                }

                @Override
                public boolean isEnded() {
                    return channel.isEnded();
                }

                @Override
                public void close() {
                    registration.close();
                    call.cancel();
                    channel.close();
                }
            };
        }

        /** Decodes one SSE line; custom vendors can adapt this method to their JSON envelope. */
        private static String decodeDelta(String line) {
            String trimmed = line.strip();
            if (trimmed.isEmpty() || trimmed.startsWith(":")) {
                return "";
            }
            String data = trimmed.startsWith("data:")
                    ? trimmed.substring(5).strip()
                    : trimmed;
            if (data.isEmpty() || "[DONE]".equals(data)) {
                return "";
            }
            if (!data.startsWith("{")) {
                return data;
            }
            try {
                JsonNode node = JSON.readTree(data);
                for (String field : List.of("delta", "content", "text")) {
                    JsonNode value = node.get(field);
                    if (value != null && value.isTextual()) {
                        return value.textValue();
                    }
                }
                return "";
            } catch (JsonProcessingException failure) {
                throw new IllegalStateException("Malformed SSE JSON payload: " + data, failure);
            }
        }
    }

    /** Serializes the conversation with Jackson so control characters and quotes stay valid JSON. */
    private static String requestJson(LlmRequest request) {
        ObjectNode root = JSON.createObjectNode();
        ArrayNode messages = root.putArray("messages");
        for (ChatItem item : request.chatContext().items()) {
            if (item instanceof ChatMessage message) {
                ObjectNode node = messages.addObject();
                node.put("role", roleName(message.role()));
                node.put("content", message.content());
            } else if (item instanceof AgentHandoffItem handoff) {
                ObjectNode node = messages.addObject();
                node.put("role", "system");
                node.put("content", "handoff " + handoff.fromAgentId()
                        + " -> " + handoff.toAgentId());
            }
        }
        try {
            return JSON.writeValueAsString(root);
        } catch (JsonProcessingException failure) {
            throw new IllegalStateException("Failed to serialize LLM request", failure);
        }
    }

    private static String roleName(ChatRole role) {
        return switch (role) {
            case SYSTEM -> "system";
            case DEVELOPER -> "developer";
            case USER -> "user";
            case ASSISTANT -> "assistant";
        };
    }

    private static byte[] toPcm16Le(short[] samples) {
        ByteBuffer buffer = ByteBuffer.allocate(samples.length * 2)
                .order(ByteOrder.LITTLE_ENDIAN);
        for (short sample : samples) {
            buffer.putShort(sample);
        }
        return buffer.array();
    }

    private static short[] fromPcm16Le(byte[] bytes) {
        int sampleCount = bytes.length / 2;
        short[] samples = new short[sampleCount];
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        for (int index = 0; index < sampleCount; index++) {
            samples[index] = buffer.getShort();
        }
        return samples;
    }

    private static RuntimeException asCompletion(
            Throwable failure, CancellationToken cancellationToken) {
        Throwable cause = unwrap(failure);
        if (cause instanceof CancellationException cancelled) {
            return cancelled;
        }
        if (cancellationToken.isCancelled()) {
            return new CancellationException("HTTP request cancelled");
        }
        return cause instanceof RuntimeException runtime
                ? runtime
                : new IllegalStateException(cause);
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException
                || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private static String envOrDefault(String name, String fallback) {
        return envOrDefault(System.getenv(), name, fallback);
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

    /**
     * Resolved connection settings; {@code room} is null when a caller-supplied token is used
     * without an explicit {@code LIVEKIT_ROOM} label.
     */
    record Connection(String url, String token, String room, boolean devToken) {
    }
}
