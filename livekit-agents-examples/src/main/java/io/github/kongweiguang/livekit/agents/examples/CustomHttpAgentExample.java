/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.examples;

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
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallOutputItem;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechData;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.tools.Tool;
import io.github.kongweiguang.livekit.agents.tools.ToolArguments;
import io.github.kongweiguang.livekit.agents.tools.ToolContext;
import io.github.kongweiguang.livekit.agents.tools.ToolResult;
import io.github.kongweiguang.livekit.agents.tools.ToolSchema;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Enterprise reference example for wiring custom HTTP ASR, streaming LLM, EOU, TTS, tools,
 * lifecycle hooks, and Direct Room output around {@code livekit-agents}.
 *
 * <p>The three HTTP providers use only {@link java.net.http.HttpClient}; adapt the endpoint
 * contracts to your vendor's JSON envelope without touching the session runtime. The example keeps
 * all external calls cancellable through {@link CancellationToken#onCancel(Runnable)} so barge-in
 * and session shutdown abort in-flight requests promptly.
 */
public final class CustomHttpAgentExample {
    private static final Logger LOGGER = LoggerFactory.getLogger(CustomHttpAgentExample.class);
    private static final int TTS_SAMPLE_RATE = 24_000;
    private static final int TTS_CHANNELS = 1;
    private static final Duration HTTP_TIMEOUT = Duration.ofSeconds(30);

    private final URI asrEndpoint;
    private final URI llmEndpoint;
    private final URI ttsEndpoint;
    private final String apiKey;
    private final Vad vad;
    private final HttpClient httpClient;

    /** Creates the reference wiring using an explicit endpoint trio and optional bearer key. */
    public CustomHttpAgentExample(
            URI asrEndpoint, URI llmEndpoint, URI ttsEndpoint, String apiKey) {
        this(asrEndpoint, llmEndpoint, ttsEndpoint, apiKey, new EnergyVad());
    }

    /** Creates the reference wiring with a caller-supplied VAD (for example a production plugin). */
    public CustomHttpAgentExample(
            URI asrEndpoint, URI llmEndpoint, URI ttsEndpoint, String apiKey, Vad vad) {
        this.asrEndpoint = Objects.requireNonNull(asrEndpoint, "asrEndpoint");
        this.llmEndpoint = Objects.requireNonNull(llmEndpoint, "llmEndpoint");
        this.ttsEndpoint = Objects.requireNonNull(ttsEndpoint, "ttsEndpoint");
        this.apiKey = apiKey == null || apiKey.isBlank() ? null : apiKey;
        this.vad = Objects.requireNonNull(vad, "vad");
        this.httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .build();
    }

    public static void main(String[] args) {
        try {
            URI asr = URI.create(envOrDefault("ASR_ENDPOINT", "http://localhost:8091/transcribe"));
            URI llm = URI.create(envOrDefault("LLM_ENDPOINT", "http://localhost:8092/chat"));
            URI tts = URI.create(envOrDefault("TTS_ENDPOINT", "http://localhost:8093/synthesize"));
            String room = envOrDefault("LIVEKIT_ROOM", "http-agent-demo");
            String url = requireEnv("LIVEKIT_URL");
            String token = requireEnv("LIVEKIT_TOKEN");
            CustomHttpAgentExample example = new CustomHttpAgentExample(
                    asr, llm, tts, System.getenv("HTTP_AGENT_API_KEY"));
            example.runDirectRoom(url, token, room);
        } catch (Throwable failure) {
            Throwable cause = unwrap(failure);
            LOGGER.error("Custom HTTP agent stopped: {}", cause.getMessage(), cause);
            System.exit(1);
        }
    }

    /** Builds the EOU session options with HTTP batch ASR/TTS adapted into streaming providers. */
    public SessionOptions sessionOptions() {
        return SessionOptions.builder()
                .turnMode(TurnMode.EOU)
                .vad(vad)
                .stt(Stt.adaptWithVad(
                        new HttpBatchStt(httpClient, asrEndpoint, apiKey), vad))
                .llm(new StreamingHttpLlm(httpClient, llmEndpoint, apiKey))
                .tts(Tts.adaptWithTokenizer(
                        new HttpBatchTts(httpClient, ttsEndpoint, apiKey)))
                .turnDetector(new HeuristicTurnDetector())
                .endpointing(EndpointingOptions.fixed(
                        Duration.ofMillis(350),
                        Duration.ofSeconds(2),
                        Duration.ofMillis(600)))
                .interruption(InterruptionOptions.builder()
                        .enabled(true)
                        .minDuration(Duration.ofMillis(400))
                        .minWords(2)
                        .build())
                .maxToolSteps(6)
                .sessionCloseTimeout(Duration.ofSeconds(5))
                .build();
    }

    /** Builds the main triage agent with tools, hooks, and an LLM request decorator. */
    public Agent agent() {
        return buildTriageAgent(buildSpecialistAgent());
    }

    /** Builds a specialist target agent used by the tool-driven handoff recipe. */
    public static Agent buildSpecialistAgent() {
        return Agent.builder()
                .id("billing-specialist")
                .instructions("You are a concise billing specialist. Confirm the order id and "
                        + "explain the next billing step.")
                .onEnter(context -> context.session().say("Billing specialist connected."))
                .build();
    }

    /** Builds the triage agent with Tool calling, lifecycle hooks, and an llmNode decorator. */
    public static Agent buildTriageAgent(Agent specialist) {
        Objects.requireNonNull(specialist, "specialist");
        Tool lookupOrder = Tool.of(
                "lookupOrder",
                "Look up the shipping status for an order id",
                ToolSchema.builder()
                        .description("Order status lookup")
                        .requiredProperty("orderId", ToolSchema.string("Order identifier"))
                        .build(),
                (ToolArguments arguments, ToolContext context) -> {
                    String orderId = arguments.getString("orderId");
                    context.userdata().put("lastOrderId", orderId);
                    return ToolResult.text("Order " + orderId + " shipped from the local hub.");
                });
        Tool escalate = Tool.of(
                "escalateToSpecialist",
                "Transfer the conversation to the billing specialist agent",
                ToolSchema.builder()
                        .description("Escalate to a specialist with a short reason")
                        .requiredProperty("reason", ToolSchema.string("Escalation reason"))
                        .build(),
                (ToolArguments arguments, ToolContext context) -> {
                    String reason = arguments.getString("reason");
                    context.userdata().put("handoffReason", reason);
                    return ToolResult.handoff(
                            specialist, "Transferring to billing specialist: " + reason);
                });
        return Agent.builder()
                .id("http-triage-agent")
                .instructions("You are a helpful voice assistant. Use tools when the user asks "
                        + "about an order or requests a billing specialist.")
                .tool(lookupOrder)
                .tool(escalate)
                .onEnter(context -> {
                    LOGGER.info("Triage agent entered; tools={}",
                            context.tools().keySet());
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
                    LOGGER.debug("Decorating LLM request: {} context items, {} tools",
                            request.chatContext().items().size(), request.tools().size());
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
        Objects.requireNonNull(roomName, "roomName");
        Room room = new Room();
        AgentSession session = null;
        Thread shutdownHook = null;
        boolean hookAdded = false;
        try {
            room.connect(url, token).get(15, TimeUnit.SECONDS);
            session = new AgentSession(sessionOptions());
            AgentSession activeSession = session;
            session.onEvent(CustomHttpAgentExample::logEvent);
            shutdownHook = new Thread(() -> {
                try {
                    activeSession.close();
                    activeSession.closed().get(3, TimeUnit.SECONDS);
                } catch (Throwable ignored) {
                    // Best-effort shutdown during JVM termination.
                }
                closeRoom(room);
                LiveKitRtc.shutdown();
            }, "custom-http-agent-shutdown");
            Runtime.getRuntime().addShutdownHook(shutdownHook);
            hookAdded = true;
            session.start(agent(), room).get(15, TimeUnit.SECONDS);
            System.out.println("Custom HTTP agent connected to room " + roomName
                    + " — press Ctrl+C to stop.");
            session.closed().join();
        } finally {
            if (session != null) {
                try {
                    session.close();
                    session.closed().get(3, TimeUnit.SECONDS);
                } catch (Throwable ignored) {
                    // Best-effort cleanup after a failed run.
                }
            }
            try {
                if (room.isConnected()) {
                    room.disconnect().get(3, TimeUnit.SECONDS);
                }
            } catch (Throwable ignored) {
                // The room may already be disconnected.
            }
            closeRoom(room);
            LiveKitRtc.shutdown();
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
            case SessionEvent.FunctionToolsExecuted executed ->
                    LOGGER.info("tool executions: {}", executed.executions().size());
            case SessionEvent.ErrorOccurred error ->
                    LOGGER.warn("Session error", error.error());
            case SessionEvent.SessionClosed closed ->
                    LOGGER.info("session closed");
        }
    }

    /** Batch HTTP ASR: raw PCM16LE request body in, plain-text transcript out. */
    private static final class HttpBatchStt implements Stt.BatchStt {
        private final HttpClient httpClient;
        private final URI endpoint;
        private final String apiKey;

        private HttpBatchStt(HttpClient httpClient, URI endpoint, String apiKey) {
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
            HttpRequest.Builder builder = HttpRequest.newBuilder(endpoint)
                    .timeout(HTTP_TIMEOUT)
                    .header("Content-Type", "application/octet-stream")
                    .header("Accept", "text/plain")
                    .header("X-Audio-Sample-Rate", Integer.toString(audio.sampleRate()))
                    .header("X-Audio-Channels", Integer.toString(audio.numChannels()))
                    .header("X-Language", options.language());
            if (apiKey != null) {
                builder.header("Authorization", "Bearer " + apiKey);
            }
            CompletableFuture<HttpResponse<String>> response =
                    httpClient.sendAsync(
                            builder.POST(HttpRequest.BodyPublishers.ofByteArray(pcm16le))
                                    .build(),
                            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
            CancellationToken.Registration registration =
                    cancellationToken.onCancel(() -> response.cancel(true));
            return response.handle((httpResponse, failure) -> {
                registration.close();
                if (failure != null) {
                    throw asCompletion(failure, cancellationToken);
                }
                if (httpResponse.statusCode() < 200 || httpResponse.statusCode() >= 300) {
                    throw new CompletionException(new IllegalStateException(
                            "ASR HTTP " + httpResponse.statusCode()));
                }
                String text = httpResponse.body() == null ? "" : httpResponse.body().strip();
                return new SpeechData(text, 0.9);
            });
        }
    }

    /** Batch HTTP TTS: UTF-8 text request body in, raw PCM16LE mono audio out. */
    private static final class HttpBatchTts implements Tts.BatchTts {
        private final HttpClient httpClient;
        private final URI endpoint;
        private final String apiKey;

        private HttpBatchTts(HttpClient httpClient, URI endpoint, String apiKey) {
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
            HttpRequest.Builder builder = HttpRequest.newBuilder(endpoint)
                    .timeout(HTTP_TIMEOUT)
                    .header("Content-Type", "text/plain; charset=utf-8")
                    .header("Accept", "application/octet-stream")
                    .header("X-Language", options.language())
                    .header("X-Voice", options.voice());
            if (apiKey != null) {
                builder.header("Authorization", "Bearer " + apiKey);
            }
            CompletableFuture<HttpResponse<byte[]>> response =
                    httpClient.sendAsync(
                            builder.POST(HttpRequest.BodyPublishers.ofString(
                                    text, StandardCharsets.UTF_8)).build(),
                            HttpResponse.BodyHandlers.ofByteArray());
            CancellationToken.Registration registration =
                    cancellationToken.onCancel(() -> response.cancel(true));
            return response.handle((httpResponse, failure) -> {
                registration.close();
                if (failure != null) {
                    throw asCompletion(failure, cancellationToken);
                }
                if (httpResponse.statusCode() < 200 || httpResponse.statusCode() >= 300) {
                    throw new CompletionException(new IllegalStateException(
                            "TTS HTTP " + httpResponse.statusCode()));
                }
                byte[] body = httpResponse.body();
                if (body == null || body.length == 0) {
                    throw new CompletionException(new IllegalStateException(
                            "TTS returned no audio"));
                }
                return AudioFrame.fromPcm16(
                        fromPcm16Le(body), sampleRate(), numChannels());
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
     */
    private static final class StreamingHttpLlm implements Llm {
        private final HttpClient httpClient;
        private final URI endpoint;
        private final String apiKey;

        private StreamingHttpLlm(HttpClient httpClient, URI endpoint, String apiKey) {
            this.httpClient = httpClient;
            this.endpoint = endpoint;
            this.apiKey = apiKey;
        }

        @Override
        public AsyncStream<LlmChunk> chat(
                LlmRequest request, CancellationToken cancellationToken) {
            cancellationToken.throwIfCancelled();
            Objects.requireNonNull(request, "request");
            HttpRequest.Builder builder = HttpRequest.newBuilder(endpoint)
                    .timeout(HTTP_TIMEOUT)
                    .header("Content-Type", "application/json")
                    .header("Accept", "text/event-stream")
                    .POST(HttpRequest.BodyPublishers.ofString(
                            requestJson(request), StandardCharsets.UTF_8));
            if (apiKey != null) {
                builder.header("Authorization", "Bearer " + apiKey);
            }
            BoundedChunkStream stream = new BoundedChunkStream(cancellationToken);
            CompletableFuture<HttpResponse<Stream<String>>> responseFuture =
                    httpClient.sendAsync(
                            builder.build(), HttpResponse.BodyHandlers.ofLines());
            stream.attach(responseFuture);
            Thread.ofVirtual().name("custom-http-llm").start(() -> {
                try {
                    HttpResponse<Stream<String>> response = responseFuture.get();
                    if (response.statusCode() < 200 || response.statusCode() >= 300) {
                        stream.fail(new IllegalStateException(
                                "LLM HTTP " + response.statusCode()));
                        return;
                    }
                    try (Stream<String> lines = response.body()) {
                        lines.forEach(line -> {
                            cancellationToken.throwIfCancelled();
                            String delta = decodeDelta(line);
                            if (!delta.isEmpty()) {
                                stream.emit(LlmChunk.text(delta));
                            }
                        });
                    }
                    stream.complete();
                } catch (CancellationException cancelled) {
                    stream.close();
                } catch (Throwable failure) {
                    stream.fail(unwrap(failure));
                }
            });
            return stream;
        }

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
            if (data.startsWith("{")) {
                String delta = extractJsonStringField(data, "delta");
                if (delta == null) {
                    delta = extractJsonStringField(data, "content");
                }
                if (delta == null) {
                    delta = extractJsonStringField(data, "text");
                }
                return delta == null ? "" : delta;
            }
            return data;
        }
    }

    /** Text-only heuristic EOU detector; replace with a trained model endpoint in production. */
    public static final class HeuristicTurnDetector implements TurnDetector {
        @Override
        public double predictEndOfTurn(
                ChatContext chatContext, String language, CancellationToken cancellationToken) {
            cancellationToken.throwIfCancelled();
            String text = latestText(chatContext);
            cancellationToken.throwIfCancelled();
            if (text == null || text.isBlank()) {
                return 0.5;
            }
            String trimmed = text.strip().toLowerCase(Locale.ROOT);
            if (endsWithAny(trimmed, ",", "，", "、", " and", " but", " or", "然后", "还有", "但是")) {
                return 0.15;
            }
            if (endsWithAny(trimmed, ".", "。", "!", "！", "?", "？")) {
                return 0.95;
            }
            return trimmed.length() >= 18 ? 0.8 : 0.55;
        }

        @Override
        public boolean supportsLanguage(String language) {
            return language != null && !language.isBlank();
        }
    }

    /** Bounded single-consumer stream fed by a virtual-thread SSE reader. */
    private static final class BoundedChunkStream implements AsyncStream<LlmChunk> {
        private static final int CAPACITY = 64;

        private final CancellationToken cancellationToken;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition notEmpty = lock.newCondition();
        private final Condition notFull = lock.newCondition();
        private final Deque<LlmChunk> queue = new ArrayDeque<>(CAPACITY);
        private volatile CancellationToken.Registration registration;
        private volatile CompletableFuture<?> responseFuture;
        private Throwable failure;
        private boolean completed;
        private boolean closed;

        private BoundedChunkStream(CancellationToken cancellationToken) {
            this.cancellationToken = cancellationToken;
            this.registration = cancellationToken.onCancel(this::close);
        }

        private void attach(CompletableFuture<?> future) {
            this.responseFuture = future;
            if (closed) {
                future.cancel(true);
            }
        }

        private void emit(LlmChunk chunk) {
            lock.lock();
            try {
                while (queue.size() >= CAPACITY && !completed && !closed) {
                    try {
                        notFull.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                }
                if (closed || completed) {
                    return;
                }
                queue.addLast(chunk);
                notEmpty.signal();
            } finally {
                lock.unlock();
            }
        }

        private void complete() {
            lock.lock();
            try {
                if (!closed) {
                    completed = true;
                    notEmpty.signalAll();
                    notFull.signalAll();
                }
            } finally {
                lock.unlock();
            }
        }

        private void fail(Throwable cause) {
            lock.lock();
            try {
                if (!closed && failure == null) {
                    failure = cause;
                    completed = true;
                    notEmpty.signalAll();
                    notFull.signalAll();
                }
            } finally {
                lock.unlock();
            }
        }

        @Override
        public Optional<LlmChunk> next() {
            lock.lock();
            try {
                while (queue.isEmpty() && !completed && !closed) {
                    try {
                        notEmpty.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new CancellationException("Interrupted waiting for LLM chunk");
                    }
                }
                return drainLocked();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public Optional<LlmChunk> poll(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isNegative()) {
                throw new IllegalArgumentException("timeout must not be negative");
            }
            long remaining = timeout.toNanos();
            lock.lock();
            try {
                while (queue.isEmpty() && !completed && !closed) {
                    if (remaining <= 0) {
                        return Optional.empty();
                    }
                    try {
                        remaining = notEmpty.awaitNanos(remaining);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new CancellationException("Interrupted polling LLM chunk");
                    }
                }
                return drainLocked();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public boolean isEnded() {
            lock.lock();
            try {
                return queue.isEmpty() && (completed || closed);
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void close() {
            CompletableFuture<?> future;
            lock.lock();
            try {
                if (closed) {
                    return;
                }
                closed = true;
                queue.clear();
                notEmpty.signalAll();
                notFull.signalAll();
                future = responseFuture;
            } finally {
                lock.unlock();
            }
            CancellationToken.Registration current = registration;
            if (current != null) {
                current.close();
            }
            if (future != null) {
                future.cancel(true);
            }
        }

        private Optional<LlmChunk> drainLocked() {
            if (!queue.isEmpty()) {
                LlmChunk chunk = queue.removeFirst();
                notFull.signal();
                return Optional.of(chunk);
            }
            if (failure != null) {
                Throwable cause = failure;
                failure = null;
                throw new CompletionException(cause);
            }
            if (closed) {
                throw new CancellationException("LLM stream closed");
            }
            return Optional.empty();
        }
    }

    private static String requestJson(LlmRequest request) {
        StringBuilder json = new StringBuilder(512);
        json.append("{\"messages\":[");
        boolean first = true;
        for (ChatItem item : request.chatContext().items()) {
            if (!first) {
                json.append(',');
            }
            first = false;
            if (item instanceof ChatMessage message) {
                json.append("{\"role\":\"").append(roleName(message.role()))
                        .append("\",\"content\":\"")
                        .append(jsonEscape(message.content()))
                        .append("\"}");
            } else if (item instanceof FunctionCallItem call) {
                json.append("{\"role\":\"assistant\",\"toolCall\":{\"callId\":\"")
                        .append(jsonEscape(call.callId()))
                        .append("\",\"name\":\"").append(jsonEscape(call.name()))
                        .append("\",\"arguments\":").append(call.argumentsJson())
                        .append("}}");
            } else if (item instanceof FunctionCallOutputItem output) {
                json.append("{\"role\":\"tool\",\"callId\":\"")
                        .append(jsonEscape(output.callId()))
                        .append("\",\"isError\":").append(output.isError())
                        .append(",\"output\":\"").append(jsonEscape(output.output()))
                        .append("\"}");
            } else if (item instanceof AgentHandoffItem handoff) {
                json.append("{\"role\":\"system\",\"content\":\"handoff ")
                        .append(jsonEscape(handoff.fromAgentId())).append(" -> ")
                        .append(jsonEscape(handoff.toAgentId())).append("\"}");
            }
        }
        json.append("],\"tools\":[");
        first = true;
        for (Tool tool : request.tools()) {
            if (!first) {
                json.append(',');
            }
            first = false;
            json.append("{\"name\":\"").append(jsonEscape(tool.name()))
                    .append("\",\"description\":\"").append(jsonEscape(tool.description()))
                    .append("\",\"parameters\":").append(tool.schema().toJsonSchema())
                    .append('}');
        }
        json.append("]}");
        return json.toString();
    }

    private static String roleName(ChatRole role) {
        return switch (role) {
            case SYSTEM -> "system";
            case DEVELOPER -> "developer";
            case USER -> "user";
            case ASSISTANT -> "assistant";
        };
    }

    private static String jsonEscape(String value) {
        StringBuilder escaped = new StringBuilder(value.length() + 8);
        for (int index = 0; index < value.length(); index++) {
            char c = value.charAt(index);
            switch (c) {
                case '"' -> escaped.append("\\\"");
                case '\\' -> escaped.append("\\\\");
                case '\n' -> escaped.append("\\n");
                case '\r' -> escaped.append("\\r");
                case '\t' -> escaped.append("\\t");
                default -> escaped.append(c);
            }
        }
        return escaped.toString();
    }

    private static String extractJsonStringField(String json, String field) {
        String needle = "\"" + field + "\"";
        int index = json.indexOf(needle);
        if (index < 0) {
            return null;
        }
        int cursor = index + needle.length();
        while (cursor < json.length() && Character.isWhitespace(json.charAt(cursor))) {
            cursor++;
        }
        if (cursor >= json.length() || json.charAt(cursor) != ':') {
            return null;
        }
        cursor++;
        while (cursor < json.length() && Character.isWhitespace(json.charAt(cursor))) {
            cursor++;
        }
        if (cursor >= json.length() || json.charAt(cursor) != '"') {
            return null;
        }
        cursor++;
        StringBuilder value = new StringBuilder();
        while (cursor < json.length()) {
            char c = json.charAt(cursor++);
            if (c == '"') {
                return value.toString();
            }
            if (c == '\\' && cursor < json.length()) {
                char escaped = json.charAt(cursor++);
                switch (escaped) {
                    case 'n' -> value.append('\n');
                    case 'r' -> value.append('\r');
                    case 't' -> value.append('\t');
                    case '"' -> value.append('"');
                    case '\\' -> value.append('\\');
                    case '/' -> value.append('/');
                    default -> value.append(escaped);
                }
            } else {
                value.append(c);
            }
        }
        return null;
    }

    private static String latestText(ChatContext chatContext) {
        ChatMessage fallback = null;
        List<ChatItem> items = chatContext.items();
        for (int index = items.size() - 1; index >= 0; index--) {
            if (items.get(index) instanceof ChatMessage message) {
                if (fallback == null) {
                    fallback = message;
                }
                if (message.role() == ChatRole.USER) {
                    return message.content();
                }
            }
        }
        return fallback == null ? null : fallback.content();
    }

    private static boolean endsWithAny(String text, String... suffixes) {
        for (String suffix : suffixes) {
            if (text.endsWith(suffix)) {
                return true;
            }
        }
        return false;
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
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static String requireEnv(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must be set");
        }
        return value;
    }
}
