/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.examples;

import io.agentscope.core.ReActAgent;
import io.agentscope.core.agent.RuntimeContext;
import io.agentscope.core.event.AgentEvent;
import io.agentscope.core.event.TextBlockDeltaEvent;
import io.agentscope.core.event.ToolCallStartEvent;
import io.agentscope.core.message.Msg;
import io.agentscope.core.message.MsgRole;
import io.agentscope.core.model.GenerateOptions;
import io.agentscope.core.tool.Tool;
import io.agentscope.core.tool.ToolParam;
import io.agentscope.core.tool.Toolkit;
import io.agentscope.extensions.model.openai.OpenAIChatModel;
import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.eot.smartturn.SmartTurnDetector;
import io.github.kongweiguang.livekit.agents.eot.smartturn.SmartTurnModelDownloader;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.vad.silero.SileroVad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import io.github.kongweiguang.livekit.rtc.Room;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.file.Path;
import java.time.Duration;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import okhttp3.OkHttpClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;

/**
 * Full live voice-agent demo connecting the official LiveKit React frontend
 * ({@code agent-starter-react}) to:
 *
 * <ul>
 *   <li><strong>Audio foundation</strong>: bundled Silero VAD v5 + local Smart Turn v3.2 ONNX EOT
 *   <li><strong>Speech</strong>: local {@code xiaoya} Paraformer ASR + streaming CosyVoice3 TTS
 *   <li><strong>Agent brain</strong>: real AgentScope Java 2.0.2 {@link ReActAgent} with
 *       {@link Tool}-annotated tools backed by local Magpie DeepSeek
 *       ({@code auto/deepseek-v4.1-flash})
 * </ul>
 *
 * <p>The AgentScope bridge intentionally implements plain {@link Llm} (not {@code SpeculativeLlm})
 * so tool calls never run speculatively before a user turn is formally committed. Each call passes
 * a fresh {@link RuntimeContext} session ID so {@code livekit-agents-java}'s {@link ChatContext}
 * stays the single source of truth with zero duplicate memory turns.
 */
public final class AgentScopeLiveVoiceDemo implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(AgentScopeLiveVoiceDemo.class);

    private static final String DEFAULT_LIVEKIT_URL = "ws://127.0.0.1:7880";
    private static final String DEFAULT_ROOM = "voice-demo";
    private static final String DEFAULT_IDENTITY = "java-agentscope-agent";
    private static final String DEFAULT_API_KEY = "devkey";
    private static final String DEFAULT_API_SECRET = "secret";
    private static final String DEFAULT_MAGPIE_URL = "http://127.0.0.1:3425";
    private static final String DEFAULT_MAGPIE_MODEL = "auto/deepseek-v4.1-flash";
    private static final String DEFAULT_MAGPIE_KEY = "not-required";
    private static final String DEFAULT_INSTRUCTIONS =
            "你是一个简洁、自然、友善的中文语音助手，名叫小芽。"
                    + "所有回答都会被直接朗读出来，请使用自然口语，避免 Markdown、列表符号和多余解释。"
                    + "涉及当前时间或精确数学计算时，必须优先调用对应工具。";

    private static final int BRIDGE_CHANNEL_CAPACITY = 64;
    private static final ZoneId DEFAULT_ZONE = ZoneId.of("Asia/Shanghai");
    private static final DateTimeFormatter TIME_FORMAT =
            DateTimeFormatter.ofPattern("yyyy年M月d日 EEEE HH点mm分ss秒");

    private final OkHttpClient httpClient;
    private final SileroVad vad;
    private final TurnDetector turnDetector;
    private final ReActAgent reActAgent;
    private final String speechUrl;
    private final String speechApiKey;

    /** Built-in AgentScope Java tools demonstrating real side-effect-safe tool execution. */
    public static final class AssistantTools {

        @Tool(
                name = "get_current_time",
                description = "获取当前的本地日期、星期和准确时间。")
        public String getCurrentTime() {
            String formatted = ZonedDateTime.now(DEFAULT_ZONE).format(TIME_FORMAT);
            LOGGER.info("AgentScope tool invoked: get_current_time -> {}", formatted);
            return formatted;
        }

        @Tool(
                name = "calculate",
                description = "精确计算两个数字的加、减、乘、除。")
        public String calculate(
                @ToolParam(name = "left", description = "左操作数", required = true)
                double left,
                @ToolParam(name = "operator", description = "运算符：+、-、*、/", required = true)
                String operator,
                @ToolParam(name = "right", description = "右操作数", required = true)
                double right) {
            BigDecimal a = BigDecimal.valueOf(left);
            BigDecimal b = BigDecimal.valueOf(right);
            BigDecimal result = switch (operator == null ? "" : operator.strip()) {
                case "+", "加" -> a.add(b);
                case "-", "减" -> a.subtract(b);
                case "*", "×", "x", "X", "乘" -> a.multiply(b);
                case "/", "÷", "除" -> {
                    if (b.compareTo(BigDecimal.ZERO) == 0) {
                        throw new IllegalArgumentException("除数不能为零");
                    }
                    yield a.divide(b, 6, RoundingMode.HALF_UP).stripTrailingZeros();
                }
                default -> throw new IllegalArgumentException("不支持的运算符: " + operator);
            };
            String text = result.stripTrailingZeros().toPlainString();
            LOGGER.info("AgentScope tool invoked: calculate({} {} {}) -> {}",
                    left, operator, right, text);
            return text;
        }
    }

    /** Creates the demo wired to the given environment map. */
    public AgentScopeLiveVoiceDemo(Map<String, String> env) {
        Objects.requireNonNull(env, "env");
        this.speechUrl = envOrDefault(env, "XIAOYA_SPEECH_URL", XiaoyaSpeechProviders.DEFAULT_BASE_URL);
        this.speechApiKey = envOrDefault(
                env, "XIAOYA_SPEECH_API_KEY", XiaoyaSpeechProviders.DEFAULT_API_KEY);
        this.httpClient = XiaoyaSpeechProviders.defaultHttpClient();

        SileroVad loadedVad = SileroVad.load();
        boolean initialized = false;
        try {
            this.turnDetector = loadTurnDetector(env);
            String magpieUrl = normalizeMagpieRoot(
                    envOrDefault(env, "MAGPIE_BASE_URL", DEFAULT_MAGPIE_URL));
            String magpieModel = envOrDefault(env, "MAGPIE_MODEL", DEFAULT_MAGPIE_MODEL);
            String magpieKey = envOrDefault(env, "MAGPIE_API_KEY", DEFAULT_MAGPIE_KEY);
            this.reActAgent = buildReActAgent(magpieUrl, magpieModel, magpieKey);
            this.vad = loadedVad;
            initialized = true;
            LOGGER.info("Initialized AgentScopeLiveVoiceDemo: magpie={}/v1/chat/completions "
                    + "model={} speech={} eot={}",
                    magpieUrl, magpieModel, speechUrl,
                    turnDetector == null ? "VAD-fallback" : turnDetector.getClass().getSimpleName());
        } finally {
            if (!initialized) {
                loadedVad.close();
            }
        }
    }

    /**
     * Builds the real AgentScope Java 2.0.2 {@link ReActAgent} backed by local Magpie DeepSeek.
     * Exposed package-privately for offline unit verification.
     */
    static ReActAgent buildReActAgent(String magpieRootUrl, String modelName, String apiKey) {
        GenerateOptions options = GenerateOptions.builder()
                .temperature(0.6)
                .reasoningEffort("none")
                .build();
        OpenAIChatModel model = OpenAIChatModel.builder()
                .baseUrl(magpieRootUrl)
                .endpointPath("/v1/chat/completions")
                .apiKey(apiKey)
                .modelName(modelName)
                .stream(true)
                .generateOptions(options)
                .build();
        Toolkit toolkit = new Toolkit();
        toolkit.registerTool(new AssistantTools());
        return ReActAgent.builder()
                .name("xiaoya-java")
                .sysPrompt(DEFAULT_INSTRUCTIONS)
                .model(model)
                .toolkit(toolkit)
                .maxIters(4)
                .build();
    }

    /**
     * Adapts AgentScope's {@link ReActAgent#streamEvents(List, RuntimeContext)} into a plain
     * {@link Llm} (never {@code SpeculativeLlm}) with isolated per-call {@link RuntimeContext}.
     */
    static Llm bridgeReActAgent(ReActAgent agent) {
        Objects.requireNonNull(agent, "agent");
        return Llm.of((chatContext, token) -> {
            AsyncStream.Channel<String> out = AsyncStream.channel(BRIDGE_CHANNEL_CAPACITY);
            AtomicReference<Disposable> subscriptionRef = new AtomicReference<>();
            String callSessionId = "lk-" + UUID.randomUUID();
            RuntimeContext context = RuntimeContext.builder()
                    .userId("livekit-user")
                    .sessionId(callSessionId)
                    .build();
            CancellationToken.Registration reg = token.onCancel(() -> {
                out.close();
                Disposable d = subscriptionRef.getAndSet(null);
                if (d != null) {
                    d.dispose();
                }
                Thread.ofVirtual().name("agentscope-interrupt").start(() -> {
                    try {
                        agent.interrupt(context);
                    } catch (Throwable ignored) {
                        // Best-effort cancellation of in-flight ReAct iterations.
                    }
                });
            });
            List<Msg> messages = toAgentScopeMessages(chatContext);
            Thread.ofVirtual().name("agentscope-react-stream").start(() -> {
                try {
                    if (token.isCancelled()) {
                        out.close();
                        return;
                    }
                    Disposable disposable = agent.streamEvents(messages, context).subscribe(
                            event -> onAgentEvent(event, out, token),
                            failure -> {
                                if (token.isCancelled()) {
                                    out.close();
                                } else {
                                    out.fail(failure);
                                }
                                reg.close();
                            },
                            () -> {
                                out.complete();
                                reg.close();
                            });
                    subscriptionRef.set(disposable);
                    if (token.isCancelled()) {
                        Disposable d = subscriptionRef.getAndSet(null);
                        if (d != null) {
                            d.dispose();
                        }
                        out.close();
                        reg.close();
                    }
                } catch (CancellationException cancelled) {
                    out.close();
                    reg.close();
                } catch (Throwable failure) {
                    if (token.isCancelled()) {
                        out.close();
                    } else {
                        out.fail(failure);
                    }
                    reg.close();
                }
            });
            return out;
        });
    }

    private static void onAgentEvent(
            AgentEvent event, AsyncStream.Channel<String> out, CancellationToken token) {
        if (token.isCancelled()) {
            return;
        }
        if (event instanceof ToolCallStartEvent toolStart) {
            LOGGER.info("AgentScope tool call started: {}", toolStart.getToolCallName());
            return;
        }
        if (event instanceof TextBlockDeltaEvent delta) {
            String text = delta.getDelta();
            if (text != null && !text.isEmpty()) {
                out.trySend(text);
            }
        }
    }

    static List<Msg> toAgentScopeMessages(ChatContext chatContext) {
        Objects.requireNonNull(chatContext, "chatContext");
        List<Msg> messages = new ArrayList<>();
        for (ChatItem item : chatContext.items()) {
            if (!(item instanceof ChatMessage message)) {
                continue;
            }
            if (message.role() == ChatRole.SYSTEM) {
                // ReActAgent owns its sysPrompt; skip duplicate system prefix from SpeechRun.
                continue;
            }
            MsgRole role = switch (message.role()) {
                case USER -> MsgRole.USER;
                case ASSISTANT -> MsgRole.ASSISTANT;
                case SYSTEM, DEVELOPER -> MsgRole.SYSTEM;
            };
            messages.add(Msg.builder()
                    .role(role)
                    .textContent(message.content())
                    .build());
        }
        if (messages.isEmpty()) {
            messages.add(Msg.builder().role(MsgRole.USER).textContent("你好").build());
        }
        return messages;
    }

    /**
     * Loads Smart Turn v3.2 from {@code SMART_TURN_MODEL_DIR} or the verified default user cache
     * (downloading once if absent); degrades cleanly to VAD mode on any load/network failure.
     */
    private static TurnDetector loadTurnDetector(Map<String, String> env) {
        String explicitDir = env(env, "SMART_TURN_MODEL_DIR");
        try {
            if (explicitDir != null) {
                return SmartTurnDetector.fromDirectory(Path.of(explicitDir));
            }
            return SmartTurnDetector.downloadAndLoad(
                    SmartTurnModelDownloader.defaultCacheDirectory());
        } catch (Exception failure) {
            LOGGER.warn("Smart Turn v3.2 unavailable; falling back to Silero VAD mode: {}",
                    failure.getMessage());
            return null;
        }
    }

    static String normalizeMagpieRoot(String url) {
        String trimmed = Objects.requireNonNull(url, "url").strip();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        if (trimmed.endsWith("/v1/chat/completions")) {
            return trimmed.substring(0, trimmed.length() - "/v1/chat/completions".length());
        }
        if (trimmed.endsWith("/v1")) {
            return trimmed.substring(0, trimmed.length() - "/v1".length());
        }
        return trimmed;
    }

    /** Builds the full v2 session options using shared Silero VAD + Smart Turn v3.2 + xiaoya. */
    public SessionOptions sessionOptions() {
        XiaoyaSpeechProviders.XiaoyaBatchStt batchStt =
                new XiaoyaSpeechProviders.XiaoyaBatchStt(httpClient, speechUrl, speechApiKey);
        XiaoyaSpeechProviders.XiaoyaStreamingTts tts =
                new XiaoyaSpeechProviders.XiaoyaStreamingTts(httpClient, speechUrl, speechApiKey);
        return SessionOptions.builder()
                .vad(vad)
                .stt(Stt.adaptWithVad(batchStt, vad))
                .sttOptions(new Stt.SttOptions("zh", true))
                .llm(bridgeReActAgent(reActAgent))
                .tts(tts)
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

    public Agent agent() {
        return Agent.builder()
                .instructions(DEFAULT_INSTRUCTIONS)
                .onEnter(ctx -> {
                    LOGGER.info("Agent entered room; greeting user.");
                    ctx.session().say("你好，我是小芽，已经准备好啦，请问有什么可以帮你的？");
                })
                .build();
    }

    @Override
    public void close() {
        try {
            reActAgent.close();
        } catch (Throwable ignored) {
            // Best-effort close.
        }
        vad.close();
        if (turnDetector != null) {
            try {
                turnDetector.close();
            } catch (Throwable ignored) {
                // Best-effort close.
            }
        }
        httpClient.dispatcher().executorService().shutdown();
        httpClient.connectionPool().evictAll();
    }

    public static void main(String[] args) throws Exception {
        Map<String, String> env = System.getenv();
        String url = envOrDefault(env, "LIVEKIT_URL", DEFAULT_LIVEKIT_URL);
        String roomName = envOrDefault(env, "LIVEKIT_ROOM", DEFAULT_ROOM);
        String identity = envOrDefault(env, "LIVEKIT_IDENTITY", DEFAULT_IDENTITY);
        String token = env(env, "LIVEKIT_TOKEN");
        if (token == null) {
            token = DevAccessToken.generateAgent(
                    envOrDefault(env, "LIVEKIT_API_KEY", DEFAULT_API_KEY),
                    envOrDefault(env, "LIVEKIT_API_SECRET", DEFAULT_API_SECRET),
                    roomName,
                    identity);
        }

        CountDownLatch shutdown = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(shutdown::countDown, "demo-shutdown"));

        try (AgentScopeLiveVoiceDemo demo = new AgentScopeLiveVoiceDemo(env);
                Room room = new Room();
                AgentSession session = new AgentSession(demo.sessionOptions())) {
            session.onEvent(AgentScopeLiveVoiceDemo::logEvent);
            room.connect(url, token).join();
            LOGGER.info("Connected to LiveKit room='{}' url='{}' identity='{}'",
                    roomName, url, identity);
            RoomOptions roomOptions = RoomOptions.builder()
                    .closeOnDisconnect(false)
                    .textInputEnabled(true)
                    .transcriptionEnabled(true)
                    .syncTranscription(true)
                    .outputSampleRate(XiaoyaSpeechProviders.TTS_SAMPLE_RATE)
                    .outputChannels(XiaoyaSpeechProviders.TTS_CHANNELS)
                    .build();
            session.start(demo.agent(), room, roomOptions).join();
            LOGGER.info("READY: AgentScope Java voice backend is listening in room '{}'.",
                    roomName);
            shutdown.await();
        } finally {
            LiveKitRtc.shutdown();
        }
    }

    private static void logEvent(SessionEvent event) {
        switch (event) {
            case SessionEvent.AgentStateChanged state ->
                    LOGGER.info("event=AgentStateChanged state={}", state.state());
            case SessionEvent.UserStateChanged state ->
                    LOGGER.info("event=UserStateChanged state={}", state.state());
            case SessionEvent.UserInputTranscribed t ->
                    LOGGER.info("event=UserInputTranscribed final={} lang={} text='{}'",
                            t.finalTranscript(), t.language(), t.text());
            case SessionEvent.ConversationItemAdded added ->
                    LOGGER.info("event=ConversationItemAdded item={}", added.item());
            case SessionEvent.SpeechCreated created ->
                    LOGGER.debug("event=SpeechCreated id={}", created.speech().id());
            case SessionEvent.EotPredicted eot ->
                    LOGGER.info("event=EotPredicted model={} p={} threshold={} dur={}ms",
                            eot.model(), String.format("%.3f", eot.probability()),
                            eot.threshold(), eot.inferenceDuration().toMillis());
            case SessionEvent.EotPredictionSkipped skipped ->
                    LOGGER.debug("event=EotPredictionSkipped reason={} lang={}",
                            skipped.reason(), skipped.language());
            case SessionEvent.FalseInterruptionDetected d ->
                    LOGGER.info("event=FalseInterruptionDetected gen={}", d.speechGeneration());
            case SessionEvent.FalseInterruptionResumed r ->
                    LOGGER.info("event=FalseInterruptionResumed gen={}", r.speechGeneration());
            case SessionEvent.BackchannelDetected b ->
                    LOGGER.info("event=BackchannelDetected text='{}'", b.text());
            case SessionEvent.ErrorOccurred err ->
                    LOGGER.warn("event=ErrorOccurred", err.error());
            case SessionEvent.SessionClosed closed ->
                    LOGGER.info("event=SessionClosed");
        }
    }

    private static String env(Map<String, String> env, String key) {
        String value = env.get(key);
        return value == null || value.isBlank() ? null : value.strip();
    }

    private static String envOrDefault(Map<String, String> env, String key, String fallback) {
        String value = env(env, key);
        return value == null ? fallback : value;
    }
}
