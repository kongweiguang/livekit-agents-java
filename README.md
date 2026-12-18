<!-- @author kongweiguang -->

# livekit-agents-java

[![Maven Central](https://img.shields.io/maven-central/v/io.github.kongweiguang/livekit-agents.svg?label=Maven%20Central)](https://central.sonatype.com/artifact/io.github.kongweiguang/livekit-agents)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
[![JDK](https://img.shields.io/badge/JDK-21%2B-blue.svg)](#requirements)
[![livekit-rtc](https://img.shields.io/badge/livekit--rtc-0.1.1-blue.svg)](https://github.com/kongweiguang/livekit-java)
[![Pipeline](https://img.shields.io/badge/Pipeline-v1.0-blue.svg)](#architecture)

**Build production voice agents in Java 21 with full-duplex barge-in, streaming tools, and multi-agent handoffs.**

`livekit-agents-java` is a **community-maintained**, vendor-neutral Java 21 framework for
streaming LiveKit voice agents. It runs the complete voice pipeline in-process on virtual threads —
no Python sidecar, no `--enable-preview`, and no provider lock-in. Business code plugs in ASR, LLM,
TTS, VAD, and EOU through small SPIs, with built-in batch adapters for HTTP vendors.

[Quickstart](#quickstart) · [Examples](#examples) · [SPI Recipes](#spi-integration-recipes) · [Tools & Handoff](#tool-calling--multi-agent-handoff) · [Wire Compatibility](#livekit-frontend-wire-compatibility) · [Runtime Invariants](#runtime--concurrency-invariants) · [Building & Testing](#building--testing)

---

## Why livekit-agents-java?

| Option | Best for |
| --- | --- |
| `livekit-rtc` alone | Realtime media, data streams and RPC building blocks without an agent runtime |
| Python / Node agents | Multi-runtime shops with a Python or Node backend process |
| **`livekit-agents-java`** | **Single-JVM Java services that need a streaming, interruptible, tool-using voice agent directly over a `livekit-rtc` Room** |

## Architecture

```mermaid
flowchart TB
    subgraph App["Application Layer (Java / Spring Boot)"]
        AgentDef["Agent (instructions, tools, hooks, node decorators)"]
        Providers["SPI providers (VAD, STT, EOU, LLM, TTS)"]
    end

    subgraph Control["Control Plane (one serial SessionLoop per session)"]
        Session["AgentSession (lifecycle, events, history)"]
        Turn["TurnController (VAD/STT/EOU endpointing + barge-in policy)"]
        Sched["SpeechScheduler (SpeechHandle priority + preemption)"]
        Tools["ToolRunner (schema validation, parallel execution, handoff)"]
    end

    subgraph Data["Data Plane (JDK 21 virtual threads + bounded streams)"]
        Engine["PipelineEngine (STT -> LLM -> sentence TTS)"]
        Output["AudioOutput owner (playhead, clear barrier)"]
        Sync["TranscriptSynchronizer (played prefix = captions = history)"]
    end

    subgraph Transport["Transport (Direct Room mode)"]
        RoomIO["RoomIO (participant binding, resampling, lk.agent.state / lk.transcription / lk.chat)"]
        RTC["livekit-rtc (Room, AudioStream, AudioSource, TextStream)"]
    end

    AgentDef --> Session
    Providers --> Engine
    Session <--> Turn
    Session <--> Sched
    Session <--> Tools
    Sched <--> Engine
    Engine --> Output
    Output <--> Sync
    Output --> RoomIO
    Sync --> RoomIO
    RoomIO <--> RTC
```

- **`SessionLoop`** — one serial control plane per session owns agent/turn/speech generations,
  `ChatContext`, active `SpeechHandle`, and state transitions. External provider I/O and user hooks
  never run on this loop.
- **`PipelineEngine`** — runs streaming LLM and sentence-level TTS workers on virtual threads with
  bounded channels; results return to the loop padded by activity/turn/speech generation fences.
- **`RoomIO`** — binds a remote participant, pumps audio input, publishes the `roomio_audio` track,
  and synchronizes LiveKit frontend wire attributes/streams.
- **Public API** lives under `io.github.kongweiguang.livekit.agents` (`model`, `voice`, `chat`,
  `tools`, `roomio`). Only `AudioFrame` crosses the model SPI boundary from `livekit-rtc`; all
  implementation details live under `.internal.*` and never appear in public signatures. Jackson is
  an internal implementation detail of `ToolSchema` / `ToolArguments` JSON handling only.

## Installation

### Maven

```xml
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>livekit-agents</artifactId>
  <version>0.1.0</version>
</dependency>

<!-- Transitive livekit-rtc native bridge: choose exactly one platform classifier. -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>livekit-rtc-natives</artifactId>
  <version>0.1.1</version>
  <scope>runtime</scope>
  <classifier>windows-x86_64</classifier>
</dependency>
```

### Gradle (Kotlin DSL)

```kotlin
dependencies {
    implementation("io.github.kongweiguang:livekit-agents:0.1.0")
    runtimeOnly("io.github.kongweiguang:livekit-rtc-natives:0.1.1:windows-x86_64")
}
```

### Gradle (Groovy DSL)

```groovy
dependencies {
    implementation 'io.github.kongweiguang:livekit-agents:0.1.0'
    runtimeOnly 'io.github.kongweiguang:livekit-rtc-natives:0.1.1:windows-x86_64'
}
```

Native classifiers match `livekit-rtc`: `windows-x86_64`, `linux-x86_64`, `linux-aarch64`,
`macos-arm64`, `macos-x86_64`. You can also point at a local library with
`-Dlivekit.ffi.path=/absolute/path/to/livekit_ffi` or `LIVEKIT_LIB_PATH`.

### Requirements

- **JDK 21+** — compiled with `--release 21`; **no `--enable-preview`** flags are required.
- **Runtime dependencies** — `livekit-rtc` 0.1.1, `slf4j-api` 2.0.16, and internal
  `jackson-core` 2.18.2. Add your own SLF4J binding (for example `logback-classic`).
- **An LLM, STT and TTS provider** per session — use your own SPI implementations, the batch HTTP
  adapters below, or the deterministic demo providers in `livekit-agents-examples`.

## Quickstart

Snippets assume `myVad`, `myBatchStt`, `myLlm`, `myBatchTts`, `url`, and `token` are already in
scope; the compiled, runnable versions live in
[`CustomHttpAgentExample.java`](livekit-agents-examples/src/main/java/io/github/kongweiguang/livekit/agents/examples/CustomHttpAgentExample.java)
and
[`EchoVoiceAgentDemo.java`](livekit-agents-examples/src/main/java/io/github/kongweiguang/livekit/agents/examples/EchoVoiceAgentDemo.java).

```java
import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.tools.Tool;
import io.github.kongweiguang.livekit.agents.tools.ToolResult;
import io.github.kongweiguang.livekit.agents.tools.ToolSchema;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.Room;
import java.time.Duration;

SessionOptions options = SessionOptions.builder()
        .turnMode(TurnMode.VAD)
        .vad(myVad)
        .stt(Stt.adaptWithVad(myBatchStt, myVad))
        .llm(myLlm)
        .tts(Tts.adaptWithTokenizer(myBatchTts))
        .endpointing(EndpointingOptions.fixed(Duration.ofMillis(500), Duration.ofSeconds(3)))
        .interruption(InterruptionOptions.builder()
                .enabled(true)
                .minDuration(Duration.ofMillis(500))
                .minWords(2)
                .build())
        .build();

Agent agent = Agent.builder()
        .instructions("You are a concise, friendly voice assistant.")
        .tool(Tool.of(
                "lookupOrder",
                "Look up an order status",
                ToolSchema.builder().requiredProperty("orderId", ToolSchema.string()).build(),
                (arguments, context) ->
                        ToolResult.text("Order " + arguments.getString("orderId") + " shipped")))
        .onEnter(ctx -> ctx.session().say("Hello! How can I help?"))
        .build();

Room room = new Room();
room.connect(url, token).join();
try (AgentSession session = new AgentSession(options)) {
    session.onEvent(event -> {
        switch (event) {
            case SessionEvent.AgentStateChanged e -> System.out.println("agent: " + e.state());
            case SessionEvent.UserStateChanged e -> System.out.println("user: " + e.state());
            case SessionEvent.UserInputTranscribed e -> System.out.println("user: " + e.text());
            case SessionEvent.ConversationItemAdded e -> System.out.println("item: " + e.item());
            case SessionEvent.SpeechCreated e -> System.out.println("speech: " + e.speech().id());
            case SessionEvent.FunctionToolsExecuted e ->
                    System.out.println("tools: " + e.executions().size());
            case SessionEvent.ErrorOccurred e -> System.err.println("error: " + e.error());
            case SessionEvent.SessionClosed e -> System.out.println("closed");
        }
    });
    session.start(agent, room).join();
    session.closed().join();
}
```

> **Close & ownership:** `AgentSession.close()` is idempotent and bounds owned-task drainage with
> `sessionCloseTimeout`. In Direct Room mode the session closes its own RoomIO audio/text resources
> but **never closes the caller-owned `Room`**. Supplied `AudioInput` / `AudioOutput` / `TextOutput`
> are owned and closed by a successfully started session. For clean process shutdown, close the
> session, disconnect/close the `Room`, then call `LiveKitRtc.shutdown()` once at application exit.

## Examples

The examples module contains runnable local demos and tests:

| Class | Purpose |
| --- | --- |
| `EchoVoiceAgentDemo` | Zero-API-key full-duplex barge-in demo using `EnergyVad`, `Stt.adaptWithVad`, streaming echo `Llm`, and tone-synthesizing `Tts.adaptWithTokenizer` |
| `CustomHttpAgentExample` | Enterprise reference wiring HTTP batch ASR/TTS adapters, streaming HTTP LLM, heuristic EOU, `ToolSchema` + `ToolResult.handoff`, hooks, `llmNode`, and Direct Room event subscriptions |
| `EnergyVad` | Lightweight pure-Java RMS energy VAD — **demo/testing only**; not suitable for noisy or speaker-echo production rooms |
| `DevAccessToken` | Pure-JDK HS256 JWT generator for local `livekit-server --dev` (`devkey` / `secret`) |

```powershell
# Requires a local or WSL livekit-server --dev on ws://localhost:7880
# and a reachable livekit-ffi native library (-Dlivekit.ffi.path or LIVEKIT_LIB_PATH).
.\mvnw.cmd -pl livekit-agents-examples exec:java -Dexec.args="--dev --room voice-demo"

# Or connect to an existing deployment with real credentials.
$env:LIVEKIT_URL = "wss://example.livekit.cloud"
$env:LIVEKIT_TOKEN = "..."
.\mvnw.cmd -pl livekit-agents-examples exec:java
```

```bash
# Local dev server
./mvnw -pl livekit-agents-examples exec:java -Dexec.args="--dev --room voice-demo"

# Existing deployment
LIVEKIT_URL=wss://example.livekit.cloud LIVEKIT_TOKEN=... \
  ./mvnw -pl livekit-agents-examples exec:java
```

| Flag / Env | Description |
| --- | --- |
| `--dev` | Mint a `devkey`/`secret` token locally (default URL `ws://localhost:7880`) |
| `--room <name>` | Room name (default: `voice-demo`) |
| `--identity <id>` | Participant identity (default: `java-agent`) |
| `--verbose` | Show diagnostic failures during shutdown/startup errors |
| `LIVEKIT_URL` + `LIVEKIT_TOKEN` | Use an existing deployment; real credentials take precedence over `--dev` |

`CustomHttpAgentExample` reads `LIVEKIT_URL`, `LIVEKIT_TOKEN`, `LIVEKIT_ROOM`, `ASR_ENDPOINT`,
`LLM_ENDPOINT`, `TTS_ENDPOINT`, and optional `HTTP_AGENT_API_KEY`. Its HTTP ASR/TTS contracts use
raw PCM16LE / UTF-8 text payloads and its SSE LLM parser treats each `data:` payload as a text delta
(adapt the parsing methods to your vendor envelope).

## SPI Integration Recipes

All providers implement small vendor-neutral interfaces under
`io.github.kongweiguang.livekit.agents.model`. Every blocking call receives a `CancellationToken`;
register abort hooks with `token.onCancel(...)` so barge-in and session close cancel HTTP requests,
WebSockets, and streams promptly.

### Streaming vs Batch ASR (`Stt`)

- **Streaming**: implement `Stt.openStream(SttOptions, CancellationToken)` returning a
  `Stt.SttStream` with `pushFrame`, `flush`, `endInput`, and `events()`. Emit
  `SpeechEvent.startOfSpeech()`, `SpeechEvent.interim(...)`, `SpeechEvent.finalTranscript(...)`,
  and `SpeechEvent.endOfSpeech()`.
- **Batch HTTP**: implement the single-method `Stt.BatchStt` and wrap it with the VAD adapter:

```java
import io.github.kongweiguang.livekit.agents.model.Stt;
import java.util.concurrent.CompletableFuture;

Stt stt = Stt.adaptWithVad(
        (audio, options, token) -> {
            // Replace with your HTTP ASR request; token.onCancel(...) aborts it on barge-in/close.
            return CompletableFuture.completedFuture(new Stt.SpeechData("hello", 0.95));
        },
        myVad);
```

The adapter forwards frames to the VAD, emits speech boundaries, combines every frame captured for
one detected utterance, transcribes that utterance as one batch call, and publishes the final
transcript. Cancellation aborts the returned future and closes the owned VAD stream.

### Streaming vs Batch TTS (`Tts`)

- **Streaming**: implement `Tts.openStream(TtsOptions, CancellationToken)` returning a
  `Tts.TtsStream` emitting `TimedText` and `SynthesizedAudio` events; declare `sampleRate()` and
  `numChannels()` matching the PCM geometry.
- **Batch HTTP**: implement `Tts.BatchTts` and wrap it with the built-in CJK/English
  `SentenceTokenizer` adapter:

```java
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.util.concurrent.CompletableFuture;

Tts tts = Tts.adaptWithTokenizer(new Tts.BatchTts() {
    @Override
    public CompletableFuture<AudioFrame> synthesize(
            String text, Tts.TtsOptions options,
            io.github.kongweiguang.livekit.agents.CancellationToken token) {
        // Replace with your HTTP TTS request returning 24 kHz mono PCM16.
        return CompletableFuture.completedFuture(
                AudioFrame.fromPcm16(new short[480], 24_000, 1));
    }

    @Override
    public int sampleRate() {
        return 24_000;
    }

    @Override
    public int numChannels() {
        return 1;
    }
});
```

### Streaming LLM (`Llm`)

Implement `Llm.chat(LlmRequest, CancellationToken)` returning an `AsyncStream<LlmChunk>`.
`LlmChunk` carries `deltaText`, streaming `toolCallDeltas` (indexed fragments with optional
`callId`/`name`/`argumentsDelta`, or `new LlmChunk(deltaText)` for text-only deltas), and optional
`Usage`. Respect `request.chatContext()`, `request.tools()`, and `request.toolChoice()`.

### EOU Turn Detector (`TurnDetector`)

`TurnMode.EOU` asks a `TurnDetector` for the probability that the current transcript is a complete
turn. It runs off-loop bounded by `EndpointingOptions.maxDelay()`, with automatic fixed-delay
fallback on timeout, invalid values, exceptions, or unsupported languages:

```java
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.CancellationToken;

TurnDetector eou = new TurnDetector() {
    @Override
    public double predictEndOfTurn(
            ChatContext chatContext, String language, CancellationToken cancellationToken) {
        cancellationToken.throwIfCancelled();
        return 0.92; // probability in [0.0, 1.0]
    }
};

SessionOptions eouOptions = SessionOptions.builder()
        .turnMode(io.github.kongweiguang.livekit.agents.voice.TurnMode.EOU)
        .turnDetector(eou)
        // Also configure vad, stt, llm, tts, and endpointing on the session or agent.
        .build();
```

### VAD (`Vad`)

Implement `Vad.openStream(CancellationToken)` returning a `Vad.VadStream`. Emit events in frame
order: `START_OF_SPEECH`, optional `INFERENCE_DONE` progress updates, and `END_OF_SPEECH` with the
accumulated utterance frames already delivered to `pushFrame`. Release any pre-roll only for
demo/offline use; production rooms with noise or echo need a noise-robust VAD plugin (and/or native
APM echo cancellation).

## Tool Calling & Multi-Agent Handoff

Tools are immutable definitions carrying a provider-neutral JSON `ToolSchema`; the runtime validates
`ToolArguments`, executes valid calls concurrently with deduplicated `callId`s, stops runaway loops
at `SessionOptions.maxToolSteps()`, and feeds structured results/errors back to the model.

```java
import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.tools.Tool;
import io.github.kongweiguang.livekit.agents.tools.ToolResult;
import io.github.kongweiguang.livekit.agents.tools.ToolSchema;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;

Agent specialist = Agent.builder()
        .id("billing-specialist")
        .instructions("Handle billing questions concisely.")
        .onEnter(ctx -> ctx.session().say("Billing specialist connected."))
        .build();

Tool escalate = Tool.of(
        "escalateToSpecialist",
        "Transfer the caller to the billing specialist",
        ToolSchema.builder()
                .description("Escalate with a short reason")
                .requiredProperty("reason", ToolSchema.string("Escalation reason"))
                .build(),
        (arguments, context) -> {
            String reason = arguments.getString("reason");
            context.userdata().put("handoffReason", reason);
            return ToolResult.handoff(specialist, "Transferring: " + reason);
        });

Agent triage = Agent.builder()
        .instructions("Triage requests and use tools when needed.")
        .tool(escalate)
        .onEnter(ctx -> ctx.session().say("How can I help with your order?"))
        .onUserTurnCompleted((ctx, chatContext, userMessage) -> {
            if (userMessage.content().strip().startsWith("/stop")) {
                throw new StopResponseException("Reply suppressed by hook");
            }
        })
        .llmNode((delegate, request, cancellationToken) -> {
            return delegate.chat(request, cancellationToken); // decorate requests/metrics here
        })
        .build();
```

- Return `ToolResult.text(...)` / `ToolResult.silent(...)` for ordinary results, `ToolResult.error(...)`
  for validation/business failures, or throw `ToolError` for model-visible error conversion.
- Return `ToolResult.handoff(nextAgent, message)` to switch agents after tool outputs are committed.
  External code can also call `session.updateAgent(nextAgent)`. Handoff runs ordered
  `onExit` → generation swap + history marker → `onEnter`, drains old speech through the output
  barrier, and fuses late tool outputs from the previous activity generation.
- `onUserTurnCompleted` runs off-loop after each committed user turn; throwing
  `StopResponseException` suppresses the reply without surfacing `ErrorOccurred`.

## LiveKit Frontend Wire Compatibility

Direct Room mode targets the official LiveKit client SDK frontends (`useVoiceAssistant`,
transcription UI, and text chat):

| Surface | Wire contract | Runtime behavior |
| --- | --- | --- |
| **Agent state** | `lk.agent.state` participant attribute | `AgentState` maps to `initializing`, `listening` (`IDLE`/`LISTENING`), `thinking`, and `speaking`; `CLOSED` stops updates. Writes are serialized; state updates require a connected room. |
| **Live transcription** | Text stream topic `lk.transcription` with `lk.segment_id`, `lk.transcription_final`, and `lk.transcribed_track_id` attributes | Assistant deltas stream through `TextStreamWriter` and close with final trailer attributes; user transcription uses whole-text snapshots. Segments rotate at committed user boundaries and track changes; barge-in truncation uses the same played prefix for captions and `ChatContext`. |
| **Chat text input** | Text stream topic `lk.chat` | Incoming text from the linked/configured participant identity is read and passed to `session.generateReply(text)`. Disable with `RoomOptions.builder().textInputEnabled(false)`. |
| **Agent audio track** | Local audio track named `roomio_audio` | Published at `RoomOptions.outputSampleRate` / `outputChannels` (default 48 kHz mono); input defaults to 48 kHz mono with 20 ms framing and optional resampling/APM noise cancellation. |

`RoomOptions` also supports explicit `participantIdentity`, `participantKinds` filtering,
`transcriptionEnabled`, `syncTranscription`, and `closeOnDisconnect(false)`.

## Runtime & Concurrency Invariants

- **Single-JVM virtual threads** — all pipeline I/O and provider streams run on owned JDK 21
  virtual threads managed by `TaskGroup`; no `--enable-preview` APIs are used.
- **Serial control plane** — `SessionLoop` owns authoritative agent/user state, `ChatContext`,
  active `SpeechHandle`, and generation counters. Async results validate activity, turn, and speech
  generations before mutating state; cancellation reduces waste, generation fencing guarantees
  correctness.
- **Output barrier** — interruption snapshots the played sample cursor **before** `clearQueue()`,
  waits a bounded time for in-flight native submissions to settle, performs a confirming secondary
  clear, then releases new speech. Transcript and history truncation use that exact same playhead
  cursor.
- **EOS draining** — `AudioStream.isEnded()` signals terminal state, not queue drainage. Consumers
  always `pollFrame`/`poll` first and only stop when the queue is empty **and** `isEnded()` is true.
- **Bounded channels & explicit cancellation** — internal channels are bounded and wake blocked
  producers/consumers on complete/fail/abort. SPI work receives `CancellationToken` with
  `onCancel(Runnable)` hooks rather than relying on thread interruption.
- **No virtual-thread monitor pinning** — all internal lock/conditions use `ReentrantLock`
  (`synchronized` monitor paths were removed from the main runtime); native `AudioSource` calls are
  isolated on a dedicated platform owner thread. `JfrVirtualThreadPinningTest` records
  `jdk.VirtualThreadPinned` at a 1 ms threshold under 16 concurrent full-cycle sessions and asserts
  zero events originate from `io.github.kongweiguang.livekit.agents.*`.
- **Close guarantees** — `AgentSession.close()`, `SpeechHandle.interrupt()`, and
  `AgentSession.interrupt()` are idempotent. Every accepted `SpeechHandle` reaches exactly one
  terminal state; a 16-session concurrent soak test verifies history/event isolation, tool
  execution, barge-in, handoff, and clean `CLOSED` teardown.
- **Deterministic offline testing** — unit tests use `FakeClock`, scripted providers, and explicit
  barriers; there is no `Thread.sleep` in unit tests.

## Building & Testing

JDK 21 and the Maven Wrapper are all that is needed for offline unit tests:

```powershell
.\mvnw.cmd clean verify
```

```bash
./mvnw clean verify
```

Offline `verify` runs all unit tests across `livekit-agents` and `livekit-agents-examples`
(including `JfrVirtualThreadPinningTest`, `MultiSessionSoakTest`, `PublicApiContainmentTest`, and
the examples tests) and builds main, sources and Javadoc JARs. Failsafe ITs (`RoomIoIT`,
`VoicePipelineIT`) skip cleanly when `-Dlivekit.url` (or `LIVEKIT_URL`) is absent.

### WSL `livekit-server --dev` E2E

Start a dev server (`livekit-server --dev` on `ws://localhost:7880`), then pass the native FFI
library and connection properties to the forked failsafe JVMs. The parent POM explicitly forwards
`livekit.ffi.path`, `livekit.url`, `livekit.apiKey`, and `livekit.apiSecret` via
`systemPropertyVariables`.

```powershell
# Terminal 1 — start the dev server (adapt distro name as needed)
wsl -d Ubuntu-22.04 -- bash -lc "livekit-server --dev --bind 0.0.0.0"

# Terminal 2 — run unit tests + live Direct Room / voice pipeline ITs
.\mvnw.cmd clean verify `
  "-Dlivekit.ffi.path=$PWD\..\livekit-java\.ffi-cache\0.18.0\windows-x86_64\livekit_ffi.dll" `
  "-Dlivekit.url=ws://localhost:7880" `
  "-Dlivekit.apiKey=devkey" `
  "-Dlivekit.apiSecret=secret"
```

```bash
./mvnw clean verify \
  -Dlivekit.ffi.path=/path/to/liblivekit_ffi.so \
  -Dlivekit.url=ws://localhost:7880 \
  -Dlivekit.apiKey=devkey \
  -Dlivekit.apiSecret=secret
```

The live ITs verify two-client Direct Room mode: `lk.agent.state` transitions, `lk.chat` input,
`lk.transcription` final trailer attributes and track attribution, and real `AudioSource` /
`AudioStream` round-trip through the voice pipeline.

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) for attribution of
LiveKit, Inc. software included through the `livekit-rtc` dependency and its prebuilt
`livekit-ffi` v0.18.0 native libraries from `livekit/rust-sdks`.
