<!-- @author kongweiguang -->

# livekit-agents-java

[![CI](https://github.com/kongweiguang/livekit-agents-java/actions/workflows/ci.yml/badge.svg)](https://github.com/kongweiguang/livekit-agents-java/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.kongweiguang/livekit-agents.svg?label=Maven%20Central)](https://central.sonatype.com/artifact/io.github.kongweiguang/livekit-agents)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
[![JDK](https://img.shields.io/badge/JDK-21%2B-blue.svg)](#requirements)
[![livekit-rtc](https://img.shields.io/badge/livekit--rtc-0.1.2-blue.svg)](https://github.com/kongweiguang/livekit-java/releases/tag/v0.1.2)
[![Core Runtime Deps](https://img.shields.io/badge/Core%20runtime%20deps-2-blue.svg)](#requirements)

**A minimal, vendor-neutral Realtime Voice Workflow Runtime for Java 21.**

`livekit-agents-java` runs the realtime voice path in-process on virtual threads — no Python
sidecar, no `--enable-preview`, and no provider lock-in. ASR and TTS are small SPIs. External Agent
frameworks such as **AgentScope Java**, **Spring AI**, or **LangChain4j** keep ownership of their
model, tools, memory, and ReAct loop, and plug into the voice runtime through a one-lambda streaming
bridge: `Llm.of(...)`, `AsyncStream.channel(...)`, and streaming `session.say(AsyncStream<String>)`.

The `livekit-agents` core has **zero third-party runtime dependencies beyond `livekit-rtc` and
`slf4j-api`**. Optional companion modules add a bundled Silero VAD v5 ONNX model and a Qwen2 ONNX
end-of-turn detector when you want them.

[Quick Start](#quick-start) · [Modules](#modules) · [Examples](#examples) · [SPI Recipes](#spi-integration-recipes) · [Wire Compatibility](#livekit-frontend-wire-compatibility) · [Runtime Invariants](#runtime--concurrency-invariants) · [Building & Testing](#building--testing) · [CI & Release](#continuous-integration--release)

---

## Why livekit-agents-java?

| Option | Best for |
| --- | --- |
| `livekit-rtc` alone | Realtime media, data streams and RPC building blocks without an agent runtime |
| Python / Node agents | Multi-runtime shops with a Python or Node backend process |
| **`livekit-agents-java`** | **Single-JVM Java services that need a streaming, interruptible voice pipeline directly over a `livekit-rtc` Room, with an external Java Agent framework owning the intelligence** |

## Architecture

```mermaid
flowchart TB
    subgraph External["External Agent Framework (AgentScope Java / Spring AI / LangChain4j)"]
        AgentLogic["Tools · Memory · ReAct loop"]
        Bridge["1-lambda streaming bridge (Llm.of + AsyncStream.channel)"]
    end

    subgraph Voice["Realtime Voice Runtime (livekit-agents)"]
        Session["AgentSession + SessionLoop (lifecycle, events, history)"]
        Turn["TurnController (VAD/STT/EOU endpointing + barge-in)"]
        Pipeline["PipelineEngine (STT -> bridge LLM -> sentence TTS)"]
        Speech["SpeechScheduler + ParticipantAudioOutput FIFO actor"]
        Sync["TranscriptSynchronizer (played prefix = captions = history)"]
    end

    subgraph Providers["Provider SPIs"]
        Vad["VAD (SileroVad / custom)"]
        Stt["STT"]
        Tts["TTS"]
        Eou["TurnDetector (Heuristic / OnnxTurnDetector)"]
    end

    subgraph Transport["Transport (Direct Room mode)"]
        RoomIO["RoomIO (participant binding, resampling, lk.agent.state / lk.transcription / lk.chat)"]
        RTC["livekit-rtc (Room, AudioStream, AudioSource, TextStream)"]
    end

    AgentLogic --> Bridge
    Bridge --> Pipeline
    Providers --> Pipeline
    Session <--> Turn
    Session <--> Speech
    Pipeline --> Speech
    Speech --> Sync
    Sync --> RoomIO
    RoomIO <--> RTC
```

- **`SessionLoop`** — one serial control plane per session owns agent/user state, `ChatContext`,
  active `SpeechHandle`, and generation counters. External provider I/O and user hooks never run on
  this loop.
- **`PipelineEngine`** — one unified engine runs streaming LLM and sentence-level TTS workers on
  virtual threads with bounded channels; results return to the loop padded by activity/turn/speech
  generation fences.
- **`ParticipantAudioOutput`** — a single-threaded FIFO actor owns native audio submission, playhead
  reporting, clear barriers, and playout waits so concurrent speech cannot reorder or race output.
- **`RoomIO`** — binds a remote participant, pumps audio input, publishes the `roomio_audio` track,
  and synchronizes LiveKit frontend wire attributes/streams.
- **Public API** lives under `io.github.kongweiguang.livekit.agents` (`model`, `voice`, `chat`,
  `roomio`). Only `AudioFrame` crosses the model SPI boundary from `livekit-rtc`; implementation
  details live under `.internal.*`. Core deliberately has **no built-in tool-calling engine and no
  Jackson dependency** — tools, memory, and the ReAct loop belong to the external Agent framework.

## Modules

| Module | Maven coordinate | Purpose |
| --- | --- | --- |
| `livekit-agents` | `io.github.kongweiguang:livekit-agents:0.1.0` | Core realtime voice runtime. Runtime deps: `livekit-rtc` + `slf4j-api` only. |
| `livekit-agents-vad-silero` | `io.github.kongweiguang:livekit-agents-vad-silero:0.1.0` | Optional Silero VAD v5 ONNX plugin; bundles the 2.3 MB MIT `silero_vad.onnx` model and uses ONNX Runtime. |
| `livekit-agents-eou-onnx` | `io.github.kongweiguang:livekit-agents-eou-onnx:0.1.0` | Optional Qwen2 ONNX `OnnxTurnDetector` plus OkHttp `TurnDetectorModelDownloader` with HuggingFace mirror support. |
| `livekit-agents-examples` | local sample module (not published) | Runnable `EchoVoiceAgentDemo`, `AgentScopeBridgeExample`, `CustomHttpAgentExample`, `EnergyVad`, and `DevAccessToken`. Uses OkHttp, Jackson, Silero VAD, and ONNX EOU. |

## Installation

### Maven

```xml
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>livekit-agents</artifactId>
  <version>0.1.0</version>
</dependency>

<!-- Optional: bundled Silero VAD v5 ONNX model. -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>livekit-agents-vad-silero</artifactId>
  <version>0.1.0</version>
</dependency>

<!-- Optional: Qwen2 ONNX turn detector + OkHttp model downloader. -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>livekit-agents-eou-onnx</artifactId>
  <version>0.1.0</version>
</dependency>

<!-- Runtime native library: choose exactly one platform classifier. -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>livekit-rtc-natives</artifactId>
  <version>0.1.2</version>
  <scope>runtime</scope>
  <classifier>windows-x86_64</classifier>
</dependency>
```

### Gradle (Kotlin DSL)

```kotlin
dependencies {
    implementation("io.github.kongweiguang:livekit-agents:0.1.0")
    // Optional provider modules:
    // implementation("io.github.kongweiguang:livekit-agents-vad-silero:0.1.0")
    // implementation("io.github.kongweiguang:livekit-agents-eou-onnx:0.1.0")
    runtimeOnly("io.github.kongweiguang:livekit-rtc-natives:0.1.2:windows-x86_64")
}
```

### Gradle (Groovy DSL)

```groovy
dependencies {
    implementation 'io.github.kongweiguang:livekit-agents:0.1.0'
    // Optional provider modules:
    // implementation 'io.github.kongweiguang:livekit-agents-vad-silero:0.1.0'
    // implementation 'io.github.kongweiguang:livekit-agents-eou-onnx:0.1.0'
    runtimeOnly 'io.github.kongweiguang:livekit-rtc-natives:0.1.2:windows-x86_64'
}
```

Native classifiers match `livekit-rtc`: `windows-x86_64`, `linux-x86_64`, `linux-aarch64`,
`macos-arm64`, `macos-x86_64`. You can also point at a local library with
`-Dlivekit.ffi.path=/absolute/path/to/livekit_ffi` or `LIVEKIT_LIB_PATH`.

## Requirements

- **JDK 21+** — compiled with `--release 21`; **no `--enable-preview`** flags are required.
- **Core runtime dependencies** — only `livekit-rtc` 0.1.2 and `slf4j-api` 2.0.16. Add your own
  SLF4J binding (for example `logback-classic`). The optional Silero/EOU modules bring ONNX
  Runtime, OkHttp, and Jackson only when you add them.
- **An LLM bridge plus STT and TTS providers** per session — use your own SPI implementations, the
  batch HTTP adapters below, or the deterministic demo providers in `livekit-agents-examples`.

## Quick Start

### 1. Bridge AgentScope Java with Silero VAD

The external framework owns tools, memory, and the ReAct loop. The voice runtime only needs a
stream of text deltas. This example combines that bridge with the bundled Silero VAD and the
zero-dependency heuristic EOU detector:

```java
import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.HeuristicTurnDetector;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.vad.silero.SileroVad;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;

// Adapt this one call to AgentScope Java / Spring AI / LangChain4j.
Llm agentBridge = Llm.of((chatContext, token) -> {
    AsyncStream.Channel<String> out = AsyncStream.channel(32);
    var registration = token.onCancel(out::close);
    Thread.ofVirtual().name("agentscope-bridge").start(() -> {
        try (AsyncStream<String> tokens = myExternalAgent.stream(chatContext, token)) {
            for (String delta : tokens) {
                token.throwIfCancelled();
                out.send(delta, token);
            }
            out.complete();
        } catch (Throwable failure) {
            if (token.isCancelled()) {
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

try (SileroVad vad = SileroVad.load()) {
    SessionOptions options = SessionOptions.builder()
            .turnMode(TurnMode.EOU)
            .vad(vad)
            .stt(Stt.adaptWithVad(myBatchStt, vad))
            .llm(agentBridge)
            .tts(Tts.adaptWithTokenizer(myBatchTts))
            .turnDetector(new HeuristicTurnDetector())
            .build();

    Agent agent = Agent.builder()
            .instructions("You are a concise voice assistant.")
            .onEnter(ctx -> ctx.session().say("Ready."))
            .build();
    // AgentSession session = new AgentSession(options);
    // session.start(agent, room).join();
}
```

`myBatchStt`, `myBatchTts`, `myExternalAgent`, and `room` are application-provided. The compiled,
runnable version lives in
[`AgentScopeBridgeExample.java`](livekit-agents-examples/src/main/java/io/github/kongweiguang/livekit/agents/examples/AgentScopeBridgeExample.java).

Proactive announcements and tool progress can also stream directly into TTS, and external tools can
control voice in-JVM (`controls` is the attached `AgentScopeBridgeExample.VoiceControls`):

```java
// Stream announcement/tool-progress tokens without buffering a full response.
AsyncStream.Channel<String> progress = AsyncStream.channel(8);
session.say(progress);
progress.trySend("Checking order 42. ");
progress.complete();

// AgentScopeBridgeExample.VoiceControls exposes the same operations to external tools:
controls.say("Order 42 shipped.");   // session.say(...)
controls.say(AgentScopeBridgeExample.streamTokens(List.of("Tool ", "progress.")));
controls.interrupt();                // session.interrupt()
controls.close();                    // session.close()
```

> **Close & ownership:** `AgentSession.close()` is idempotent and bounds owned-task drainage with
> `sessionCloseTimeout`. In Direct Room mode the session closes its own RoomIO audio/text resources
> but **never closes the caller-owned `Room`**. Supplied `AudioInput` / `AudioOutput` / `TextOutput`
> are owned and closed by a successfully started session. For clean process shutdown, close the
> session, disconnect/close the `Room`, then call `LiveKitRtc.shutdown()` once at application exit.

### 2. Add Qwen2 ONNX end-of-turn detection (EOU)

`TurnMode.EOU` requires a `TurnDetector`. Keep the zero-dependency `HeuristicTurnDetector` from the
previous step, or swap in the on-device Qwen2 model. Create and start the session inside either
try-with-resources block so the detector stays open until the session closes:

```java
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.eou.onnx.ModelType;
import io.github.kongweiguang.livekit.agents.eou.onnx.OnnxTurnDetector;
import io.github.kongweiguang.livekit.agents.eou.onnx.TurnDetectorModelDownloader;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.nio.file.Path;

// In a method that throws IOException.
// Option A: model files already on disk (onnx/model_q8.onnx, tokenizer.json, languages.json).
try (OnnxTurnDetector detector =
        OnnxTurnDetector.fromDirectory(Path.of("models/turn-detector"));
     AgentSession session = new AgentSession(SessionOptions.builder()
            .turnMode(TurnMode.EOU)
            .turnDetector(detector)
            // .vad(...), .stt(...), .llm(...), .tts(...)
            .build())) {
    // session.start(agent, room).join();
}

// Option B: download once from HuggingFace (or a mirror) and load from the local cache.
TurnDetectorModelDownloader downloader = TurnDetectorModelDownloader.builder()
        .baseUrl("https://hf-mirror.com") // omit for https://huggingface.co
        .build();
Path cacheDir = TurnDetectorModelDownloader.defaultCacheDirectory(ModelType.MULTILINGUAL);
try (OnnxTurnDetector detector = OnnxTurnDetector.downloadAndLoad(
        ModelType.MULTILINGUAL, cacheDir, downloader);
     AgentSession session = new AgentSession(SessionOptions.builder()
            .turnMode(TurnMode.EOU)
            .turnDetector(detector)
            // .vad(...), .stt(...), .llm(...), .tts(...)
            .build())) {
    // session.start(agent, room).join();
}
```

`ModelType.EN` (`v1.2.2-en`) and `ModelType.MULTILINGUAL` (`v0.4.1-intl`) pin the official LiveKit
Turn Detector revisions. Downloads are atomic, skip existing files, honor cancellation, and can use
any HuggingFace-compatible mirror through `TurnDetectorModelDownloader.builder().baseUrl(...)`.

### 3. Run the examples

| Class | Purpose |
| --- | --- |
| `EchoVoiceAgentDemo` | Zero-API-key full-duplex barge-in demo using `EnergyVad`, `Stt.adaptWithVad`, a streaming echo `Llm`, and tone-synthesizing `Tts.adaptWithTokenizer` |
| `AgentScopeBridgeExample` | Clean external-Agent bridge: `Llm.of` + `AsyncStream.channel`, streaming `session.say(AsyncStream<String>)`, direct `VoiceControls`, `SileroVad.load()`, and `HeuristicTurnDetector` with a commented one-line `OnnxTurnDetector.fromDirectory(...)` swap |
| `CustomHttpAgentExample` | Enterprise reference wiring OkHttp batch ASR/TTS and SSE LLM adapters, Jackson request/response JSON, `AsyncStream.channel` streaming, immediate `Call.cancel()` on barge-in, `SileroVad`, optional `OnnxTurnDetector` via `EOU_MODEL_DIR`, hooks, and Direct Room events |
| `EnergyVad` | Lightweight pure-Java RMS energy VAD — **demo/testing only**; trailing quiet frames are excluded from `speechDuration` so they cannot trigger false barge-in |
| `DevAccessToken` | Pure-JDK HS256 JWT generator for local `livekit-server --dev` (`devkey` / `secret`) |

```powershell
# All room examples require a reachable livekit-ffi native library
# (-Dlivekit.ffi.path or LIVEKIT_LIB_PATH).
# Echo demo (default exec main class) against a local livekit-server --dev.
.\mvnw.cmd -pl livekit-agents-examples exec:java -Dexec.args="--dev --room voice-demo"

# External Agent bridge example. LIVEKIT_URL is required; LIVEKIT_TOKEN is optional
# for a local dev server (when omitted, a devkey/secret token is minted).
$env:LIVEKIT_URL = "ws://localhost:7880"
# $env:LIVEKIT_TOKEN = "..." # Uncomment for an existing deployment.
.\mvnw.cmd -pl livekit-agents-examples exec:java `
  "-Dexec.mainClass=io.github.kongweiguang.livekit.agents.examples.AgentScopeBridgeExample"

# OkHttp + Jackson custom HTTP provider example; uses the same URL and optional token.
.\mvnw.cmd -pl livekit-agents-examples exec:java `
  "-Dexec.mainClass=io.github.kongweiguang.livekit.agents.examples.CustomHttpAgentExample"
```

```bash
# All room examples require a reachable livekit-ffi native library
# (-Dlivekit.ffi.path or LIVEKIT_LIB_PATH).
# Echo demo against a local dev server
./mvnw -pl livekit-agents-examples exec:java -Dexec.args="--dev --room voice-demo"

# The bridge and custom HTTP examples require LIVEKIT_URL. LIVEKIT_TOKEN is optional
# for a local dev server (when omitted, a devkey/secret token is minted).
export LIVEKIT_URL=ws://localhost:7880
# export LIVEKIT_TOKEN=... # Uncomment for an existing deployment.

# External Agent bridge example
./mvnw -pl livekit-agents-examples exec:java \
  -Dexec.mainClass=io.github.kongweiguang.livekit.agents.examples.AgentScopeBridgeExample

# OkHttp + Jackson custom HTTP provider example
./mvnw -pl livekit-agents-examples exec:java \
  -Dexec.mainClass=io.github.kongweiguang.livekit.agents.examples.CustomHttpAgentExample
```

| Flag / Env | Description |
| --- | --- |
| `--dev` | Mint a `devkey`/`secret` token locally (default URL `ws://localhost:7880`) |
| `--room <name>` | Room name for `EchoVoiceAgentDemo` (default: `voice-demo`) |
| `--identity <id>` | Participant identity for `EchoVoiceAgentDemo` (default: `java-agent`) |
| `--verbose` | Show diagnostic failures for `EchoVoiceAgentDemo` |
| `LIVEKIT_URL` | WebSocket URL. Required by the bridge/custom HTTP examples; optional URL override for Echo `--dev`. |
| `LIVEKIT_TOKEN` | Existing-deployment token. Required by Echo unless `--dev` is used; optional for bridge/custom HTTP examples, which mint a local dev token when it is absent. Real credentials take precedence over `--dev`. |
| `LIVEKIT_ROOM` | Room used by the bridge/custom HTTP examples when minting a local dev token. When `LIVEKIT_TOKEN` is supplied, its room claim wins and this is only a display label. Echo uses `--room` instead. |
| `LIVEKIT_API_KEY` / `LIVEKIT_API_SECRET` / `LIVEKIT_IDENTITY` | Optional overrides for locally minted tokens in the bridge/custom HTTP examples (defaults `devkey` / `secret` / example identity) |
| `ASR_ENDPOINT` / `LLM_ENDPOINT` / `TTS_ENDPOINT` | `CustomHttpAgentExample` HTTP provider endpoints |
| `HTTP_AGENT_API_KEY` | Optional bearer token for `CustomHttpAgentExample` HTTP calls |
| `EOU_MODEL_DIR` | Optional local Qwen2 ONNX model directory for `CustomHttpAgentExample`; unset selects `HeuristicTurnDetector` |

`CustomHttpAgentExample` uses OkHttp for raw PCM16LE ASR, UTF-8 text TTS, and SSE LLM streaming.
Cancellation cancels the active OkHttp `Call` immediately, the SSE reader feeds the public
`AsyncStream.channel(...)`, and Jackson serializes request JSON so quotes and control characters
are escaped correctly. Its SSE parser treats each `data:` payload as a text delta; adapt
`decodeDelta` to your vendor envelope.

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

### Streaming LLM Bridge (`Llm`)

Implement `Llm.chat(LlmRequest, CancellationToken)` returning an `AsyncStream<LlmChunk>`, or adapt
an external framework with `Llm.of(...)`. `LlmChunk` carries text deltas (`text()` /
`deltaText()`) and optional `Usage`; tool calls, memory, and the ReAct loop stay in the external
Agent framework.

```java
Llm llm = Llm.of((chatContext, cancellationToken) -> {
    AsyncStream.Channel<String> out = AsyncStream.channel(32);
    // Push tokens from your framework callback/thread, then out.complete() or out.fail(...).
    return out;
});
```

The runtime consumes the stream with backpressure and closes it on barge-in or session close.
`AgentSession.say(AsyncStream<String>)` accepts the same kind of stream for proactive speech that
does not come from a user turn.

### EOU Turn Detector (`TurnDetector`)

`TurnMode.EOU` asks a `TurnDetector` for the probability that the current transcript is a complete
turn. It runs off-loop bounded by `EndpointingOptions.maxDelay()`, with automatic fixed-delay
fallback on timeout, invalid values, exceptions, or unsupported languages:

```java
import io.github.kongweiguang.livekit.agents.model.HeuristicTurnDetector;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;

TurnDetector heuristic = new HeuristicTurnDetector();
// Or: TurnDetector detector = OnnxTurnDetector.fromDirectory(Path.of("models/turn-detector"));

SessionOptions eouOptions = SessionOptions.builder()
        .turnMode(io.github.kongweiguang.livekit.agents.voice.TurnMode.EOU)
        .turnDetector(heuristic)
        // Also configure vad, stt, llm, and tts on the session or agent.
        .build();
```

### VAD (`Vad`)

Implement `Vad.openStream(CancellationToken)` returning a `Vad.VadStream`. Emit events in frame
order: `START_OF_SPEECH`, optional `INFERENCE_DONE` progress updates, and `END_OF_SPEECH` with the
accumulated utterance frames already delivered to `pushFrame`. For production rooms use
`SileroVad.load()` from `livekit-agents-vad-silero` (bundled MIT ONNX model) or another
noise-robust plugin; `EnergyVad` in the examples module is demo/testing only.

## External Agent Bridges

The runtime intentionally does not prescribe an Agent framework. A typical split is:

```text
External framework: model choice, tools, memory, ReAct loop, business policy
livekit-agents-java: RoomIO -> VAD -> STT -> EOU/barge-in -> streaming text bridge -> TTS
                     -> synchronized transcript and LiveKit frontend wire state
```

Use `AgentScopeBridgeExample.bridge(ExternalAgent)` or the inline `Llm.of(...)` pattern above.
External tools can receive `AgentScopeBridgeExample.VoiceControls` to call `session.say(...)`,
`session.say(AsyncStream<String>)`, `session.interrupt()`, or `session.close()` directly in the
same JVM. Non-tool-driven agent swaps remain available through `AgentSession.updateAgent(...)`.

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
- **Unified pipeline** — one `PipelineEngine` coordinates streaming LLM/bridge output, sentence TTS,
  and turn/input lifecycle instead of parallel engine implementations.
- **Single-threaded FIFO audio actor** — `ParticipantAudioOutput` serializes native submissions,
  clear barriers, playhead reporting, and playout waits on one owner thread.
- **Output barrier** — interruption snapshots the played sample cursor **before** `clearQueue()`,
  waits a bounded time for in-flight native submissions to settle, performs a confirming secondary
  clear, then releases new speech. Transcript and history truncation use that exact same playhead
  cursor.
- **EOS draining** — `AudioStream.isEnded()` signals terminal state, not queue drainage. Consumers
  always `pollFrame`/`poll` first and only stop when the queue is empty **and** `isEnded()` is true.
- **Bounded channels & explicit cancellation** — internal channels and the public
  `AsyncStream.channel(int)` are bounded and wake blocked producers/consumers on
  complete/fail/abort. SPI work receives `CancellationToken` with `onCancel(Runnable)` hooks rather
  than relying on thread interruption.
- **No virtual-thread monitor pinning** — internal lock/conditions use `ReentrantLock`
  (`synchronized` monitor paths were removed from the main runtime); native `AudioSource` calls are
  isolated on the FIFO owner thread. `JfrVirtualThreadPinningTest` records `jdk.VirtualThreadPinned`
  at a 1 ms threshold under 16 concurrent full-cycle sessions and asserts zero events originate
  from `io.github.kongweiguang.livekit.agents.*`.
- **Close guarantees** — `AgentSession.close()`, `SpeechHandle.interrupt()`, and
  `AgentSession.interrupt()` are idempotent. Every accepted `SpeechHandle` reaches exactly one
  terminal state; a 16-session concurrent soak test verifies history/event isolation, barge-in, and
  clean `CLOSED` teardown.
- **Deterministic offline testing** — unit tests use `FakeClock`, scripted providers, and explicit
  barriers; there is no `Thread.sleep` in unit tests.

## Building & Testing

JDK 21 and the Maven Wrapper are sufficient for unit tests; no LiveKit server or native FFI
library is required. Maven must be able to resolve `livekit-rtc` 0.1.2 and the other declared
dependencies:

```powershell
.\mvnw.cmd clean verify
```

```bash
./mvnw clean verify
```

Offline `verify` runs the full unit-test suite across all four modules (including
`JfrVirtualThreadPinningTest`, `MultiSessionSoakTest`, `PublicApiContainmentTest`, real ONNX
Runtime inference with the bundled `silero_vad.onnx`, EOU plugin tests, and the examples tests)
and builds main, sources, and Javadoc JARs. Failsafe ITs (`RoomIoIT`, `VoicePipelineIT`) skip
cleanly when `-Dlivekit.url` (or `LIVEKIT_URL`) is absent.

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

## Continuous Integration & Release

- **CI** (`.github/workflows/ci.yml`) runs `verify` on Ubuntu, Windows, and macOS with JDK 21. The
  full unit suite includes real ONNX Runtime tests with the bundled Silero model; `RoomIoIT` and
  `VoicePipelineIT` skip cleanly when `livekit.url` is not set.
- **Release** (`.github/workflows/publish.yml`) runs for `v*` tags or manual dispatch (dry-run by
  default). It verifies that the tag matches the POM version, refuses `-SNAPSHOT` versions, runs
  `verify`, deploys signed artifacts with `-Possrh`, and creates a GitHub Release. Manual publishing
  must be dispatched against the matching tag with dry-run disabled.

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) for attribution of
LiveKit, Inc. software included through the `livekit-rtc` dependency and its prebuilt
`livekit-ffi` v0.18.0 native libraries from `livekit/rust-sdks`, the bundled MIT-licensed Silero
VAD v5 ONNX model, ONNX Runtime, and the optionally downloaded LiveKit Turn Detector model.
