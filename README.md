<!-- @author kongweiguang -->

# livekit-agents-java

[![OpenJa](https://img.shields.io/badge/Community-OpenJa-06D6E8.svg)](https://github.com/open-ja)
[![CI](https://github.com/open-ja/livekit-agents-java/actions/workflows/ci.yml/badge.svg)](https://github.com/open-ja/livekit-agents-java/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.kongweiguang/livekit-agents.svg?label=Maven%20Central)](https://central.sonatype.com/artifact/io.github.kongweiguang/livekit-agents)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE)
[![JDK](https://img.shields.io/badge/JDK-21%2B-blue.svg)](#requirements)
[![livekit-rtc](https://img.shields.io/badge/livekit--rtc-0.1.2-blue.svg)](https://github.com/open-ja/livekit-java/releases/tag/v0.1.2)
[![Core Runtime Deps](https://img.shields.io/badge/Core%20runtime%20deps-2-blue.svg)](#requirements)

**A minimal, vendor-neutral Realtime Voice Workflow Runtime for Java 21.**

`livekit-agents-java` runs the realtime voice path in-process on virtual threads — no Python
sidecar, no `--enable-preview`, and no provider lock-in. ASR and TTS are small SPIs. External Agent
frameworks such as **[Ja](https://github.com/open-ja/ja)**, **AgentScope Java**,
**Spring AI**, or **LangChain4j** keep ownership of their model, tools, memory, and ReAct loop, and
plug into the voice runtime through a one-lambda streaming bridge: `Llm.of(...)`,
`AsyncStream.channel(...)`, and streaming `session.say(AsyncStream<String>)`.

The `livekit-agents` core has **zero third-party runtime dependencies beyond `livekit-rtc` and
`slf4j-api`**. Optional companion modules add a bundled **Silero VAD v5** ONNX model and a local
streaming audio end-of-turn detector backed by **Smart Turn v3** (`smart-turn-v3.2-cpu.onnx`,
8.7 MB, `BSD-2-Clause`).

[Quick Start](#quick-start) · [Modules](#modules) · [Examples](#examples) · [SPI Recipes](#spi-integration-recipes) · [Wire Compatibility](#livekit-frontend-wire-compatibility) · [Runtime Invariants](#runtime--concurrency-invariants) · [Building & Testing](#building--testing) · [CI & Release](#continuous-integration--release)

---

## Why livekit-agents-java?

| Option | Best for |
| --- | --- |
| `livekit-rtc` alone | Realtime media, data streams, and RPC building blocks without an agent runtime |
| Python / Node agents | Multi-runtime shops with a Python or Node backend process |
| **`livekit-agents-java`** | **Single-JVM Java services needing a low-latency, interruptible voice pipeline directly over a `livekit-rtc` Room, with external Java Agent frameworks owning intelligence and tools** |

## Architecture

```mermaid
flowchart TB
    subgraph External["External Agent Framework (Ja / AgentScope Java / Spring AI / LangChain4j)"]
        AgentLogic["Tools · Memory · ReAct loop"]
        Bridge["Plain Llm bridge (no SpeculativeLlm -> zero speculative side effects)"]
    end

    subgraph Input["1. Unified Input & Audio Foundation"]
        RTC["livekit-rtc (Room, AudioStream, AudioSource, TextStream)"]
        RoomIO["RoomIO (trackEpoch, ordered chat, lk.agent.state / lk.transcription / lk.chat)"]
        Ring["AudioFormatNormalizer + AudioTimeline + bounded PcmRingBuffer"]
    end

    subgraph Detect["2. Shared Detection Layer (200 ms silence speculative EOT)"]
        Vad["Shared Silero VAD v5 (250 ms default silence, sampleIndex + rawAccumulatedSilence)"]
        Stt["Streaming STT / Batch STT (exact AudioSegment slicing)"]
        Eot["Smart Turn v3 audio EOT (8.7 MB ONNX, 16 kHz / 8 s Whisper Log-Mel)"]
    end

    subgraph Control["3. Serial Control Plane (SessionLoop)"]
        Turn["TurnController (IDLE/SPEAKING/PAUSING/ENDPOINTING/COMMITTING + revision triad)"]
        Ep["Dynamic EMA Endpointing (anchored at last speech end)"]
        Int["InterruptionPolicy (resumeFalseInterruption + Backchannel suppression)"]
    end

    subgraph Output["4. Playback Consistency & Side-Effect Isolation"]
        Spec["SpeculativeLlm (opt-in, zero side effects)"]
        Sched["SpeechScheduler + ReplayableAudioBuffer + PlaybackSegment"]
        Out["ParticipantAudioOutput FIFO actor (playhead decoupled from lk.transcription)"]
    end

    RTC <--> RoomIO
    RoomIO --> Ring
    Ring --> Vad
    Ring --> Stt
    Ring --> Eot
    Vad -->|AudioSegment| Stt
    Vad --> Turn
    Stt --> Turn
    Eot --> Turn
    Turn --> Ep
    Turn --> Int
    Ep --> Spec
    AgentLogic --> Bridge
    Bridge --> Sched
    Spec --> Sched
    Int --> Sched
    Sched --> Out
    Out --> RoomIO
```

### v2 Highlights

- **Streaming audio EOT with 200 ms preemptive trigger** — when `rawAccumulatedSilence` reaches
  `200 ms`, `TurnController` launches `TurnDetector.Stream.predict()` directly from audio without
  waiting for STT final transcripts. If the user resumes speaking, `speechRevision` increments and
  the in-flight prediction is cancelled immediately.
- **Zero double-waiting** — `AudioTimeline` anchors endpointing deadlines to the exact last speech
  sample emitted by VAD instead of wall-clock arrival time. Silero VAD defaults to `250 ms`
  `minSilenceDuration`, and optional `EndpointingOptions.dynamic(minDelay, maxDelay)` adapts delay
  with a bounded EMA clamped to `[minDelay, maxDelay]`.
- **False-interruption pause & resume** — with `resumeFalseInterruption(true)`, ambiguous overlap
  pauses playout and retains unplayed PCM in `ReplayableAudioBuffer`. If silence returns before
  `falseInterruptionTimeout` (default `2 s`) or a backchannel is detected, audio and captions resume
  from the exact paused sample with zero duplication.
- **Side-effect-isolated speculative generation** — `preemptiveGeneration(true)` runs **only** for
  providers implementing `SpeculativeLlm`. External Agent bridges return plain `Llm` so tools,
  memory, and state mutations never execute before a user turn is formally committed.
- **Unified `TurnHandlingOptions`** — `SessionOptions` and `Agent` expose one authoritative entry
  point `.turnHandling(...)` covering `TurnMode` (`AUTO`, `VAD`, `STT`, `EOT`, `MANUAL`),
  `TurnDetector`, `EndpointingOptions`, `InterruptionOptions`, and speculative generation.

## Modules

| Module | Maven coordinate | Purpose |
| --- | --- | --- |
| `livekit-agents` | `io.github.kongweiguang:livekit-agents:0.1.1` | Core realtime voice runtime: unified audio timeline, explicit turn state machine, playback consistency, and vendor-neutral SPIs. Runtime deps: `livekit-rtc` + `slf4j-api` only. |
| `livekit-agents-vad-silero` | `io.github.kongweiguang:livekit-agents-vad-silero:0.1.1` | Optional Silero VAD v5 ONNX plugin; bundles the 2.3 MB MIT `silero_vad.onnx`, defaults to `250 ms` `minSilenceDuration`, exposes full `VadEvent` timing fields, and removes the redundant 60 s internal buffer copy. |
| `livekit-agents-eot-smart-turn` | `io.github.kongweiguang:livekit-agents-eot-smart-turn:0.1.1` | Optional local streaming audio EOT plugin backed by `pipecat-ai/smart-turn-v3` (`smart-turn-v3.2-cpu.onnx`, 8.7 MB, `BSD-2-Clause`, 23 languages). Includes concurrency-safe `SmartTurnModelDownloader` with pinned default size/SHA-256 verification and bounded concurrent inference (`maxConcurrentInferences`, `maxWindowSeconds` bounded `1..30`). |
| `livekit-agents-examples` | local sample module (not published) | Runnable `AgentScopeLiveVoiceDemo`, `XiaoyaSpeechProviders`, `EchoVoiceAgentDemo`, `AgentScopeBridgeExample`, `CustomHttpAgentExample`, `EnergyVad`, and `DevAccessToken`. Uses AgentScope Java 2.0.2, OkHttp, Jackson, Silero VAD, and Smart Turn v3. |

## Installation

### Maven

```xml
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>livekit-agents</artifactId>
  <version>0.1.1</version>
</dependency>

<!-- Optional: bundled Silero VAD v5 ONNX model (250 ms default silence). -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>livekit-agents-vad-silero</artifactId>
  <version>0.1.1</version>
</dependency>

<!-- Optional: local streaming audio EOT (Smart Turn v3.2 CPU ONNX, BSD-2-Clause). -->
<dependency>
  <groupId>io.github.kongweiguang</groupId>
  <artifactId>livekit-agents-eot-smart-turn</artifactId>
  <version>0.1.1</version>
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
    implementation("io.github.kongweiguang:livekit-agents:0.1.1")
    // Optional provider modules:
    // implementation("io.github.kongweiguang:livekit-agents-vad-silero:0.1.1")
    // implementation("io.github.kongweiguang:livekit-agents-eot-smart-turn:0.1.1")
    runtimeOnly("io.github.kongweiguang:livekit-rtc-natives:0.1.2:windows-x86_64")
}
```

### Gradle (Groovy DSL)

```groovy
dependencies {
    implementation 'io.github.kongweiguang:livekit-agents:0.1.1'
    // Optional provider modules:
    // implementation 'io.github.kongweiguang:livekit-agents-vad-silero:0.1.1'
    // implementation 'io.github.kongweiguang:livekit-agents-eot-smart-turn:0.1.1'
    runtimeOnly 'io.github.kongweiguang:livekit-rtc-natives:0.1.2:windows-x86_64'
}
```

Native classifiers match `livekit-rtc`: `windows-x86_64`, `linux-x86_64`, `linux-aarch64`,
`macos-arm64`, `macos-x86_64`. You can also point at a local library with
`-Dlivekit.ffi.path=/absolute/path/to/livekit_ffi` or `LIVEKIT_LIB_PATH`.

## Requirements

- **JDK 21+** — compiled with `--release 21`; **no `--enable-preview`** flags are required.
- **Core runtime dependencies** — only `livekit-rtc` 0.1.2 and `slf4j-api` 2.0.16. Add your own
  SLF4J binding (for example `logback-classic`). The optional Silero and Smart Turn modules bring
  ONNX Runtime (and OkHttp in the downloader) only when you add them.
- **An LLM bridge plus STT and TTS providers** per session — use your own SPI implementations, the
  batch HTTP adapters below, or the deterministic demo providers in `livekit-agents-examples`.

## Quick Start

### 1. Bridge AgentScope Java with unified `TurnHandlingOptions`

The external framework owns tools, memory, and the ReAct loop. Because it may trigger tool side
effects, the bridge intentionally returns a plain `Llm` (not `SpeculativeLlm`) so it never runs on
speculative pre-generation:

```java
import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.vad.silero.SileroVad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Duration;

// Plain Llm (not SpeculativeLlm): external Agent frameworks may perform tool side effects.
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

try (SileroVad vad = SileroVad.load()) { // 250 ms default minSilenceDuration
    SessionOptions options = SessionOptions.builder()
            .vad(vad)
            .stt(Stt.adaptWithVad(myBatchStt, vad)) // shared VAD pass inside InputPump
            .llm(agentBridge)
            .tts(Tts.adaptWithTokenizer(myBatchTts))
            .turnHandling(TurnHandlingOptions.builder()
                    .turnMode(TurnMode.AUTO) // uses EOT when turnDetector != null, else VAD
                    .endpointing(EndpointingOptions.dynamic(
                            Duration.ofMillis(300), Duration.ofMillis(2500)))
                    .interruption(InterruptionOptions.builder()
                            .enabled(true)
                            .minDuration(Duration.ofMillis(500))
                            .resumeFalseInterruption(true)
                            .falseInterruptionTimeout(Duration.ofSeconds(2))
                            .backchannelBoundary(Duration.ofSeconds(1), Duration.ofSeconds(1))
                            .build())
                    .build())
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
AsyncStream.Channel<String> progress = AsyncStream.channel(8);
session.say(progress);
progress.trySend("Checking order 42. ");
progress.complete();

controls.say("Order 42 shipped.");
controls.say(AgentScopeBridgeExample.streamTokens(List.of("Tool ", "progress.")));
controls.interrupt();
controls.close();
```

> **Close & ownership:** `AgentSession.close()` is idempotent and bounds owned-task drainage with
> `sessionCloseTimeout`. In Direct Room mode the session closes its own RoomIO audio/text resources
> but **never closes the caller-owned `Room`**. Supplied `AudioInput` / `AudioOutput` / `TextOutput`
> are owned and closed by a successfully started session. For clean process shutdown, close the
> session, disconnect/close the `Room`, then call `LiveKitRtc.shutdown()` once at application exit.

### 2. Add local audio EOT with Smart Turn v3 (`SmartTurnDetector`)

`SmartTurnDetector` runs `pipecat-ai/smart-turn-v3` (`smart-turn-v3.2-cpu.onnx`, **8.7 MB**,
**BSD-2-Clause**, 23 languages) directly on 16 kHz mono audio (8 s Whisper Log-Mel window). One
detector instance shares a single thread-safe ONNX session across concurrent sessions, while each
stream owns an isolated ring buffer and cancellation state.

```java
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.eot.smartturn.SmartTurnDetector;
import io.github.kongweiguang.livekit.agents.eot.smartturn.SmartTurnModelDownloader;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.nio.file.Path;
import java.time.Duration;

// Option A: load smart-turn-v3.2-cpu.onnx from a local directory.
try (SmartTurnDetector detector = SmartTurnDetector.fromDirectory(Path.of("models/smart-turn"));
     AgentSession session = new AgentSession(SessionOptions.builder()
             // .vad(SileroVad.load()), .stt(...), .llm(...), .tts(...)
             .turnHandling(TurnHandlingOptions.builder()
                     .turnMode(TurnMode.AUTO) // or TurnMode.EOT to require turnDetector
                     .turnDetector(detector)
                     .endpointing(EndpointingOptions.dynamic(
                             Duration.ofMillis(300), Duration.ofMillis(2500)))
                     .interruption(InterruptionOptions.builder()
                             .enabled(true)
                             .minDuration(Duration.ofMillis(500))
                             .resumeFalseInterruption(true)
                             .falseInterruptionTimeout(Duration.ofSeconds(2))
                             .backchannelBoundary(Duration.ofSeconds(1), Duration.ofSeconds(1))
                             .build())
                     .preemptiveGeneration(true) // activates only for SpeculativeLlm
                     .build())
             .build())) {
    // session.start(agent, room).join();
}

// Option B: load an explicit .onnx file path.
try (SmartTurnDetector detector =
        SmartTurnDetector.fromModelFile(Path.of("models/smart-turn/smart-turn-v3.2-cpu.onnx"))) {
    // ...
}

// Option C: download once (lock + atomic move + pinned default size/SHA-256 check) and load.
SmartTurnModelDownloader downloader = SmartTurnModelDownloader.builder()
        .baseUrl("https://hf-mirror.com") // omit for https://huggingface.co
        // .expectedSha256("<64-hex-sha256>") // override when pinning a custom mirror artifact
        .build();
Path cacheDir = SmartTurnModelDownloader.defaultCacheDirectory();
try (SmartTurnDetector detector = SmartTurnDetector.downloadAndLoad(cacheDir, downloader)) {
    // ...
}
```

When `TurnMode.AUTO` is selected and no `TurnDetector` is supplied (for example when
`SMART_TURN_MODEL_DIR` is unset), the runtime falls back cleanly to VAD turn detection.
`TurnMode.EOT` validates at build time that a `TurnDetector` is present.

### 3. Run the examples

| Class | Purpose |
| --- | --- |
| `EchoVoiceAgentDemo` | Zero-API-key full-duplex barge-in demo using `EnergyVad`, `Stt.adaptWithVad`, a streaming echo `Llm`, tone-synthesizing `Tts.adaptWithTokenizer`, and `TurnHandlingOptions` with `resumeFalseInterruption(true)` |
| `AgentScopeBridgeExample` | Clean external-Agent bridge: plain `Llm.of` (not `SpeculativeLlm`) + `AsyncStream.channel`, streaming `session.say(AsyncStream<String>)`, direct `VoiceControls`, `SileroVad.load()`, dynamic EMA endpointing, and optional `SmartTurnDetector` via `SMART_TURN_MODEL_DIR` |
| `CustomHttpAgentExample` | Enterprise reference wiring OkHttp batch ASR/TTS and SSE LLM adapters, Jackson request/response JSON, immediate `Call.cancel()` on barge-in, `SileroVad.load()`, optional `SmartTurnDetector` via `SMART_TURN_MODEL_DIR`, dynamic EMA endpointing, false-interruption pause/resume, hooks, and Direct Room events |
| `EnergyVad` | Lightweight pure-Java RMS energy VAD — **demo/testing only**; excludes trailing quiet frames from `speechDuration` |
| `DevAccessToken` | Pure-JDK HS256 JWT generator for local `livekit-server --dev` (`devkey` / `secret`) |

```powershell
# All room examples require a reachable livekit-ffi native library
# (-Dlivekit.ffi.path or LIVEKIT_LIB_PATH).
# Echo demo (default exec main class) against a local livekit-server --dev.
.\mvnw.cmd -pl livekit-agents-examples exec:java -Dexec.args="--dev --room voice-demo"

# External Agent bridge example. LIVEKIT_URL is required; LIVEKIT_TOKEN is optional
# for a local dev server (when omitted, a devkey/secret token is minted).
$env:LIVEKIT_URL = "ws://localhost:7880"
# $env:SMART_TURN_MODEL_DIR = "C:\models\smart-turn" # Optional local Smart Turn v3 dir.
.\mvnw.cmd -pl livekit-agents-examples exec:java `
  "-Dexec.mainClass=io.github.kongweiguang.livekit.agents.examples.AgentScopeBridgeExample"

# OkHttp + Jackson custom HTTP provider example; uses the same URL and optional env vars.
.\mvnw.cmd -pl livekit-agents-examples exec:java `
  "-Dexec.mainClass=io.github.kongweiguang.livekit.agents.examples.CustomHttpAgentExample"
```

```bash
# Echo demo against a local dev server
./mvnw -pl livekit-agents-examples exec:java -Dexec.args="--dev --room voice-demo"

export LIVEKIT_URL=ws://localhost:7880
# export SMART_TURN_MODEL_DIR=/path/to/smart-turn # Optional local Smart Turn v3 dir.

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
| `LIVEKIT_TOKEN` | Existing-deployment token. Required by Echo unless `--dev` is used; optional for bridge/custom HTTP examples, which mint a local dev token when absent. |
| `LIVEKIT_ROOM` | Room used by the bridge/custom HTTP examples when minting a local dev token (default room claim label only when `LIVEKIT_TOKEN` is supplied). |
| `LIVEKIT_API_KEY` / `LIVEKIT_API_SECRET` / `LIVEKIT_IDENTITY` | Optional overrides for locally minted tokens in the bridge/custom HTTP examples |
| `ASR_ENDPOINT` / `LLM_ENDPOINT` / `TTS_ENDPOINT` | `CustomHttpAgentExample` HTTP provider endpoints |
| `HTTP_AGENT_API_KEY` | Optional bearer token for `CustomHttpAgentExample` HTTP calls |
| `SMART_TURN_MODEL_DIR` | Optional directory containing `smart-turn-v3.2-cpu.onnx` for `CustomHttpAgentExample` and `AgentScopeBridgeExample`; when unset, `TurnMode.AUTO` falls back cleanly to VAD mode |

## SPI Integration Recipes

All providers implement small vendor-neutral interfaces under
`io.github.kongweiguang.livekit.agents.model`. Every blocking call receives a `CancellationToken`;
register abort hooks with `token.onCancel(...)` so barge-in and session close cancel HTTP requests,
WebSockets, and streams promptly.

### Streaming vs Batch ASR (`Stt`)

- **Streaming**: implement `Stt.openStream(SttOptions, CancellationToken)` returning a
  `Stt.SttStream` with `pushFrame`, `flush`, `endInput`, and `events()`.
- **Batch HTTP**: implement `Stt.BatchStt` and wrap it with `Stt.adaptWithVad(batchStt, vad)`:

```java
Stt stt = Stt.adaptWithVad(
        (audio, options, token) -> CompletableFuture.completedFuture(
                new Stt.SpeechData("hello", 0.95)),
        myVad);
```

Inside a session configured with the same VAD, `InputPump` runs **one shared VAD pass** and slices
immutable `AudioSegment` windows directly from the bounded `PcmRingBuffer`, preventing duplicate
VAD inference and cross-utterance audio bleeding.

### Streaming vs Batch TTS (`Tts`)

- **Streaming**: implement `Tts.openStream(TtsOptions, CancellationToken)` emitting `TimedText` and
  `SynthesizedAudio` events.
- **Batch HTTP**: implement `Tts.BatchTts` and wrap it with `Tts.adaptWithTokenizer(batchTts)` for
  built-in CJK/English sentence chunking.

### `Llm` vs `SpeculativeLlm` (Side-Effect Isolation)

- Implement plain `Llm` (or `Llm.of(...)`) for external Agent frameworks or any call that executes
  tools, writes memory, or triggers side effects.
- Implement `SpeculativeLlm` **only** for pure, cancellable, side-effect-free completions. When
  `TurnHandlingOptions.preemptiveGeneration(true)` is enabled, only `SpeculativeLlm` providers run
  preemptively before the user turn is formally committed; plain `Llm` providers wait until commit.

### Streaming Audio EOT (`TurnDetector`)

`TurnDetector` is a single streaming-audio SPI shared across sessions. Each session opens an
isolated `TurnDetector.Stream` that ingests 16 kHz PCM via `pushAudio(AudioFrame)`, tracks turn
boundaries (`onUserSpeechStart` / `onUserSpeechEnd`), runs cancellable predictions via
`predict(PredictionRequest, CancellationToken)` once silence reaches `eotMinSilenceDuration`
(default `200 ms`), and cancels stale predictions via `cancelPrediction(requestId)` on speech
resumption. `PredictionRequest` and `Prediction` reserve optional `ChatContext` and
`OptionalDouble backchannelProbability` fields for future multimodal or cloud implementations.

### VAD (`Vad`)

`VadStream` emits sample-indexed `VadEvent` records carrying `sampleIndex`, `timestamp`,
`probability`, `speaking`, `speechDuration`, `silenceDuration`, `rawAccumulatedSpeech`,
`rawAccumulatedSilence`, and `inferenceDuration`. `Vad.Capabilities(streaming,
inferenceDoneEvents, rawSilenceTracking)` explicitly advertises raw silence tracking so the runtime
never confuses unsupported fields with `0 ms` silence. For production rooms use `SileroVad.load()`
(default `250 ms` `minSilenceDuration`).

## LiveKit Frontend Wire Compatibility

Direct Room mode targets the official LiveKit client SDK frontends (`useVoiceAssistant`,
transcription UI, and text chat):

| Surface | Wire contract | Runtime behavior |
| --- | --- | --- |
| **Agent state** | `lk.agent.state` participant attribute | `AgentState` maps to `initializing`, `listening` (`IDLE`/`LISTENING`), `thinking`, and `speaking`; `CLOSED` stops updates. |
| **Live transcription** | Text stream topic `lk.transcription` with `lk.segment_id`, `lk.transcription_final`, and `lk.transcribed_track_id` | Assistant deltas stream and close with final trailer attributes; playback playhead ledger is always enabled independently of `syncTranscription` so barge-in truncation stays accurate even when captions are disabled. |
| **Chat text input** | Text stream topic `lk.chat` | Incoming messages are sequence-ordered per participant with `participantEpoch` verification and passed to `session.generateReply(text)`. Disable with `RoomOptions.builder().textInputEnabled(false)`. |
| **Agent audio track** | Local audio track named `roomio_audio` | Published at `RoomOptions.outputSampleRate` / `outputChannels` (default 48 kHz mono); input tracks carry `trackEpoch` fencing across hot swaps. |

## Runtime & Concurrency Invariants

- **Single-JVM virtual threads** — pipeline I/O and provider streams run on owned JDK 21 virtual
  threads managed by `TaskGroup`; no `--enable-preview` flags are required.
- **Serial control plane (`SessionLoop`)** — owns authoritative state, `ChatContext`, active
  `SpeechHandle`, and monotonically advancing lifecycle generations (never rolled back on handoff
  failure).
- **Explicit turn state machine** — `IDLE -> SPEAKING -> PAUSING -> ENDPOINTING -> COMMITTING -> IDLE`
  with `(turnId, speechRevision, transcriptRevision)` fencing and segment `audioEndSample`
  attribution so delayed finals from earlier utterances do not append to or finalize a newer speech
  revision. Each `turnId` commits at most once under normal event flows, and the first accepted
  event's detected language is retained across turn initialization.
- **Per-run playback cursors & generation fencing** — `ParticipantAudioOutput` tracks a global
  monotonic sample cursor while each `SpeechRun` uses an isolated `PlaybackSegment(startSample)`
  and monotonic segment generation token. Custom `AudioOutput` implementations are wrapped by a
  lock-serialized runtime generation gate so revoked TTS workers cannot submit post-clear frames.
- **Three-stage speech finalization** — `SpeechScheduler` releases a run only after provider work,
  output barrier, and `ChatContext` commit all complete, and unconditionally disposes unclaimed
  request streams if cancelled before execution begins. Caption initialization runs asynchronously
  and synchronized/unsynchronized caption I/O route through bounded `TranscriptOutputTail` isolation
  so hanging, cancelled, or throwing captions never block TTS startup or swallow committed history.
  `RoomOptions.syncTranscription` controls caption pacing independently of playhead-accurate
  barge-in truncation, and `InterruptionOptions.backchannelBoundaryEnd()` suppresses late-turn
  backchannels using remaining queued output duration.
- **Epoch-reconciled recoverable output** — control commands (`clear`/`abort`/`close`) bypass
  subscriber blocking; native `captureFrame` timeouts trigger output recovery tagged with the
  output-source epoch so `SpeechScheduler` ignores stale barrier failures from an already-recovered
  epoch regardless of callback order. Unrecoverable failures emit `ErrorOccurred` and close the
  session cleanly.
- **Dedicated EOT actor, canonical sample clock & ordered VAD delivery** — streaming EOT runs on a
  dedicated single virtual-thread actor that preserves FIFO ordering across queued PCM audio and
  speech/predict commands while keeping cancellation/close out-of-band with asynchronous off-loop
  provider-token revocation. VAD boundary coordinates normalize to canonical 16 kHz session sample
  origins (including shared-VAD handoffs and 8 kHz detectors) with discontinuity-aware wall-clock
  anchoring, and VAD progress coalescing seals trailing progress batches before speech boundaries to
  preserve causal order.
- **Lifecycle-fenced hooks & reentrancy** — failed-enter handoff rollbacks invalidate the failed
  agent's queued hooks before restoring the previous agent, and reentrant `generateReply(...)`
  calls inside `onUserTurnCompleted` commit and schedule directly without recursively re-invoking
  the hook.
- **No virtual-thread monitor pinning (core offline harness)** — internal locks use `ReentrantLock`
  rather than `synchronized`, verified for core offline flows by `JfrVirtualThreadPinningTest`
  (native FFI libraries and external third-party providers are outside offline JFR test scope).
- **Deterministic offline testing** — unit tests use `FakeClock`, scripted providers, and explicit
  barriers rather than timing-dependent sleeps.

## Building & Testing

JDK 21 and the Maven Wrapper are sufficient for offline verification; no LiveKit server or native
FFI library is required:

```powershell
.\mvnw.cmd clean verify
```

```bash
./mvnw clean verify
```

Offline `verify` compiles, runs unit tests across all four modules (`livekit-agents`,
`livekit-agents-vad-silero`, `livekit-agents-eot-smart-turn`, and `livekit-agents-examples`), and
builds main, sources, and Javadoc JARs. Failsafe ITs (`RoomIoIT`, `VoicePipelineIT`) skip cleanly
when `-Dlivekit.url` (or `LIVEKIT_URL`) is absent.

### WSL `livekit-server --dev` E2E

```powershell
# Terminal 1 — start the dev server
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

## Continuous Integration & Release

- **CI** (`.github/workflows/ci.yml`) runs `verify` on Ubuntu, Windows, and macOS with JDK 21.
  Live ITs skip cleanly when `livekit.url` is not set.
- **Release** (`.github/workflows/publish.yml`) runs for `v*` tags or manual dispatch (dry-run by
  default), verifies tag/POM alignment, rejects `-SNAPSHOT`, deploys signed artifacts with `-Possrh`,
  and creates a GitHub Release.

## Related Projects

- **[OpenJa（「驾」）](https://github.com/open-ja)** — Pure Java 21 AI Agent & Realtime Voice open-source community.
- **[ja](https://github.com/open-ja/ja)** ([Docs](https://open-ja.github.io/ja-docs/)) — Minimal, pure Java 21 backend AI Agent framework (dual-loop runtime, tree sessions, HITL approvals, structured outputs, MCP & Skills) that pairs naturally with `livekit-agents-java` over the `Llm.of(...)` streaming bridge.
- **[livekit-java](https://github.com/open-ja/livekit-java)** — Underlying JDK 21 LiveKit Realtime SDK (`livekit-rtc`) built directly on official Rust `livekit-ffi` via JNA.

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) for attribution of
LiveKit, Inc. software (`livekit-rtc` and `livekit-ffi` v0.18.0), the bundled MIT-licensed Silero
VAD v5 ONNX model, ONNX Runtime (MIT), and Smart Turn v3 (`pipecat-ai/smart-turn-v3`,
`smart-turn-v3.2-cpu.onnx`, `BSD-2-Clause`).
