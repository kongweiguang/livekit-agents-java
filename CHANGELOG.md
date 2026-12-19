<!-- @author kongweiguang -->

# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.1] - 2026-12-19

This release modernizes `livekit-agents-java` to a streaming audio end-of-turn (EOT) architecture
powered locally by **Smart Turn v3.2**, hardens playback and turn-control concurrency invariants,
and adds a verified live end-to-end demo integrating **AgentScope Java 2.0.2**, local ASR/TTS, and
the official LiveKit React frontend (`agent-starter-react`).

### Breaking Changes & Architecture

- **Removed deprecated text-based EOU module** — dropped `livekit-agents-eou-onnx`,
  `HeuristicTurnDetector`, and `OnnxTurnDetector` in favor of audio-native streaming EOT.
- **Added `livekit-agents-eot-smart-turn`** — local streaming audio EOT plugin backed by
  `pipecat-ai/smart-turn-v3` (`smart-turn-v3.2-cpu.onnx`, 8.7 MB, `BSD-2-Clause`, 23 languages),
  with a Whisper Log-Mel feature extractor, concurrency-safe `SmartTurnModelDownloader` (pinned
  size and SHA-256 verification), and bounded concurrent ONNX inference.
- **Unified `TurnHandlingOptions` & `TurnMode.AUTO`** — consolidates `TurnMode`, `TurnDetector`,
  `EndpointingOptions`, `InterruptionOptions`, and speculative generation into one authoritative
  configuration surface on `SessionOptions` and `Agent`.

### Core Runtime

- **Unified audio timeline & single-pass VAD** — introduced `AudioTimeline`, `PcmRingBuffer`, and
  `AudioFormatNormalizer`; `Stt.adaptWithVad(BatchStt, Vad)` shares one Silero VAD pass inside
  `InputPump`.
- **Dynamic endpointing & interruption control** — added EMA-based `DynamicEndpointing`,
  non-destructive false-interruption pause/resume via `ReplayableAudioBuffer`, backchannel
  boundary handling, and opt-in `SpeculativeLlm` preemptive generation (external Agent bridges stay
  plain `Llm` to avoid speculative tool side effects).
- **Monotonic generation fencing** — tightened `SpeechScheduler`, `SpeechRun`, handoff VAD backlog,
  `ReplayableAudioBuffer` prefix trimming, recovery epochs, and shared `TranscriptOutputTail`
  across three adversarial audit passes.

### Root-Cause Fixes

- **Serialized native `AudioSource` captures** — `ParticipantAudioOutput` now gates native
  `captureFrame` submission through an owner-confined `nativeQueue` and non-recursive
  `pumpAndDrain()` loop, keeping at most one frame in flight across sliced bursts, pre-subscription
  drains, and pause/resume replays. Eliminates `RtcError::InvalidState - failed to capture frame`.
- **No synthetic speech/transcript echo for typed chat** — added `TurnController.onTextInput(String)`
  and `openTurn(Instant, boolean)` and routed `PipelineEngine.onUserTextInput` through it so
  `lk.chat` / `generateReply(text)` never emit fake `UserState.SPEAKING` or duplicate
  `lk.transcription` bubbles on LiveKit React frontends.
- **Awaited interrupted caption flushes** — `SpeechRun.awaitCaptionOutput()` now awaits bounded
  `TranscriptSynchronizer.awaitOutput()` whenever an interrupted segment finalized non-empty
  committed text, preventing replacement runs from resetting an in-flight terminal caption flush.
- **Lossless `InputPump` handoff fencing** — `InputPump.beginSwap()` synchronously cancels the
  superseded attempt on the session loop, stashes any frame popped mid-cancellation into
  `stashedFrame`, pushes to `SharedVadStream` before timeline publication, and uses
  lock-consistent `AsyncChannel.size()` for `BranchQueue`.

### Examples

- **`AgentScopeLiveVoiceDemo` & `XiaoyaSpeechProviders`** — runnable full-stack voice demo wiring
  `SileroVad`, `SmartTurnDetector`, streaming `XiaoyaStreamingTts` (24 kHz PCM16), `XiaoyaBatchStt`,
  and real AgentScope Java 2.0.2 `ReActAgent` tools (`get_current_time`, `calculate`) against an
  OpenAI-compatible DeepSeek endpoint and `agent-starter-react`.
- **`DevAccessToken.generateAgent(...)`** — emits `kind: "agent"` and `video.agent: true` so
  official LiveKit React frontends (`useVoiceAssistant`) recognize the Java agent participant.

### Verification

- **472/472 unit tests passing** on JDK 21 across all four modules (`livekit-agents` 396,
  `livekit-agents-vad-silero` 15, `livekit-agents-eot-smart-turn` 32, `livekit-agents-examples` 29;
  2 optional live ITs skipped without a LiveKit server URL), with sources and Javadoc JARs built.
- **Live end-to-end verification** — verified full audio pipeline (Silero VAD v5 → Paraformer ASR
  → Smart Turn v3.2 CPU ONNX → AgentScope parallel tool calls → Magpie DeepSeek streaming →
  CosyVoice3 streaming PCM16 TTS) and official `agent-starter-react` UI including disconnect /
  reconnect context retention and single-bubble chat deduplication.

## [0.1.0] - 2026-12-18

This initial public release provides a minimal, vendor-neutral **Realtime Voice Workflow Runtime
for Java 21**. The core owns the realtime voice path; external Agent frameworks such as AgentScope
Java, Spring AI, and LangChain4j own models, tools, memory, and ReAct loops.

### Positioning & Breaking Changes

- **Core is intentionally minimal** — `livekit-agents` now has zero third-party runtime
  dependencies beyond `livekit-rtc` and `slf4j-api`.
- **Built-in Tool Calling removed from core** — tool schemas, tool execution, and tool-driven
  handoff are no longer part of the runtime. External Agent frameworks keep ownership of tools,
  memory, and the ReAct loop and bridge text deltas into the voice pipeline.
- **Jackson removed from core** — JSON handling moved out of the core runtime. Jackson is now used
  only by the optional EOU module and the examples module where it is needed.
- **Agent swaps remain explicit** — `AgentSession.updateAgent(...)` still supports ordered
  `onExit` / `onEnter` transitions with generation fencing, without a built-in tool-handoff engine.

### Core Runtime

- **Streaming voice pipeline** — VAD → STT → endpointing/EOU → external-agent bridge/LLM → TTS with
  bounded `AsyncStream` channels, JDK 21 virtual threads, and generation-fenced results.
- **Public `AsyncStream.channel(int)`** — a bounded multi-producer/single-consumer channel for
  external framework bridges and proactive token streams, with explicit complete/fail/abort
  semantics.
- **Streaming `Llm.of(...)` bridge** — adapt any external Agent callback with a lambda returning
  `AsyncStream<String>`; `LlmChunk` carries text deltas and optional usage only.
- **Streaming `session.say(AsyncStream<String>)`** — proactive announcements and tool-progress
  tokens flow directly through TTS and synchronized transcripts without buffering a full response.
- **Full-duplex barge-in** — interruption arbitration (`allowInterruptions`, `minDuration`,
  `minWords`, `discardAudioIfUninterruptible`) backed by an explicit `AudioOutput` barrier that
  snapshots the playhead, clears queued audio, drains in-flight native submissions, and performs a
  confirming secondary clear before new speech is released.
- **Synchronized captions and history** — `TranscriptSynchronizer` truncates assistant captions and
  `ChatContext` to the same played prefix on interruption using timed text when available and
  duration fallback otherwise.
- **Semantic EOU** — `TurnMode.EOU` with pluggable `TurnDetector`, bounded endpointing fallback,
  and the zero-dependency `HeuristicTurnDetector` for CJK/English conversations.
- **Batch-provider adapters** — `Stt.adaptWithVad(BatchStt, Vad)` and
  `Tts.adaptWithTokenizer(BatchTts)` with the pure-Java CJK/English `SentenceTokenizer`.
- **Direct RoomIO wire compatibility** — `lk.agent.state` participant attribute, `lk.transcription`
  text streams with `lk.segment_id` / `lk.transcribed_track_id` / `lk.transcription_final`,
  `lk.chat` text input, 20 ms audio framing, resampling, and `roomio_audio` publication.

### Optional Provider Modules

- **`livekit-agents-vad-silero`** — Silero VAD v5 ONNX plugin with a bundled 2.3 MB MIT
  `silero_vad.onnx` model loaded directly from the classpath; Python-compatible defaults,
  per-stream RNN state, resampling, prefix padding, and trailing-silence-aware speech durations.
- **`livekit-agents-eou-onnx`** — Qwen2 ONNX `OnnxTurnDetector` with ChatML formatting, ByteLevel
  BPE tokenization, per-language thresholds, local-directory loading, and
  `TurnDetectorModelDownloader` built on OkHttp with atomic downloads, cancellation, existing-file
  reuse, and HuggingFace mirror support (for example `https://hf-mirror.com`).

### Agent Bridges & Examples

- **`AgentScopeBridgeExample`** — a clean, runnable reference for AgentScope Java / Spring AI /
  LangChain4j integration: external framework owns tools/memory/ReAct; the runtime owns only
  `RoomIO -> SileroVad -> Stt -> EOU/barge-in -> external bridge -> Tts -> synchronized transcript`.
  Demonstrates `Llm.of(...)` + `AsyncStream.channel(...)`, streaming
  `session.say(AsyncStream<String>)`, and direct in-JVM `VoiceControls` (`say`, `interrupt`,
  `close`). Uses `SileroVad.load()` + `HeuristicTurnDetector` with a commented one-line swap to
  `OnnxTurnDetector.fromDirectory(...)`.
- **OkHttp examples** — `CustomHttpAgentExample` replaces JDK `java.net.http.HttpClient` with
  OkHttp for batch ASR/TTS and SSE LLM streaming. Barge-in cancels the active `Call` immediately,
  the hand-rolled bounded stream is replaced by `AsyncStream.channel(...)`, and Jackson replaces
  manual JSON escaping (including control characters).
- **`LIVEKIT_ROOM` fixed** — when no `LIVEKIT_TOKEN` is supplied, the examples actually use
  `LIVEKIT_ROOM` to mint a local dev token; when a token is supplied, the room claim comes from the
  token and `LIVEKIT_ROOM` is only a display label.
- **`EnergyVad` P1-16 fixed** — trailing `MAYBE_SILENCE` quiet frames no longer inflate
  `speechDuration`, matching Silero VAD's trailing-silence accounting so a short cough plus silence
  cannot trigger false barge-in. Its hand-rolled event queue is replaced by
  `AsyncStream.channel(...)`, and cancellation registrations are released on `endInput()`/`close()`.
- **Ctrl+C teardown races fixed** — `EchoVoiceAgentDemo`, `CustomHttpAgentExample`, and
  `AgentScopeBridgeExample` share one `AtomicBoolean`-guarded teardown path between the shutdown
  hook and main `finally`, preventing concurrent `Room.disconnect()` / `Room.close()` /
  `LiveKitRtc.shutdown()` calls.

### Architecture & Root-Cause Concurrency Fixes

- **Single-threaded FIFO audio actor** — `ParticipantAudioOutput` serializes native audio
  submission, clear barriers, playhead reporting, and playout waits on one owner thread.
- **Unified `PipelineEngine`** — one engine coordinates streaming LLM/bridge output, sentence TTS,
  and turn/input lifecycle, removing parallel engine implementations.
- **Serial `SessionLoop` control plane** — activity/turn/speech generation fences protect state
  transitions from stale async completions.
- **Root-cause race fixes** — restored `LISTENING` before publishing speech completion, preserved
  armed `BargeInTracker` timers across policy snapshots, and fixed speech/turn/input lifecycle
  races around abort, handoff, EOS draining, and session close.
- **No virtual-thread monitor pinning** — internal waits use `ReentrantLock`/conditions; JFR
  auditing asserts zero `jdk.VirtualThreadPinned` events from `io.github.kongweiguang.livekit.agents.*`.

### Verification

- JDK 21 `--release 21` with **no `--enable-preview`**.
- Offline unit tests across all four modules use virtual clocks, scripted providers, explicit
  barriers, and in-process loopback HTTP servers; there is no `Thread.sleep` in unit tests.
- Examples tests cover OkHttp SSE streaming, immediate `Call.cancel()` cancellation, Jackson
  control-character escaping, `LIVEKIT_ROOM` dev-token behavior, `EnergyVad` trailing-silence
  regression, the AgentScope streaming bridge end-to-end, and Silero VAD + heuristic EOU wiring.
- **Three-OS CI/CD** — GitHub Actions runs the full suite on Linux, Windows, and macOS, including
  real ONNX Runtime inference with the bundled `silero_vad.onnx`. Tagged releases verify the POM
  version, run tests, deploy signed artifacts to Maven Central, and create a GitHub Release.
- Maven main, sources, and Javadoc artifacts build for every module; Failsafe Room/voice ITs skip
  cleanly without a LiveKit URL.

### Dependencies

- Core `livekit-agents`: `io.github.kongweiguang:livekit-rtc` 0.1.2 and
  `org.slf4j:slf4j-api` 2.0.16 only.
- Optional `livekit-agents-vad-silero`: ONNX Runtime 1.20.0 plus the bundled MIT Silero VAD v5 model.
- Optional `livekit-agents-eou-onnx`: ONNX Runtime 1.20.0, OkHttp 4.12.0, and Jackson 2.18.2.
- `livekit-agents-examples` is a local sample module and is not deployed to Maven Central.

[Unreleased]: https://github.com/kongweiguang/livekit-agents-java/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/kongweiguang/livekit-agents-java/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/kongweiguang/livekit-agents-java/releases/tag/v0.1.0
