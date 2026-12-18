<!-- @author kongweiguang -->

# Changelog

## v0.1.0 — Pipeline v1.0

First production-ready **Direct Room** release of `livekit-agents-java`, a minimal, vendor-neutral
voice-agent framework for Java 21 built on `livekit-rtc`.

### Highlights

- **Streaming voice pipeline** — VAD → STT → endpointing/EOU → LLM → TTS with bounded
  `AsyncStream` / channel backpressure, JDK 21 virtual threads, and generation-fenced results.
- **Full-duplex barge-in** — interruption arbitration (`allowInterruptions`, `minDuration`,
  `minWords`, `discardAudioIfUninterruptible`) backed by an explicit `AudioOutput` barrier that
  snapshots the playhead, clears queued audio, drains in-flight native submissions, and performs a
  confirming secondary clear before new speech is released.
- **Synchronized captions and history** — `TranscriptSynchronizer` truncates assistant captions and
  `ChatContext` to the same played prefix on interruption using timed text when available and
  duration fallback otherwise.
- **Semantic EOU and tool calling** — `TurnMode.EOU` with pluggable `TurnDetector`, fixed bounded
  endpointing fallback, streaming tool-call assembly, schema validation, duplicate `callId`
  suppression, parallel execution, `maxToolSteps` budget, and model-visible error results.
- **Multi-agent handoff** — `ToolResult.handoff(nextAgent, message)` and
  `AgentSession.updateAgent(nextAgent)` with ordered `onExit` / `onEnter`, activity-generation
  fencing, and reuse of unchanged STT/VAD streams.
- **Direct RoomIO wire compatibility** — `lk.agent.state` participant attribute, `lk.transcription`
  text streams with `lk.segment_id` / `lk.transcribed_track_id` / `lk.transcription_final`,
  `lk.chat` text input, 20 ms audio framing, resampling, and `roomio_audio` publication.
- **Batch-provider adapters** — `Stt.adaptWithVad(BatchStt, Vad)` and
  `Tts.adaptWithTokenizer(BatchTts)` with the pure-Java CJK/English `SentenceTokenizer`.
- **Examples module** — `EnergyVad` (demo/testing RMS VAD), `DevAccessToken` (pure-JDK HS256 dev
  JWT), `EchoVoiceAgentDemo` (zero-key local echo agent), and `CustomHttpAgentExample`
  (enterprise HTTP ASR/LLM/TTS + EOU + tool handoff reference).
- **Release hardening** — `jdk.VirtualThreadPinned` JFR audit recording (1 ms threshold) with zero
  pinning events from `io.github.kongweiguang.livekit.agents.*`, 16-concurrent-session soak test,
  and WSL `livekit-server --dev` integration test wiring for `RoomIoIT` and `VoicePipelineIT`.

### Engineering Guarantees

- JDK 21 `--release 21` with **no `--enable-preview`**.
- No `synchronized` monitors on virtual-thread paths; lock waits use `ReentrantLock`/conditions and
  native FFI output calls stay on a dedicated platform owner thread.
- Public API containment verified by `PublicApiContainmentTest`: no Jackson or `internal` types in
  public signatures.
- Deterministic offline unit tests use virtual clocks, scripted providers, and explicit barriers
  without `Thread.sleep`.
- Maven sources and Javadoc artifacts build for every published module.

### Dependencies

- `io.github.kongweiguang:livekit-rtc` 0.1.1
- `org.slf4j:slf4j-api` 2.0.16
- `com.fasterxml.jackson.core:jackson-core` 2.18.2 (internal tool JSON implementation detail only)

`livekit-agents-examples` is a local sample module and is not deployed to Maven Central.
