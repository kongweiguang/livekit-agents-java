/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallOutputItem;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmRequest;
import io.github.kongweiguang.livekit.agents.model.Llm.ToolCallDelta;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.SynthesizedAudio;
import io.github.kongweiguang.livekit.agents.model.Tts.TimedText;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsEvent;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.tools.Tool;
import io.github.kongweiguang.livekit.agents.tools.ToolResult;
import io.github.kongweiguang.livekit.agents.tools.ToolSchema;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;

/**
 * Deterministic offline voice-pipeline load harness used by the Phase 6 soak and JFR tests.
 *
 * <p>All synchronization uses {@link ReentrantLock} conditions, latches, and lock-free queues so
 * virtual-thread pipeline workers never touch Java monitors. Drivers run on platform threads to
 * keep test orchestration itself out of the JFR pinning audit.
 */
final class PipelineLoadHarness implements AutoCloseable {
    private static final Duration WAIT = Duration.ofSeconds(10);
    private static final Duration CLOSE_WAIT = Duration.ofSeconds(5);

    private final int index;
    private final String tag;
    private final TestAudioInput audioInput;
    private final TestAudioOutput audioOutput;
    private final TestTextOutput textOutput;
    private final TestVad vad;
    private final TestStt stt;
    private final TestLlm llm;
    private final TestTts tts;
    private final TestTurnDetector detector;
    private final Agent mainAgent;
    private final Agent specialistAgent;
    private final AgentSession session;
    private final CountDownLatch specialistEntered = new CountDownLatch(1);
    private final ReentrantLock eventLock = new ReentrantLock();
    private final Condition eventChanged = eventLock.newCondition();
    private final List<SessionEvent> events = new ArrayList<>();
    private final List<SpeechHandle> handles = new ArrayList<>();
    private final CancellationToken.Registration eventRegistration;
    private final AtomicBoolean closed = new AtomicBoolean();

    PipelineLoadHarness(int index) {
        this.index = index;
        this.tag = "session-" + index + "-token";
        this.audioInput = new TestAudioInput();
        this.audioOutput = new TestAudioOutput();
        this.textOutput = new TestTextOutput();
        this.vad = new TestVad();
        this.stt = new TestStt();
        this.llm = new TestLlm(tag);
        this.tts = new TestTts();
        this.detector = new TestTurnDetector();
        CyclicBarrier parallelBarrier = new CyclicBarrier(2);
        Tool parallelA = Tool.of(
                "parallelA",
                "First parallel tool",
                ToolSchema.builder()
                        .requiredProperty("value", ToolSchema.string())
                        .build(),
                (arguments, context) -> {
                    awaitBarrier(parallelBarrier);
                    return ToolResult.text("A:" + arguments.getString("value"));
                });
        Tool parallelB = Tool.of(
                "parallelB",
                "Second parallel tool",
                ToolSchema.builder()
                        .requiredProperty("value", ToolSchema.string())
                        .build(),
                (arguments, context) -> {
                    awaitBarrier(parallelBarrier);
                    return ToolResult.text("B:" + arguments.getString("value"));
                });
        this.specialistAgent = Agent.builder()
                .id("specialist-" + tag)
                .instructions("Specialist instructions for " + tag)
                .onEnter(context -> specialistEntered.countDown())
                .build();
        Tool handoff = Tool.of(
                "handoff",
                "Handoff tool",
                ToolSchema.builder()
                        .requiredProperty("reason", ToolSchema.string())
                        .build(),
                (arguments, context) -> {
                    String reason = arguments.getString("reason");
                    context.userdata().put("handoffReason", reason);
                    return ToolResult.handoff(
                            specialistAgent, "handoff-msg reason-" + reason);
                });
        this.mainAgent = Agent.builder()
                .id("main-" + tag)
                .instructions("Main instructions for " + tag)
                .tool(parallelA)
                .tool(parallelB)
                .tool(handoff)
                .build();
        SessionOptions options = SessionOptions.builder()
                .turnMode(TurnMode.EOU)
                .vad(vad)
                .stt(stt)
                .llm(llm)
                .tts(tts)
                .turnDetector(detector)
                .endpointing(EndpointingOptions.fixed(
                        Duration.ofMillis(20),
                        Duration.ofSeconds(1),
                        Duration.ofMillis(300)))
                .interruption(InterruptionOptions.builder()
                        .enabled(true)
                        .minDuration(Duration.ZERO)
                        .minWords(0)
                        .build())
                .maxToolSteps(4)
                .userAwayTimeout(Duration.ofSeconds(60))
                .sessionCloseTimeout(CLOSE_WAIT)
                .build();
        this.session = new AgentSession(options);
        this.eventRegistration = session.onEvent(this::recordEvent);
    }

    String tag() {
        return tag;
    }

    int index() {
        return index;
    }

    AgentSession session() {
        return session;
    }

    Agent mainAgent() {
        return mainAgent;
    }

    Agent specialistAgent() {
        return specialistAgent;
    }

    void start() {
        try {
            session.start(mainAgent, audioInput, audioOutput, textOutput).get(10, TimeUnit.SECONDS);
        } catch (Exception failure) {
            throw new AssertionError("Failed to start harness " + tag, failure);
        }
    }

    /** Runs normal, parallel-tool, barge-in, handoff, and post-handoff turns in order. */
    void runFullCycle() {
        runNormalTurn("turn " + tag + " one");
        runToolsTurn("TOOLS " + tag);
        runBargeInTurn("SLOW " + tag + " first", "AFTER " + tag + " second");
        runHandoffTurn("HANDOFF " + tag);
        runNormalTurn("turn " + tag + " two");
    }

    void runNormalTurn(String text) {
        int handleIndex = handleCount();
        long registrations = audioOutput.playoutRegistrationCount();
        audioInput.sendUtterance(text);
        awaitHandleCount(handleIndex + 1);
        awaitPendingPlayout(registrations);
        audioOutput.completePlayout();
        SpeechHandle handle = handleAt(handleIndex);
        awaitDone(handle);
        if (handle.isInterrupted() || handle.error().isPresent()) {
            throw new AssertionError("Normal turn failed for " + text);
        }
    }

    void runToolsTurn(String text) {
        int handleIndex = handleCount();
        long registrations = audioOutput.playoutRegistrationCount();
        audioInput.sendUtterance(text);
        awaitHandleCount(handleIndex + 1);
        awaitPendingPlayout(registrations);
        audioOutput.completePlayout();
        SpeechHandle handle = handleAt(handleIndex);
        awaitDone(handle);
        if (handle.isInterrupted() || handle.error().isPresent()) {
            throw new AssertionError("Tool turn failed for " + text);
        }
    }

    void runBargeInTurn(String slowText, String afterText) {
        int handleIndex = handleCount();
        long firstRegistration = audioOutput.playoutRegistrationCount();
        audioInput.sendUtterance(slowText);
        awaitHandleCount(handleIndex + 1);
        awaitPendingPlayout(firstRegistration);
        long secondRegistration = audioOutput.playoutRegistrationCount();
        audioInput.sendUtterance(afterText);
        awaitHandleCount(handleIndex + 2);
        awaitPendingPlayout(secondRegistration);
        audioOutput.completePlayout();
        SpeechHandle slowHandle = handleAt(handleIndex);
        SpeechHandle afterHandle = handleAt(handleIndex + 1);
        awaitDone(afterHandle);
        awaitDone(slowHandle);
        if (!slowHandle.isInterrupted()) {
            throw new AssertionError("Barge-in did not interrupt the first speech");
        }
        if (afterHandle.isInterrupted() || afterHandle.error().isPresent()) {
            throw new AssertionError("Replacement speech after barge-in failed");
        }
    }

    void runHandoffTurn(String text) {
        int handleIndex = handleCount();
        audioInput.sendUtterance(text);
        awaitHandleCount(handleIndex + 1);
        awaitLatch(specialistEntered, "specialist onEnter for " + tag);
        SpeechHandle handle = handleAt(handleIndex);
        awaitDone(handle);
        if (!handle.isInterrupted()) {
            throw new AssertionError("Handoff turn did not interrupt the old speech");
        }
        awaitEvent(
                () -> session.chatContext().items().stream()
                        .anyMatch(ChatItem.AgentHandoffItem.class::isInstance),
                "handoff history marker");
    }

    List<SessionEvent> events() {
        eventLock.lock();
        try {
            return List.copyOf(events);
        } finally {
            eventLock.unlock();
        }
    }

    List<SpeechHandle> handles() {
        eventLock.lock();
        try {
            return List.copyOf(handles);
        } finally {
            eventLock.unlock();
        }
    }

    int handleCount() {
        eventLock.lock();
        try {
            return handles.size();
        } finally {
            eventLock.unlock();
        }
    }

    SpeechHandle handleAt(int expectedIndex) {
        eventLock.lock();
        try {
            if (handles.size() <= expectedIndex) {
                throw new AssertionError("Speech handle " + expectedIndex + " is not available");
            }
            return handles.get(expectedIndex);
        } finally {
            eventLock.unlock();
        }
    }

    int clearQueueCount() {
        return audioOutput.clearCount();
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        try {
            session.close();
            session.closed().get(CLOSE_WAIT.toSeconds(), TimeUnit.SECONDS);
        } catch (Exception failure) {
            throw new AssertionError("Failed to close harness " + tag, failure);
        } finally {
            eventRegistration.close();
        }
    }

    private void recordEvent(SessionEvent event) {
        eventLock.lock();
        try {
            events.add(event);
            if (event instanceof SessionEvent.SpeechCreated created) {
                handles.add(created.speech());
            }
            eventChanged.signalAll();
        } finally {
            eventLock.unlock();
        }
    }

    private void awaitHandleCount(int expected) {
        awaitEvent(() -> handles.size() >= expected, "speech handle " + expected);
    }

    private void awaitPendingPlayout(long previousRegistrations) {
        if (!audioOutput.awaitPlayoutRegistrationAfter(previousRegistrations, WAIT)) {
            throw new AssertionError("Timed out waiting for playout registration in " + tag
                    + " state=" + session.state()
                    + " history=" + session.chatContext()
                    + " events=" + events()
                    + " texts=" + textOutput.texts()
                    + " transcriptions=" + textOutput.transcriptions()
                    + " handles=" + handles().stream().map(h -> h.id() + ":done="
                            + h.isDone() + ":int=" + h.isInterrupted() + ":err="
                            + h.error()).toList());
        }
    }

    private void awaitEvent(BooleanSupplier condition, String description) {
        long deadline = System.nanoTime() + WAIT.toNanos();
        eventLock.lock();
        try {
            while (!condition.getAsBoolean()) {
                long remaining = deadline - System.nanoTime();
                if (remaining <= 0) {
                    throw new AssertionError("Timed out waiting for " + description + " in " + tag);
                }
                try {
                    eventChanged.awaitNanos(remaining);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError("Interrupted waiting for " + description, interrupted);
                }
            }
        } finally {
            eventLock.unlock();
        }
    }

    private static void awaitBarrier(CyclicBarrier barrier) {
        try {
            barrier.await(5, TimeUnit.SECONDS);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Parallel tool interrupted");
        } catch (BrokenBarrierException | TimeoutException failure) {
            throw new IllegalStateException("Parallel tool barrier failed", failure);
        }
    }

    private static void awaitLatch(CountDownLatch latch, String description) {
        try {
            if (!latch.await(WAIT.toSeconds(), TimeUnit.SECONDS)) {
                throw new AssertionError("Timed out waiting for " + description);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted waiting for " + description, interrupted);
        }
    }

    private static void awaitDone(SpeechHandle handle) {
        try {
            handle.awaitDone().get(WAIT.toSeconds(), TimeUnit.SECONDS);
        } catch (ExecutionException failure) {
            throw new AssertionError("Speech completed exceptionally", failure.getCause());
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted waiting for speech completion", interrupted);
        } catch (TimeoutException timeout) {
            throw new AssertionError("Timed out waiting for speech completion", timeout);
        }
    }

    /** Bounded lock-based stream helper used by all in-memory provider and I/O fakes. */
    private static final class LockedEventStream<E> implements AsyncStream<E> {
        private final int capacity;
        private final Deque<E> queue;
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition notEmpty = lock.newCondition();
        private final Condition notFull = lock.newCondition();
        private Throwable failure;
        private boolean completed;
        private boolean aborted;

        private LockedEventStream(int capacity) {
            this.capacity = capacity;
            this.queue = new ArrayDeque<>(capacity);
        }

        private void send(E item) {
            lock.lock();
            try {
                while (queue.size() >= capacity && !completed && !aborted) {
                    try {
                        notFull.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new CancellationException("Interrupted sending stream item");
                    }
                }
                if (aborted) {
                    throw new CancellationException("Stream was closed");
                }
                if (completed) {
                    throw new IllegalStateException("Stream input already completed");
                }
                queue.addLast(item);
                notEmpty.signal();
            } finally {
                lock.unlock();
            }
        }

        private void complete() {
            lock.lock();
            try {
                if (!aborted && !completed) {
                    completed = true;
                    notFull.signalAll();
                    notEmpty.signalAll();
                }
            } finally {
                lock.unlock();
            }
        }

        private void fail(Throwable cause) {
            lock.lock();
            try {
                if (!aborted && !completed) {
                    failure = cause;
                    completed = true;
                    notFull.signalAll();
                    notEmpty.signalAll();
                }
            } finally {
                lock.unlock();
            }
        }

        private void abort() {
            lock.lock();
            try {
                aborted = true;
                queue.clear();
                notFull.signalAll();
                notEmpty.signalAll();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public Optional<E> next() {
            lock.lock();
            try {
                while (queue.isEmpty() && !completed && !aborted) {
                    try {
                        notEmpty.await();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new CancellationException("Interrupted waiting for stream item");
                    }
                }
                return drainLocked();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public Optional<E> poll(Duration timeout) {
            Objects.requireNonNull(timeout, "timeout");
            if (timeout.isNegative()) {
                throw new IllegalArgumentException("timeout must not be negative");
            }
            long remaining = timeout.toNanos();
            lock.lock();
            try {
                while (queue.isEmpty() && !completed && !aborted) {
                    if (remaining <= 0) {
                        return Optional.empty();
                    }
                    try {
                        remaining = notEmpty.awaitNanos(remaining);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new CancellationException("Interrupted polling stream item");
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
                return (completed || aborted) && queue.isEmpty();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void close() {
            abort();
        }

        private Optional<E> drainLocked() {
            if (!queue.isEmpty()) {
                E item = queue.removeFirst();
                notFull.signal();
                return Optional.of(item);
            }
            if (aborted) {
                throw new CancellationException("Stream was closed");
            }
            if (failure != null) {
                Throwable cause = failure;
                throw new CompletionException(cause);
            }
            return Optional.empty();
        }
    }

    /** Single-producer test input; utterances are two loud frames followed by two quiet frames. */
    private static final class TestAudioInput implements AudioInput {
        private static final int SAMPLE_RATE = 16_000;
        private static final int FRAME_SAMPLES = 320;
        private static final short LOUD = 8_000;
        private final LockedEventStream<AudioFrame> frames = new LockedEventStream<>(256);

        @Override
        public int sampleRate() {
            return SAMPLE_RATE;
        }

        @Override
        public int numChannels() {
            return 1;
        }

        @Override
        public AsyncStream<AudioFrame> frames() {
            return frames;
        }

        private void sendUtterance(String text) {
            Map<String, Object> meta = Map.of("utterance", text);
            for (int frameIndex = 0; frameIndex < 2; frameIndex++) {
                frames.send(loudFrame(meta));
            }
            for (int frameIndex = 0; frameIndex < 2; frameIndex++) {
                frames.send(silentFrame());
            }
        }

        private static AudioFrame loudFrame(Map<String, Object> meta) {
            short[] pcm = new short[FRAME_SAMPLES];
            Arrays.fill(pcm, LOUD);
            return AudioFrame.fromPcm16(pcm, SAMPLE_RATE, 1).withUserData(meta);
        }

        private static AudioFrame silentFrame() {
            return AudioFrame.fromPcm16(new short[FRAME_SAMPLES], SAMPLE_RATE, 1);
        }

        @Override
        public void close() {
            frames.abort();
        }
    }

    /** Pure-Java test VAD matching the four-frame utterance cadence. */
    private static final class TestVad implements Vad {
        @Override
        public VadStream openStream(CancellationToken cancellationToken) {
            return new Stream(cancellationToken);
        }

        private static final class Stream implements VadStream {
            private final CancellationToken cancellationToken;
            private final LockedEventStream<VadEvent> events = new LockedEventStream<>(64);
            private final CancellationToken.Registration registration;
            private Duration elapsed = Duration.ZERO;
            private Duration speechDuration = Duration.ZERO;
            private boolean speaking;
            private int silenceFrames;

            private Stream(CancellationToken cancellationToken) {
                this.cancellationToken = Objects.requireNonNull(cancellationToken, "token");
                this.registration = cancellationToken.onCancel(events::abort);
            }

            @Override
            public void pushFrame(AudioFrame frame) {
                cancellationToken.throwIfCancelled();
                boolean loud = isLoud(frame);
                elapsed = elapsed.plus(frame.duration());
                if (!speaking) {
                    if (loud) {
                        speaking = true;
                        silenceFrames = 0;
                        speechDuration = frame.duration();
                        events.send(new VadEvent(
                                VadEvent.Type.START_OF_SPEECH,
                                elapsed,
                                0.9,
                                speechDuration));
                    }
                    return;
                }
                speechDuration = speechDuration.plus(frame.duration());
                if (loud) {
                    silenceFrames = 0;
                    events.send(new VadEvent(
                            VadEvent.Type.INFERENCE_DONE, elapsed, 0.9, speechDuration));
                    return;
                }
                silenceFrames++;
                events.send(new VadEvent(
                        VadEvent.Type.INFERENCE_DONE, elapsed, 0.1, speechDuration));
                if (silenceFrames >= 2) {
                    events.send(new VadEvent(
                            VadEvent.Type.END_OF_SPEECH, elapsed, 0.1, speechDuration));
                    speaking = false;
                    silenceFrames = 0;
                    speechDuration = Duration.ZERO;
                }
            }

            @Override
            public void flush() {
                cancellationToken.throwIfCancelled();
            }

            @Override
            public void endInput() {
                events.complete();
            }

            @Override
            public AsyncStream<VadEvent> events() {
                return events;
            }

            @Override
            public void close() {
                registration.close();
                events.abort();
            }
        }
    }

    /** Test STT producing one final transcript when each utterance's silence tail completes. */
    private static final class TestStt implements Stt {
        @Override
        public SttStream openStream(SttOptions options, CancellationToken cancellationToken) {
            return new Stream(cancellationToken);
        }

        private static final class Stream implements SttStream {
            private final CancellationToken cancellationToken;
            private final LockedEventStream<SpeechEvent> events = new LockedEventStream<>(64);
            private final CancellationToken.Registration registration;
            private boolean started;
            private int silenceFrames;
            private String currentText;

            private Stream(CancellationToken cancellationToken) {
                this.cancellationToken = Objects.requireNonNull(cancellationToken, "token");
                this.registration = cancellationToken.onCancel(events::abort);
            }

            @Override
            public void pushFrame(AudioFrame frame) {
                cancellationToken.throwIfCancelled();
                boolean loud = isLoud(frame);
                if (!started) {
                    if (!loud) {
                        return;
                    }
                    started = true;
                    silenceFrames = 0;
                    currentText = metaText(frame);
                    events.send(SpeechEvent.startOfSpeech());
                    return;
                }
                if (loud) {
                    silenceFrames = 0;
                    if (currentText == null) {
                        currentText = metaText(frame);
                    }
                    return;
                }
                silenceFrames++;
                if (silenceFrames >= 2) {
                    events.send(SpeechEvent.finalTranscript(
                            currentText == null ? "" : currentText));
                    started = false;
                    silenceFrames = 0;
                    currentText = null;
                }
            }

            @Override
            public void flush() {
                cancellationToken.throwIfCancelled();
            }

            @Override
            public void endInput() {
                events.complete();
            }

            @Override
            public AsyncStream<SpeechEvent> events() {
                return events;
            }

            @Override
            public void close() {
                registration.close();
                events.abort();
            }
        }
    }

    /** Deterministic scripted LLM: echo replies, parallel tool calls, and handoff calls. */
    private static final class TestLlm implements Llm {
        private final String tag;
        private final AtomicInteger sequence = new AtomicInteger();

        private TestLlm(String tag) {
            this.tag = tag;
        }

        @Override
        public AsyncStream<LlmChunk> chat(
                LlmRequest request, CancellationToken cancellationToken) {
            cancellationToken.throwIfCancelled();
            List<ChatItem> items = request.chatContext().items();
            String userText = latestUserText(items);
            boolean hasToolOutput = hasToolOutputSinceLastUser(items);
            List<LlmChunk> chunks = new ArrayList<>();
            if (userText != null && userText.startsWith("TOOLS")) {
                if (hasToolOutput) {
                    chunks.add(LlmChunk.text("tools finished for " + userText));
                } else {
                    int serial = sequence.incrementAndGet();
                    chunks.add(new LlmChunk("", List.of(
                            new ToolCallDelta(0, "call-a-" + tag + "-" + serial,
                                    "parallelA", "{\"value\":\"" + tag + "\"}"),
                            new ToolCallDelta(1, "call-b-" + tag + "-" + serial,
                                    "parallelB", "{\"value\":\"" + tag + "\"}"))));
                }
            } else if (userText != null && userText.startsWith("HANDOFF")) {
                if (hasToolOutput) {
                    chunks.add(LlmChunk.text("handoff complete for " + tag));
                } else {
                    int serial = sequence.incrementAndGet();
                    chunks.add(new LlmChunk("", List.of(
                            new ToolCallDelta(0, "call-h-" + tag + "-" + serial,
                                    "handoff", "{\"reason\":\"" + tag + "\"}"))));
                }
            } else {
                String reply = "echo: " + (userText == null ? "" : userText);
                if (reply.length() <= 8) {
                    chunks.add(LlmChunk.text(reply));
                } else {
                    chunks.add(LlmChunk.text("echo: "));
                    chunks.add(LlmChunk.text(reply.substring("echo: ".length())));
                }
            }
            return AsyncStream.of(chunks);
        }

        private static String latestUserText(List<ChatItem> items) {
            for (int index = items.size() - 1; index >= 0; index--) {
                if (items.get(index) instanceof ChatMessage message
                        && message.role() == ChatRole.USER) {
                    return message.content();
                }
            }
            return null;
        }

        private static boolean hasToolOutputSinceLastUser(List<ChatItem> items) {
            for (int index = items.size() - 1; index >= 0; index--) {
                ChatItem item = items.get(index);
                if (item instanceof FunctionCallOutputItem) {
                    return true;
                }
                if (item instanceof ChatMessage message && message.role() == ChatRole.USER) {
                    return false;
                }
            }
            return false;
        }
    }

    /** Direct streaming TTS fake that emits deterministic timed text and PCM frames. */
    private static final class TestTts implements Tts {
        @Override
        public TtsStream openStream(TtsOptions options, CancellationToken cancellationToken) {
            return new Stream(cancellationToken);
        }

        @Override
        public int sampleRate() {
            return 24_000;
        }

        @Override
        public int numChannels() {
            return 1;
        }

        private static final class Stream implements TtsStream {
            private final CancellationToken cancellationToken;
            private final LockedEventStream<TtsEvent> events = new LockedEventStream<>(64);
            private final CancellationToken.Registration registration;
            private int segmentIndex;
            private Duration accumulated = Duration.ZERO;

            private Stream(CancellationToken cancellationToken) {
                this.cancellationToken = Objects.requireNonNull(cancellationToken, "token");
                this.registration = cancellationToken.onCancel(events::abort);
            }

            @Override
            public void pushText(String text) {
                cancellationToken.throwIfCancelled();
                String value = Objects.requireNonNull(text, "text").strip();
                if (value.isEmpty()) {
                    return;
                }
                Duration duration = Duration.ofMillis(20);
                Duration start = accumulated;
                Duration end = start.plus(duration);
                int index = segmentIndex++;
                AudioFrame frame = AudioFrame.fromPcm16(new short[480], 24_000, 1);
                events.send(new TimedText(value, start, end, index));
                events.send(new SynthesizedAudio(frame, index, true));
                accumulated = end;
            }

            @Override
            public void flush() {
                cancellationToken.throwIfCancelled();
            }

            @Override
            public void endInput() {
                events.complete();
            }

            @Override
            public AsyncStream<TtsEvent> events() {
                return events;
            }

            @Override
            public void close() {
                registration.close();
                events.abort();
            }
        }
    }

    /** Immediate thread-safe text sink. */
    private static final class TestTextOutput implements TextOutput {
        private final ConcurrentLinkedQueue<String> texts = new ConcurrentLinkedQueue<>();
        private final ConcurrentLinkedQueue<String> transcriptions = new ConcurrentLinkedQueue<>();
        private final AtomicBoolean closed = new AtomicBoolean();

        @Override
        public CompletableFuture<Void> sendText(String text) {
            if (closed.get()) {
                return CompletableFuture.failedFuture(new IllegalStateException("Text output closed"));
            }
            texts.add(text);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
            if (closed.get()) {
                return CompletableFuture.failedFuture(new IllegalStateException("Text output closed"));
            }
            transcriptions.add(text);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {
            closed.set(true);
        }

        private List<String> texts() {
            return List.copyOf(texts);
        }

        private List<String> transcriptions() {
            return List.copyOf(transcriptions);
        }
    }

    /** Playout-gated output; tests complete normal playout or rely on the interruption barrier. */
    private static final class TestAudioOutput implements AudioOutput {
        private final ReentrantLock lock = new ReentrantLock();
        private final Condition changed = lock.newCondition();
        private long submittedSamples;
        private long registrationCount;
        private CompletableFuture<PlaybackFinishedEvent> pendingPlayout;
        private int clearCount;
        private boolean closed;

        @Override
        public int sampleRate() {
            return 24_000;
        }

        @Override
        public int numChannels() {
            return 1;
        }

        @Override
        public CompletableFuture<Void> captureFrame(AudioFrame frame) {
            lock.lock();
            try {
                if (closed) {
                    return CompletableFuture.failedFuture(
                            new CancellationException("Audio output closed"));
                }
                submittedSamples += frame.samplesPerChannel();
                return CompletableFuture.completedFuture(null);
            } finally {
                lock.unlock();
            }
        }

        @Override
        public CompletableFuture<Void> flush() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> clearQueue() {
            PlaybackFinishedEvent event = beginClear();
            return event == null
                    ? CompletableFuture.failedFuture(new CancellationException("Audio output closed"))
                    : CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<PlaybackFinishedEvent> clearBufferAndWait() {
            PlaybackFinishedEvent event = beginClear();
            return event == null
                    ? CompletableFuture.failedFuture(new CancellationException("Audio output closed"))
                    : CompletableFuture.completedFuture(event);
        }

        @Override
        public CompletableFuture<PlaybackFinishedEvent> waitForPlayout() {
            lock.lock();
            try {
                if (closed) {
                    return CompletableFuture.failedFuture(
                            new CancellationException("Audio output closed"));
                }
                CompletableFuture<PlaybackFinishedEvent> future = new CompletableFuture<>();
                pendingPlayout = future;
                registrationCount++;
                changed.signalAll();
                return future;
            } finally {
                lock.unlock();
            }
        }

        @Override
        public boolean supportsPlayheadReporting() {
            return false;
        }

        @Override
        public void close() {
            CompletableFuture<PlaybackFinishedEvent> pending;
            lock.lock();
            try {
                if (closed) {
                    return;
                }
                closed = true;
                pending = pendingPlayout;
                pendingPlayout = null;
                changed.signalAll();
            } finally {
                lock.unlock();
            }
            if (pending != null) {
                pending.completeExceptionally(new CancellationException("Audio output closed"));
            }
        }

        private PlaybackFinishedEvent beginClear() {
            PlaybackFinishedEvent event;
            CompletableFuture<PlaybackFinishedEvent> pending;
            lock.lock();
            try {
                if (closed) {
                    return null;
                }
                long played = submittedSamples;
                submittedSamples = 0;
                event = new PlaybackFinishedEvent(
                        played,
                        Duration.ofNanos(Math.round(played * 1_000_000_000.0 / sampleRate())),
                        true);
                clearCount++;
                pending = pendingPlayout;
                pendingPlayout = null;
                changed.signalAll();
            } finally {
                lock.unlock();
            }
            if (pending != null) {
                pending.complete(event);
            }
            return event;
        }

        private boolean completePlayout() {
            CompletableFuture<PlaybackFinishedEvent> pending;
            PlaybackFinishedEvent event;
            lock.lock();
            try {
                if (closed || pendingPlayout == null) {
                    return false;
                }
                long played = submittedSamples;
                submittedSamples = 0;
                event = new PlaybackFinishedEvent(
                        played,
                        Duration.ofNanos(Math.round(played * 1_000_000_000.0 / sampleRate())),
                        false);
                pending = pendingPlayout;
                pendingPlayout = null;
                changed.signalAll();
            } finally {
                lock.unlock();
            }
            pending.complete(event);
            return true;
        }

        private long playoutRegistrationCount() {
            lock.lock();
            try {
                return registrationCount;
            } finally {
                lock.unlock();
            }
        }

        private boolean awaitPlayoutRegistrationAfter(long previous, Duration timeout) {
            long deadline = System.nanoTime() + timeout.toNanos();
            lock.lock();
            try {
                while (!closed
                        && (pendingPlayout == null || registrationCount <= previous)) {
                    long remaining = deadline - System.nanoTime();
                    if (remaining <= 0) {
                        return false;
                    }
                    try {
                        changed.awaitNanos(remaining);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new CancellationException("Interrupted waiting for playout");
                    }
                }
                return !closed && pendingPlayout != null && registrationCount > previous;
            } finally {
                lock.unlock();
            }
        }

        private int clearCount() {
            lock.lock();
            try {
                return clearCount;
            } finally {
                lock.unlock();
            }
        }
    }

    /** Immediate heuristic EOU detector that always commits at the min delay. */
    private static final class TestTurnDetector implements TurnDetector {
        @Override
        public double predictEndOfTurn(
                ChatContext chatContext, String language, CancellationToken cancellationToken) {
            cancellationToken.throwIfCancelled();
            String text = null;
            for (int index = chatContext.items().size() - 1; index >= 0; index--) {
                if (chatContext.items().get(index) instanceof ChatMessage message
                        && message.role() == ChatRole.USER) {
                    text = message.content();
                    break;
                }
            }
            cancellationToken.throwIfCancelled();
            if (text != null && text.endsWith("...")) {
                return 0.2;
            }
            return 0.92;
        }
    }

    private static boolean isLoud(AudioFrame frame) {
        short[] pcm = frame.pcm16();
        return pcm.length > 0 && pcm[0] != 0;
    }

    private static String metaText(AudioFrame frame) {
        Object value = frame.userData().get("utterance");
        return value instanceof String text ? text : "unknown";
    }
}
