/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
import io.github.kongweiguang.livekit.agents.model.Llm.ToolCallDelta;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsEvent;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsStream;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioInput;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedLlm;
import io.github.kongweiguang.livekit.agents.testing.ScriptedStt;
import io.github.kongweiguang.livekit.agents.testing.ScriptedVad;
import io.github.kongweiguang.livekit.agents.tools.Tool;
import io.github.kongweiguang.livekit.agents.tools.ToolResult;
import io.github.kongweiguang.livekit.agents.tools.ToolSchema;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Deterministic tests for the multi-step tool loop, handoff lifecycle, and resource reuse. */
@Timeout(20)
class PipelineToolsAndHandoffTest {
    private final List<AgentSession> sessions = new CopyOnWriteArrayList<>();
    private FakeClock clock;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
    }

    @AfterEach
    void tearDown() throws Exception {
        for (AgentSession session : sessions) {
            session.close();
            session.closed().get(3, TimeUnit.SECONDS);
        }
    }

    @Test
    void multiStepToolLoopStreamsPreambleExecutesAndCommitsOrderedHistory() throws Exception {
        ScriptedLlm llm = new ScriptedLlm(clock);
        AtomicInteger executions = new AtomicInteger();
        Tool lookup = Tool.of(
                "lookup",
                "Lookup order",
                ToolSchema.builder().requiredProperty("orderId", ToolSchema.string()).build(),
                (arguments, context) -> {
                    executions.incrementAndGet();
                    assertThat(arguments.getString("orderId")).isEqualTo("42");
                    return ToolResult.text("order-42 shipped");
                });
        Agent agent = Agent.builder().instructions("sys").tool(lookup).build();
        List<SessionEvent> events = new CopyOnWriteArrayList<>();
        AgentSession session = startManual(llm, null, agent, events);

        SpeechHandle handle = session.generateReply("question");
        awaitCondition(() -> llm.calls().size() == 1);
        ScriptedLlm.Call first = llm.calls().getFirst();
        first.emit(LlmChunk.text("Checking. "));
        first.emit(new LlmChunk("", List.of(
                new ToolCallDelta(0, "call-1", "lookup", "{\"order"))));
        first.emit(new LlmChunk("", List.of(
                new ToolCallDelta(0, "", "", "Id\":\"42\"}"))));
        first.complete();

        awaitCondition(() -> llm.calls().size() == 2);
        LlmRequest secondRequest = llm.calls().get(1).request();
        assertThat(secondRequest.chatContext().items()).containsExactly(
                ChatMessage.system("sys"),
                ChatMessage.user("question"),
                ChatMessage.assistant("Checking. "),
                new FunctionCallItem("call-1", "lookup", "{\"orderId\":\"42\"}"),
                new FunctionCallOutputItem("call-1", "order-42 shipped", false));
        assertThat(secondRequest.tools()).containsExactly(lookup);

        llm.calls().get(1).emit(LlmChunk.text("Order shipped"));
        llm.calls().get(1).complete();
        handle.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(handle.isInterrupted()).isFalse();
        assertThat(executions).hasValue(1);
        assertThat(session.chatContext().items()).containsExactly(
                ChatMessage.user("question"),
                ChatMessage.assistant("Checking. "),
                new FunctionCallItem("call-1", "lookup", "{\"orderId\":\"42\"}"),
                new FunctionCallOutputItem("call-1", "order-42 shipped", false),
                ChatMessage.assistant("Order shipped"));
        awaitCondition(() -> events.stream().anyMatch(event ->
                event instanceof SessionEvent.FunctionToolsExecuted executed
                        && executed.executions().size() == 1
                        && executed.executions().getFirst().callId().equals("call-1")
                        && executed.executions().getFirst().toolName().equals("lookup")
                        && executed.executions().getFirst().result()
                                instanceof ToolResult.TextOutput));
    }

    @Test
    void malformedMissingAndUnknownCallsAreRejectedBeforeExecutionAndFedBack() throws Exception {
        ScriptedLlm llm = new ScriptedLlm(clock);
        AtomicInteger executions = new AtomicInteger();
        Tool order = Tool.of(
                "order",
                "Order lookup",
                ToolSchema.builder().requiredProperty("orderId", ToolSchema.string()).build(),
                (arguments, context) -> {
                    executions.incrementAndGet();
                    return ToolResult.text("must not run");
                });
        Agent agent = Agent.builder().tool(order).build();
        AgentSession session = startManual(llm, null, agent, new CopyOnWriteArrayList<>());

        SpeechHandle handle = session.generateReply("question");
        awaitCondition(() -> llm.calls().size() == 1);
        llm.calls().getFirst().emit(new LlmChunk("", List.of(
                new ToolCallDelta(0, "bad-json", "order", "{"),
                new ToolCallDelta(1, "missing-field", "order", "{}"),
                new ToolCallDelta(2, "unknown-tool", "missing", "{}"))));
        llm.calls().getFirst().complete();

        awaitCondition(() -> llm.calls().size() == 2);
        List<ChatItem> items = llm.calls().get(1).request().chatContext().items();
        List<FunctionCallOutputItem> outputs = items.stream()
                .filter(FunctionCallOutputItem.class::isInstance)
                .map(FunctionCallOutputItem.class::cast)
                .toList();
        assertThat(executions).hasValue(0);
        assertThat(outputs).hasSize(3).allMatch(FunctionCallOutputItem::isError);
        assertThat(outputs.get(0).output()).contains("Invalid arguments");
        assertThat(outputs.get(1).output()).contains("orderId");
        assertThat(outputs.get(2).output()).contains("Unknown tool");

        llm.calls().get(1).emit(LlmChunk.text("recovered"));
        llm.calls().get(1).complete();
        handle.awaitDone().get(3, TimeUnit.SECONDS);
        assertThat(session.chatContext().items().getLast())
                .isEqualTo(ChatMessage.assistant("recovered"));
    }

    @Test
    void duplicateCallIdAcrossStepsExecutesSideEffectOnce() throws Exception {
        ScriptedLlm llm = new ScriptedLlm(clock);
        AtomicInteger executions = new AtomicInteger();
        Tool once = Tool.of("once", "Run once", (arguments, context) -> {
            executions.incrementAndGet();
            return ToolResult.text("done");
        });
        Agent agent = Agent.builder().tool(once).build();
        AgentSession session = startManual(llm, null, agent, new CopyOnWriteArrayList<>());

        SpeechHandle handle = session.generateReply("start");
        awaitCondition(() -> llm.calls().size() == 1);
        llm.calls().getFirst().emit(new LlmChunk("", List.of(
                new ToolCallDelta(0, "dup-id", "once", "{}"))));
        llm.calls().getFirst().complete();

        awaitCondition(() -> llm.calls().size() == 2);
        llm.calls().get(1).emit(new LlmChunk("", List.of(
                new ToolCallDelta(0, "dup-id", "once", "{}"))));
        llm.calls().get(1).complete();

        awaitCondition(() -> llm.calls().size() == 3);
        List<FunctionCallOutputItem> outputs = llm.calls().get(2).request()
                .chatContext().items().stream()
                .filter(FunctionCallOutputItem.class::isInstance)
                .map(FunctionCallOutputItem.class::cast)
                .toList();
        assertThat(outputs).hasSize(2);
        assertThat(outputs.get(0).isError()).isFalse();
        assertThat(outputs.get(1).isError()).isTrue();
        assertThat(outputs.get(1).output()).contains("Duplicate");

        llm.calls().get(2).emit(LlmChunk.text("finished"));
        llm.calls().get(2).complete();
        handle.awaitDone().get(3, TimeUnit.SECONDS);
        assertThat(executions).hasValue(1);
    }

    @Test
    void silentToolCommitsOutputWithoutSecondLlmCall() throws Exception {
        ScriptedLlm llm = new ScriptedLlm(clock);
        Tool silent = Tool.of("silent", "Silent", (arguments, context) ->
                ToolResult.silent("stored"));
        Agent agent = Agent.builder().tool(silent).build();
        List<SessionEvent> events = new CopyOnWriteArrayList<>();
        AgentSession session = startManual(llm, null, agent, events);

        SpeechHandle handle = session.generateReply("remember");
        awaitCondition(() -> llm.calls().size() == 1);
        llm.calls().getFirst().emit(new LlmChunk("", List.of(
                new ToolCallDelta(0, "call-silent", "silent", "{}"))));
        llm.calls().getFirst().complete();
        handle.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(handle.isInterrupted()).isFalse();
        assertThat(llm.calls()).hasSize(1);
        assertThat(session.chatContext().items()).containsExactly(
                ChatMessage.user("remember"),
                new FunctionCallItem("call-silent", "silent", "{}"),
                new FunctionCallOutputItem("call-silent", "stored", false));
        awaitCondition(() -> events.stream().anyMatch(event ->
                event instanceof SessionEvent.FunctionToolsExecuted));
    }

    @Test
    void bargeInDuringBlockedToolCancelsAndDiscardsPartialOutput() throws Exception {
        ScriptedLlm llm = new ScriptedLlm(clock);
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch cancelled = new CountDownLatch(1);
        Set<Thread> workers = ConcurrentHashMap.newKeySet();
        Tool blocking = Tool.of("blocking", "Blocking", (arguments, context) -> {
            workers.add(Thread.currentThread());
            context.cancellationToken().onCancel(cancelled::countDown);
            entered.countDown();
            awaitToolLatch(new CountDownLatch(1));
            return ToolResult.text("must-not-commit");
        });
        Agent agent = Agent.builder().tool(blocking).build();
        AgentSession session = startManual(llm, null, agent, new CopyOnWriteArrayList<>());

        SpeechHandle handle = session.generateReply("run");
        awaitCondition(() -> llm.calls().size() == 1);
        llm.calls().getFirst().emit(new LlmChunk("", List.of(
                new ToolCallDelta(0, "blocked-1", "blocking", "{}"))));
        llm.calls().getFirst().complete();
        assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();

        session.interrupt().get(3, TimeUnit.SECONDS);
        awaitCondition(() -> cancelled.getCount() == 0);
        handle.awaitDone().handle((ignored, failure) -> null).get(3, TimeUnit.SECONDS);
        assertThat(handle.isInterrupted()).isTrue();
        for (Thread worker : workers) {
            worker.join(TimeUnit.SECONDS.toMillis(3));
            assertThat(worker.isAlive()).isFalse();
        }
        assertThat(llm.calls()).hasSize(1);
        assertThat(session.chatContext().items())
                .noneMatch(FunctionCallOutputItem.class::isInstance);
    }

    @Test
    void maxToolStepsStopsLoopCleanlyWithRecoverableError() throws Exception {
        ScriptedLlm llm = new ScriptedLlm(clock);
        AtomicInteger executions = new AtomicInteger();
        Tool count = Tool.of("count", "Count", (arguments, context) -> {
            executions.incrementAndGet();
            return ToolResult.text("counted");
        });
        Agent agent = Agent.builder().tool(count).build();
        List<SessionEvent> events = new CopyOnWriteArrayList<>();
        AgentSession session = startManualWithOptions(
                SessionOptions.builder()
                        .turnMode(TurnMode.MANUAL)
                        .llm(llm)
                        .maxToolSteps(1)
                        .clock(clock),
                agent,
                events);

        SpeechHandle handle = session.generateReply("loop");
        awaitCondition(() -> llm.calls().size() == 1);
        llm.calls().getFirst().emit(new LlmChunk("", List.of(
                new ToolCallDelta(0, "c1", "count", "{}"))));
        llm.calls().getFirst().complete();

        awaitCondition(() -> llm.calls().size() == 2);
        llm.calls().get(1).emit(new LlmChunk("", List.of(
                new ToolCallDelta(0, "c2", "count", "{}"))));
        llm.calls().get(1).complete();
        handle.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(handle.isInterrupted()).isFalse();
        assertThat(llm.calls()).hasSize(2);
        assertThat(executions).hasValue(1);
        awaitCondition(() -> events.stream().anyMatch(event ->
                event instanceof SessionEvent.ErrorOccurred error
                        && error.error().getMessage() != null
                        && error.error().getMessage().contains("exhausted")));
        assertThat(session.chatContext().items().stream()
                .filter(FunctionCallItem.class::isInstance).count()).isEqualTo(2);
        assertThat(session.chatContext().items().stream()
                .filter(FunctionCallOutputItem.class::isInstance).count()).isEqualTo(1);
    }

    @Test
    void toolHandoffCommitsOutputSwitchesAgentHooksAndHandlesNextTurn() throws Exception {
        ScriptedLlm llmA = new ScriptedLlm(clock);
        ScriptedLlm llmB = new ScriptedLlm(clock);
        StubTts ttsA = new StubTts();
        StubTts ttsB = new StubTts();
        List<String> order = new CopyOnWriteArrayList<>();
        CountDownLatch bEntered = new CountDownLatch(1);
        Agent agentB = Agent.builder()
                .id("agent-b")
                .instructions("B")
                .llm(llmB)
                .tts(ttsB)
                .tool(Tool.of("be", "B tool", (arguments, context) -> ToolResult.text("b")))
                .onEnter(context -> {
                    order.add("b-enter");
                    bEntered.countDown();
                })
                .build();
        Agent agentA = Agent.builder()
                .id("agent-a")
                .instructions("A")
                .tts(ttsA)
                .tool(Tool.of("transfer", "Transfer", (arguments, context) ->
                        ToolResult.handoff(agentB, "transferring")))
                .onEnter(context -> order.add("a-enter"))
                .onExit(context -> order.add("a-exit"))
                .build();
        List<SessionEvent> events = new CopyOnWriteArrayList<>();
        AgentSession session = PipelineEngineTestSupport.session(SessionOptions.builder()
                .turnMode(TurnMode.MANUAL)
                .llm(llmA)
                .clock(clock)
                .build(), clock, sessions);
        session.onEvent(events::add);
        session.start(agentA, null,
                new PipelineEngineTestSupport.ImmediateAudioOutput(),
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();

        SpeechHandle oldHandle = session.generateReply("hello");
        awaitCondition(() -> llmA.calls().size() == 1);
        llmA.calls().getFirst().emit(new LlmChunk("", List.of(
                new ToolCallDelta(0, "call-transfer", "transfer", "{}"))));
        llmA.calls().getFirst().complete();
        assertThat(bEntered.await(3, TimeUnit.SECONDS)).isTrue();
        oldHandle.awaitDone().handle((ignored, failure) -> null).get(3, TimeUnit.SECONDS);

        assertThat(order).containsExactly("a-enter", "a-exit", "b-enter");
        assertThat(oldHandle.isInterrupted()).isTrue();
        assertThat(session.chatContext().items()).containsExactly(
                ChatMessage.user("hello"),
                new FunctionCallItem("call-transfer", "transfer", "{}"),
                new FunctionCallOutputItem("call-transfer", "transferring", false),
                new AgentHandoffItem("agent-a", "agent-b"));
        awaitCondition(() -> events.stream().anyMatch(event ->
                event instanceof SessionEvent.ConversationItemAdded added
                        && added.item() instanceof AgentHandoffItem));

        SpeechHandle next = session.generateReply("next");
        awaitCondition(() -> llmB.calls().size() == 1);
        LlmRequest nextRequest = llmB.calls().getFirst().request();
        assertThat(nextRequest.chatContext().items().getFirst())
                .isEqualTo(ChatMessage.system("B"));
        assertThat(nextRequest.tools())
                .extracting(Tool::name).containsExactly("be");
        llmB.calls().getFirst().emit(LlmChunk.text("from-b"));
        llmB.calls().getFirst().complete();
        next.awaitDone().get(3, TimeUnit.SECONDS);

        assertThat(session.chatContext().items().getLast())
                .isEqualTo(ChatMessage.assistant("from-b"));
        assertThat(ttsB.openCount).hasValue(1);
        assertThat(llmA.calls()).hasSize(1);
    }

    @Test
    void handoffReusesUnchangedSttAndVadStreamsAndReopensOverrides() throws Exception {
        ScriptedVad vad = new ScriptedVad(clock);
        ScriptedStt stt1 = new ScriptedStt(clock);
        StubTts tts = new StubTts();
        Llm llm = (request, token) -> AsyncStream.of(List.of(LlmChunk.text("ok")));
        FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);
        AgentSession session = PipelineEngineTestSupport.session(SessionOptions.builder()
                .turnMode(TurnMode.VAD)
                .vad(vad)
                .stt(stt1)
                .llm(llm)
                .tts(tts)
                .clock(clock)
                .build(), clock, sessions);
        session.start(Agent.builder().id("a").build(), input,
                new PipelineEngineTestSupport.ImmediateAudioOutput(),
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();
        awaitCondition(() -> vad.streams().size() == 1 && stt1.streams().size() == 1);

        session.updateAgent(Agent.builder().id("b").build()).join();
        assertThat(vad.streams()).hasSize(1);
        assertThat(stt1.streams()).hasSize(1);

        ScriptedStt stt2 = new ScriptedStt(clock);
        session.updateAgent(Agent.builder().id("c").stt(stt2).build()).join();
        awaitCondition(() -> stt2.streams().size() == 1);
        assertThat(vad.streams()).hasSize(1);
        assertThat(stt1.streams()).hasSize(1);

        Agent agentD = Agent.builder()
                .id("d")
                .stt(stt2)
                .sttNode((delegate, options, token) -> delegate.openStream(options, token))
                .build();
        session.updateAgent(agentD).join();
        awaitCondition(() -> stt2.streams().size() == 2);
        assertThat(vad.streams()).hasSize(1);
        assertThat(stt1.streams()).hasSize(1);
    }

    @Test
    void failedHandoffValidationRollsBackLeavingAgentAWorking() {
        AtomicReference<LlmRequest> lastRequest = new AtomicReference<>();
        Llm llm = (request, token) -> {
            lastRequest.set(request);
            return AsyncStream.of(List.of(LlmChunk.text("reply")));
        };
        Agent agentA = Agent.builder().id("agent-a").instructions("A").build();
        AgentSession session = PipelineEngineTestSupport.session(SessionOptions.builder()
                .turnMode(TurnMode.MANUAL)
                .llm(llm)
                .clock(clock)
                .build(), clock, sessions);
        session.start(agentA, null, null,
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();
        assertThat(session.generateReply("first").awaitDone().join()).isNull();

        Agent invalid = Agent.builder().id("agent-b").turnMode(TurnMode.EOU).build();
        assertThatThrownBy(() -> session.updateAgent(invalid))
                .isInstanceOf(AgentConfigurationException.class)
                .hasMessageContaining("turnDetector");

        SpeechHandle stillA = session.generateReply("still-a");
        stillA.awaitDone().join();
        assertThat(stillA.isInterrupted()).isFalse();
        assertThat(session.chatContext().items())
                .noneMatch(AgentHandoffItem.class::isInstance);
        assertThat(lastRequest.get().chatContext().items())
                .contains(ChatMessage.system("A"), ChatMessage.user("still-a"));
    }

    @Test
    void lateOldToolOutputNeverCorruptsNewAgentHistory() throws Exception {
        ScriptedLlm llmA = new ScriptedLlm(clock);
        Llm llmB = (request, token) -> AsyncStream.of(List.of(LlmChunk.text("from-b")));
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch releaseTool = new CountDownLatch(1);
        Set<Thread> workers = ConcurrentHashMap.newKeySet();
        Tool late = Tool.of("late", "Late", (arguments, context) -> {
            workers.add(Thread.currentThread());
            entered.countDown();
            awaitUninterruptibly(releaseTool);
            return ToolResult.text("LATE-OUTPUT");
        });
        Agent agentA = Agent.builder()
                .id("agent-a")
                .instructions("A")
                .llm(llmA)
                .tool(late)
                .build();
        Agent agentB = Agent.builder()
                .id("agent-b")
                .instructions("B")
                .llm(llmB)
                .build();
        AgentSession session = PipelineEngineTestSupport.session(SessionOptions.builder()
                .turnMode(TurnMode.MANUAL)
                .clock(clock)
                .build(), clock, sessions);
        session.start(agentA, null, null,
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();

        SpeechHandle old = session.generateReply("old");
        awaitCondition(() -> llmA.calls().size() == 1);
        llmA.calls().getFirst().emit(new LlmChunk("", List.of(
                new ToolCallDelta(0, "late-call", "late", "{}"))));
        llmA.calls().getFirst().complete();
        assertThat(entered.await(3, TimeUnit.SECONDS)).isTrue();

        session.updateAgent(agentB).join();
        assertThat(session.chatContext().items())
                .noneMatch(FunctionCallOutputItem.class::isInstance);
        assertThat(session.chatContext().items())
                .anyMatch(AgentHandoffItem.class::isInstance);

        releaseTool.countDown();
        for (Thread worker : workers) {
            worker.join(TimeUnit.SECONDS.toMillis(3));
            assertThat(worker.isAlive()).isFalse();
        }
        old.awaitDone().handle((ignored, failure) -> null).get(3, TimeUnit.SECONDS);
        SpeechHandle next = session.generateReply("next");
        next.awaitDone().get(3, TimeUnit.SECONDS);

        List<ChatItem> items = session.chatContext().items();
        assertThat(items).noneMatch(item -> item instanceof FunctionCallOutputItem output
                && output.output().contains("LATE-OUTPUT"));
        assertThat(items.getLast()).isEqualTo(ChatMessage.assistant("from-b"));
        assertThat(items.stream()
                .filter(ChatMessage.class::isInstance)
                .map(ChatMessage.class::cast)
                .filter(message -> message.role() == ChatRole.USER)
                .map(ChatMessage::content)
                .toList()).containsExactly("old", "next");
    }

    private AgentSession startManual(
            ScriptedLlm llm,
            Tts tts,
            Agent agent,
            List<SessionEvent> events) {
        return startManualWithOptions(
                SessionOptions.builder()
                        .turnMode(TurnMode.MANUAL)
                        .llm(llm)
                        .tts(tts)
                        .clock(clock),
                agent,
                events);
    }

    private AgentSession startManualWithOptions(
            SessionOptions.Builder builder,
            Agent agent,
            List<SessionEvent> events) {
        AgentSession session = PipelineEngineTestSupport.session(
                builder.clock(clock).build(), clock, sessions);
        session.onEvent(events::add);
        session.start(agent, null, null,
                new PipelineEngineTestSupport.ImmediateTextOutput()).join();
        return session;
    }

    private static void awaitCondition(Condition condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.evaluate() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(condition.evaluate()).isTrue();
    }

    private static void awaitToolLatch(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Tool wait interrupted");
        }
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean waiting = true;
        while (waiting) {
            try {
                latch.await();
                waiting = false;
            } catch (InterruptedException interrupted) {
                Thread.interrupted();
            }
        }
    }

    @FunctionalInterface
    private interface Condition {
        boolean evaluate();
    }

    /** Minimal TTS provider with observable open count and immediate end-of-events. */
    private static final class StubTts implements Tts {
        private final AtomicInteger openCount = new AtomicInteger();

        @Override
        public TtsStream openStream(TtsOptions options, CancellationToken cancellationToken) {
            openCount.incrementAndGet();
            return new TtsStream() {
                @Override
                public void pushText(String text) {
                }

                @Override
                public void flush() {
                }

                @Override
                public void endInput() {
                }

                @Override
                public AsyncStream<TtsEvent> events() {
                    return AsyncStream.empty();
                }

                @Override
                public void close() {
                }
            };
        }

        @Override
        public int sampleRate() {
            return 24_000;
        }

        @Override
        public int numChannels() {
            return 1;
        }
    }
}
