/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallOutputItem;
import io.github.kongweiguang.livekit.agents.internal.tools.ToolRunner;
import io.github.kongweiguang.livekit.agents.internal.tools.ToolRunner.AssemblyResult;
import io.github.kongweiguang.livekit.agents.internal.tools.ToolRunner.ExecutionBatch;
import io.github.kongweiguang.livekit.agents.internal.tools.ToolRunner.ToolCallAssembler;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.ToolCallDelta;
import io.github.kongweiguang.livekit.agents.tools.Tool;
import io.github.kongweiguang.livekit.agents.tools.ToolContext;
import io.github.kongweiguang.livekit.agents.tools.ToolError;
import io.github.kongweiguang.livekit.agents.tools.ToolResult;
import io.github.kongweiguang.livekit.agents.tools.ToolSchema;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class ToolRunnerTest {

    @Test
    void fragmentedDeltasReassembleInIndexOrder() {
        ToolCallAssembler assembler = new ToolRunner(Map.of(), null).newAssembler();
        assembler.accept(new LlmChunk("", List.of(
                new ToolCallDelta(1, "call-b", "beta", "{\"b\":"),
                new ToolCallDelta(0, "call-a", "alpha", "{\"a\":"))));
        assembler.accept(new LlmChunk("", List.of(
                new ToolCallDelta(0, "", "", "1}"),
                new ToolCallDelta(1, "", "", "2}"))));

        AssemblyResult result = assembler.finish();

        assertThat(result.calls()).containsExactly(
                new FunctionCallItem("call-a", "alpha", "{\"a\":1}"),
                new FunctionCallItem("call-b", "beta", "{\"b\":2}"));
        assertThat(result.errors()).isEmpty();
        assertThat(assembler.finish()).isSameAs(result);
        assertThatThrownBy(() -> assembler.accept(new ToolCallDelta(2, "{}")))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void missingToolNameIsIsolatedAndMissingArgumentsDefaultToEmptyObject() {
        ToolCallAssembler assembler = new ToolRunner(Map.of(), null).newAssembler();
        assembler.accept(new ToolCallDelta(0, "missing-name", "", ""));
        assembler.accept(new ToolCallDelta(1, "valid-call", "noop", ""));

        AssemblyResult result = assembler.finish();

        assertThat(result.calls()).containsExactly(
                new FunctionCallItem("valid-call", "noop", "{}"));
        assertThat(result.errors()).singleElement().satisfies(error -> {
            assertThat(error.callId()).isEqualTo("missing-name");
            assertThat(error.output()).contains("missing a tool name");
            assertThat(error.isError()).isTrue();
        });
    }

    @Test
    void conflictingIdentityFragmentsAreRejectedWithoutEscaping() {
        ToolCallAssembler assembler = new ToolRunner(Map.of(), null).newAssembler();
        assembler.accept(new ToolCallDelta(0, "call-a", "first", "{"));
        assembler.accept(new ToolCallDelta(0, "call-b", "second", "}"));

        AssemblyResult result = assembler.finish();

        assertThat(result.calls()).isEmpty();
        assertThat(result.errors()).singleElement().satisfies(error -> {
            assertThat(error.callId()).isEqualTo("call-a");
            assertThat(error.output()).contains("Conflicting callId");
            assertThat(error.isError()).isTrue();
        });
    }

    @Test
    void duplicateCallIdsExecuteSideEffectOnlyOnceAcrossAssemblyAndBatches() {
        AtomicInteger executions = new AtomicInteger();
        Tool tool = Tool.of("once", "Run once", (arguments, context) -> {
            executions.incrementAndGet();
            return ToolResult.text("done");
        });
        ToolRunner runner = runner(Map.of("once", tool));
        ToolCallAssembler assembler = runner.newAssembler();
        assembler.accept(new ToolCallDelta(0, "duplicate", "once", "{}"));
        assembler.accept(new ToolCallDelta(1, "duplicate", "once", "{}"));
        AssemblyResult assembled = assembler.finish();

        ExecutionBatch first = runner.execute(assembled.calls());
        ExecutionBatch repeated = runner.execute(
                List.of(new FunctionCallItem("duplicate", "once", "{}")));

        assertThat(assembled.calls()).hasSize(1);
        assertThat(assembled.errors()).singleElement()
                .satisfies(error -> assertThat(error.output()).contains("Duplicate"));
        assertThat(executions).hasValue(1);
        assertThat(first.outputs()).singleElement()
                .satisfies(output -> assertThat(output.isError()).isFalse());
        assertThat(repeated.outputs()).singleElement().satisfies(output -> {
            assertThat(output.output()).contains("Duplicate");
            assertThat(output.isError()).isTrue();
        });
        assertThat(repeated.replyRequired()).isTrue();
    }

    @Test
    void unknownToolReturnsModelVisibleErrorWithoutCrashing() {
        ToolRunner runner = runner(Map.of());

        ExecutionBatch batch = runner.execute(
                List.of(new FunctionCallItem("unknown-call", "missing", "{}")));

        assertThat(batch.outputs()).singleElement().satisfies(output -> {
            assertThat(output.callId()).isEqualTo("unknown-call");
            assertThat(output.output()).contains("Unknown tool 'missing'");
            assertThat(output.isError()).isTrue();
        });
        assertThat(batch.errors()).isEmpty();
        assertThat(batch.handoffAgent()).isEmpty();
        assertThat(batch.replyRequired()).isTrue();
    }

    @Test
    void malformedMissingAndMismatchedArgumentsNeverReachTool() {
        AtomicInteger executions = new AtomicInteger();
        ToolSchema schema = ToolSchema.builder()
                .stringProperty("orderId", true)
                .integerProperty("count", true)
                .build();
        Tool tool = Tool.of("order", "Order lookup", schema, (arguments, context) -> {
            executions.incrementAndGet();
            return ToolResult.silent();
        });
        ToolRunner runner = runner(Map.of("order", tool));

        ExecutionBatch batch = runner.execute(List.of(
                new FunctionCallItem("malformed", "order", "{"),
                new FunctionCallItem("missing", "order", "{\"count\":1}"),
                new FunctionCallItem("mismatch", "order", "{\"orderId\":7,\"count\":1}")));

        assertThat(executions).hasValue(0);
        assertThat(batch.outputs()).hasSize(3).allMatch(FunctionCallOutputItem::isError);
        assertThat(batch.outputs().get(0).output()).contains("Invalid arguments");
        assertThat(batch.outputs().get(1).output()).contains("orderId");
        assertThat(batch.outputs().get(2).output()).contains("arguments.orderId");
        assertThat(batch.errors()).isEmpty();
    }

    @Test
    void nestedSchemaArrayEnumAndAdditionalPropertiesAreValidatedBeforeExecution() {
        AtomicInteger executions = new AtomicInteger();
        ToolSchema nested = ToolSchema.builder().stringProperty("id", true).build();
        ToolSchema schema = ToolSchema.builder()
                .objectProperty("order", nested, true)
                .arrayProperty("tags", ToolSchema.string(), true)
                .enumProperty("status", List.of("NEW", "PAID"), true)
                .build();
        Tool tool = Tool.of("nested", "Nested validation", schema, (arguments, context) -> {
            executions.incrementAndGet();
            return ToolResult.silent();
        });
        ToolRunner runner = runner(Map.of("nested", tool));

        ExecutionBatch batch = runner.execute(List.of(
                new FunctionCallItem(
                        "valid", "nested",
                        "{\"order\":{\"id\":\"A\"},\"tags\":[\"x\"],\"status\":\"NEW\"}"),
                new FunctionCallItem(
                        "nested-missing", "nested",
                        "{\"order\":{},\"tags\":[],\"status\":\"NEW\"}"),
                new FunctionCallItem(
                        "array-mismatch", "nested",
                        "{\"order\":{\"id\":\"A\"},\"tags\":[1],\"status\":\"NEW\"}"),
                new FunctionCallItem(
                        "additional", "nested",
                        "{\"order\":{\"id\":\"A\"},\"tags\":[],\"status\":\"NEW\",\"extra\":true}")));

        assertThat(executions).hasValue(1);
        assertThat(batch.outputs().get(0).isError()).isFalse();
        assertThat(batch.outputs().subList(1, 4)).allMatch(FunctionCallOutputItem::isError);
        assertThat(batch.outputs().get(1).output()).contains("id");
        assertThat(batch.outputs().get(2).output()).contains("tags[0]");
        assertThat(batch.outputs().get(3).output()).contains("extra");
    }

    @Test
    void parallelToolsFinishOutOfOrderButOutputsKeepCallOrder() throws Exception {
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch secondFinished = new CountDownLatch(1);
        Tool first = Tool.of("first", "First", (arguments, context) -> {
            awaitToolLatch(releaseFirst);
            return ToolResult.text("first-output");
        });
        Tool second = Tool.of("second", "Second", (arguments, context) -> {
            secondFinished.countDown();
            return ToolResult.text("second-output");
        });
        ToolRunner runner = runner(Map.of("first", first, "second", second));
        CompletableFuture<ExecutionBatch> future = runVirtual(() -> runner.execute(List.of(
                new FunctionCallItem("call-first", "first", "{}"),
                new FunctionCallItem("call-second", "second", "{}"))));

        try {
            assertThat(secondFinished.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(future).isNotDone();
        } finally {
            releaseFirst.countDown();
        }
        ExecutionBatch batch = future.get(1, TimeUnit.SECONDS);

        assertThat(batch.outputs()).extracting(FunctionCallOutputItem::callId)
                .containsExactly("call-first", "call-second");
        assertThat(batch.outputs()).extracting(FunctionCallOutputItem::output)
                .containsExactly("first-output", "second-output");
    }

    @Test
    void toolContextCarriesSessionUserdataAndVirtualTaskCancellation() {
        AgentSession session = new AgentSession(SessionOptions.builder()
                .turnMode(TurnMode.MANUAL)
                .sessionCloseTimeout(Duration.ofSeconds(1))
                .build());
        try {
            session.userdata().put("key", "value");
            AtomicReference<ToolContext> captured = new AtomicReference<>();
            AtomicReference<Thread> executionThread = new AtomicReference<>();
            Tool tool = Tool.of("context", "Context", (arguments, context) -> {
                captured.set(context);
                executionThread.set(Thread.currentThread());
                return ToolResult.silent();
            });
            ToolRunner runner = new ToolRunner(Map.of("context", tool), session);

            ExecutionBatch batch = runner.execute(
                    List.of(new FunctionCallItem("context-call", "context", "{}")));

            assertThat(batch.outputs().getFirst().isError()).isFalse();
            ToolContext context = captured.get();
            assertThat(context.callId()).isEqualTo("context-call");
            assertThat(context.toolName()).isEqualTo("context");
            assertThat(context.session()).isSameAs(session);
            assertThat(context.userdata()).isSameAs(session.userdata());
            assertThat(context.userdata()).containsEntry("key", "value");
            assertThat(context.cancellationToken()).isNotNull();
            assertThat(executionThread.get().isVirtual()).isTrue();
        } finally {
            session.close();
        }
    }

    @Test
    void errorResultsToolErrorsAndUnexpectedExceptionsHaveDistinctHandling() {
        ToolError toolError = new ToolError("model correction", true);
        RuntimeException unexpected = new RuntimeException("sensitive detail");
        ToolSchema schema = ToolSchema.builder().stringProperty("kind", true).build();
        Tool tool = Tool.of("failure", "Failure", schema, (arguments, context) -> {
            return switch (arguments.getString("kind")) {
                case "result" -> ToolResult.error("retryable result", true);
                case "tool" -> throw toolError;
                default -> throw unexpected;
            };
        });
        ToolRunner runner = runner(Map.of("failure", tool));

        ExecutionBatch batch = runner.execute(List.of(
                new FunctionCallItem("result", "failure", "{\"kind\":\"result\"}"),
                new FunctionCallItem("tool", "failure", "{\"kind\":\"tool\"}"),
                new FunctionCallItem("unexpected", "failure", "{\"kind\":\"other\"}")));

        assertThat(batch.outputs()).hasSize(3).allMatch(FunctionCallOutputItem::isError);
        assertThat(batch.outputs().get(0).output()).isEqualTo("retryable result");
        assertThat(batch.outputs().get(1).output()).isEqualTo("model correction");
        assertThat(batch.outputs().get(2).output())
                .contains("internal error")
                .doesNotContain("sensitive detail");
        assertThat(batch.errors()).containsExactly(unexpected);
        assertThat(batch.replyRequired()).isTrue();
    }

    @Test
    void fatalErrorPropagatesInsteadOfBecomingToolOutput() {
        AssertionError fatal = new AssertionError("fatal test failure");
        Tool tool = Tool.of("fatal", "Fatal", (arguments, context) -> {
            throw fatal;
        });
        ToolRunner runner = runner(Map.of("fatal", tool));

        assertThatThrownBy(() -> runner.execute(
                List.of(new FunctionCallItem("fatal-call", "fatal", "{}"))))
                .isSameAs(fatal);
    }

    @Test
    void silentAndMixedResultsComputeReplyRequired() {
        Tool silent = Tool.of("silent", "Silent", (arguments, context) ->
                ToolResult.silent("stored"));
        Tool normal = Tool.of("normal", "Normal", (arguments, context) ->
                ToolResult.text("answer"));
        ToolRunner silentRunner = runner(Map.of("silent", silent));
        ToolRunner mixedRunner = runner(Map.of("silent", silent, "normal", normal));

        ExecutionBatch silentBatch = silentRunner.execute(List.of(
                new FunctionCallItem("silent-1", "silent", "{}"),
                new FunctionCallItem("silent-2", "silent", "{}")));
        ExecutionBatch mixedBatch = mixedRunner.execute(List.of(
                new FunctionCallItem("silent-3", "silent", "{}"),
                new FunctionCallItem("normal-1", "normal", "{}")));

        assertThat(silentBatch.replyRequired()).isFalse();
        assertThat(silentBatch.outputs()).allMatch(output -> !output.isError());
        assertThat(mixedBatch.replyRequired()).isTrue();
    }

    @Test
    void handoffWinnerIsFirstInputEvenWhenSecondFinishesFirst() throws Exception {
        Agent firstAgent = Agent.builder().id("first-agent").build();
        Agent secondAgent = Agent.builder().id("second-agent").build();
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch secondFinished = new CountDownLatch(1);
        Tool first = Tool.of("first-handoff", "First handoff", (arguments, context) -> {
            awaitToolLatch(releaseFirst);
            return ToolResult.handoff(firstAgent, "first handoff");
        });
        Tool second = Tool.of("second-handoff", "Second handoff", (arguments, context) -> {
            secondFinished.countDown();
            return ToolResult.handoff(secondAgent, "second handoff");
        });
        ToolRunner runner = runner(Map.of(
                "first-handoff", first, "second-handoff", second));
        CompletableFuture<ExecutionBatch> future = runVirtual(() -> runner.execute(List.of(
                new FunctionCallItem("handoff-first", "first-handoff", "{}"),
                new FunctionCallItem("handoff-second", "second-handoff", "{}"))));

        try {
            assertThat(secondFinished.await(1, TimeUnit.SECONDS)).isTrue();
            assertThat(future).isNotDone();
        } finally {
            releaseFirst.countDown();
        }
        ExecutionBatch batch = future.get(1, TimeUnit.SECONDS);

        assertThat(batch.handoffAgent().orElseThrow()).isSameAs(firstAgent);
        assertThat(batch.outputs()).extracting(FunctionCallOutputItem::callId)
                .containsExactly("handoff-first", "handoff-second");
        assertThat(batch.outputs()).extracting(FunctionCallOutputItem::output)
                .containsExactly("first handoff", "second handoff");
        assertThat(batch.replyRequired()).isTrue();
    }

    @Test
    void cancellationInterruptsAllToolsAndLeavesNoSurvivingWorkers() throws Exception {
        CancellationToken.Source parent = CancellationToken.source();
        CountDownLatch entered = new CountDownLatch(2);
        CountDownLatch cancelled = new CountDownLatch(2);
        Set<Thread> workers = ConcurrentHashMap.newKeySet();
        Tool blocking = Tool.of("blocking", "Blocking", (arguments, context) -> {
            workers.add(Thread.currentThread());
            context.cancellationToken().onCancel(cancelled::countDown);
            entered.countDown();
            awaitToolLatch(new CountDownLatch(1));
            return ToolResult.text("must not be committed");
        });
        ToolRunner runner = runner(Map.of("blocking", blocking));
        CompletableFuture<ExecutionBatch> future = runVirtual(() -> runner.execute(List.of(
                new FunctionCallItem("blocked-1", "blocking", "{}"),
                new FunctionCallItem("blocked-2", "blocking", "{}")), parent));

        try {
            assertThat(entered.await(1, TimeUnit.SECONDS)).isTrue();
            parent.cancel();
            assertThat(cancelled.await(1, TimeUnit.SECONDS)).isTrue();
            assertThatThrownBy(() -> future.get(1, TimeUnit.SECONDS))
                    .isInstanceOf(CancellationException.class);
        } finally {
            parent.cancel();
        }

        assertThat(workers).hasSize(2);
        assertTerminated(workers);
    }

    @Test
    void stepBudgetRejectsExhaustionAndInvalidLimits() {
        assertThatCode(() -> ToolRunner.checkStepBudget(0, 2)).doesNotThrowAnyException();
        assertThatCode(() -> ToolRunner.checkStepBudget(1, 2)).doesNotThrowAnyException();
        assertThatThrownBy(() -> ToolRunner.checkStepBudget(2, 2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("exhausted");
        assertThatThrownBy(() -> ToolRunner.checkStepBudget(-1, 2))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ToolRunner.checkStepBudget(0, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /** Creates an isolated headless runner with mutable invocation userdata. */
    private static ToolRunner runner(Map<String, Tool> tools) {
        return new ToolRunner(tools, null, new ConcurrentHashMap<>());
    }

    /** Runs a blocking execute call on a virtual thread so tests can control synchronization. */
    private static <T> CompletableFuture<T> runVirtual(Callable<T> action) {
        CompletableFuture<T> future = new CompletableFuture<>();
        Thread.ofVirtual().start(() -> {
            try {
                future.complete(action.call());
            } catch (Throwable failure) {
                future.completeExceptionally(failure);
            }
        });
        return future;
    }

    /** Converts tool-thread interruption into cancellation rather than using timing-based waits. */
    private static void awaitToolLatch(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new CancellationException("Tool wait interrupted");
        }
    }

    /** Bounds thread termination checks without sleeps and fails if any worker remains alive. */
    private static void assertTerminated(Set<Thread> workers) throws InterruptedException {
        for (Thread worker : workers) {
            worker.join(1_000);
            assertThat(worker.isAlive()).as("worker %s", worker.getName()).isFalse();
        }
    }
}
