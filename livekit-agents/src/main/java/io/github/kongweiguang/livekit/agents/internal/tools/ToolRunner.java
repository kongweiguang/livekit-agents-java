/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.tools;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallOutputItem;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.json.InternalJson;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Llm.ToolCallDelta;
import io.github.kongweiguang.livekit.agents.tools.Tool;
import io.github.kongweiguang.livekit.agents.tools.ToolArguments;
import io.github.kongweiguang.livekit.agents.tools.ToolContext;
import io.github.kongweiguang.livekit.agents.tools.ToolError;
import io.github.kongweiguang.livekit.agents.tools.ToolResult;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Assembles, validates, and concurrently executes one session's model-requested tool calls. */
public final class ToolRunner {
    private static final Logger LOGGER = LoggerFactory.getLogger(ToolRunner.class);
    private static final Duration CANCELLATION_DRAIN_TIMEOUT = Duration.ofSeconds(1);
    private static final String MISSING_ARGUMENTS = "{}";

    private final Map<String, Tool> tools;
    private final AgentSession session;
    private final Map<String, Object> userdata;
    private final Set<String> claimedCallIds = ConcurrentHashMap.newKeySet();

    /**
     * Creates a runner using the session's mutable userdata map.
     *
     * <p>A null session is supported for headless tests; production wiring should always supply the
     * owning session. The explicit-userdata constructor is preferable for isolated headless runs.
     */
    public ToolRunner(Map<String, Tool> tools, AgentSession session) {
        this(tools, session, session == null ? new ConcurrentHashMap<>() : session.userdata());
    }

    /** Creates a runner with an immutable tool lookup and invocation-scoped context values. */
    public ToolRunner(
            Map<String, Tool> tools, AgentSession session, Map<String, Object> userdata) {
        Objects.requireNonNull(tools, "tools");
        Map<String, Tool> copy = new LinkedHashMap<>();
        tools.forEach((name, tool) -> {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("Tool names must not be blank");
            }
            copy.put(name, Objects.requireNonNull(tool, "tool for " + name));
        });
        this.tools = Collections.unmodifiableMap(copy);
        this.session = session;
        this.userdata = Objects.requireNonNull(userdata, "userdata");
    }

    /** Creates independent assembly state for one LLM response. */
    public ToolCallAssembler newAssembler() {
        return new ToolCallAssembler();
    }

    /** Executes calls without external cancellation. */
    public ExecutionBatch execute(List<FunctionCallItem> calls) {
        return execute(calls, CancellationToken.none());
    }

    /**
     * Validates every call before starting any tool, then runs all valid calls concurrently.
     *
     * <p>Call IDs are claimed atomically across batches so a repeated ID cannot execute an external
     * side effect twice. Every input position retains one outcome; duplicate and invalid calls get a
     * model-visible error instead of shifting subsequent outputs. Cancellation discards the entire
     * batch and never exposes partial interrupted output.
     */
    public ExecutionBatch execute(
            List<FunctionCallItem> calls, CancellationToken cancellationToken) {
        List<FunctionCallItem> input = List.copyOf(Objects.requireNonNull(calls, "calls"));
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        cancellationToken.throwIfCancelled();

        AtomicReferenceArray<Outcome> outcomes = new AtomicReferenceArray<>(input.size());
        List<PreparedCall> prepared = new ArrayList<>();
        for (int index = 0; index < input.size(); index++) {
            FunctionCallItem call = input.get(index);
            if (!claimedCallIds.add(call.callId())) {
                outcomes.set(index, Outcome.error(
                        call.callId(), "Duplicate tool callId '" + call.callId() + "' was ignored"));
                continue;
            }

            Tool tool = tools.get(call.name());
            if (tool == null) {
                outcomes.set(index, Outcome.error(
                        call.callId(), "Unknown tool '" + call.name() + "'"));
                continue;
            }

            try {
                ToolArguments arguments = ToolArguments.of(call.argumentsJson());
                Map<String, Object> values = InternalJson.parseObject(call.argumentsJson());
                Map<String, Object> schema = InternalJson.parseObject(tool.schema().toJsonSchema());
                validateValue(values, schema, "arguments");
                prepared.add(new PreparedCall(index, call, tool, arguments));
            } catch (IllegalArgumentException invalidArguments) {
                outcomes.set(index, Outcome.error(
                        call.callId(),
                        "Invalid arguments for tool '" + call.name() + "': "
                                + safeMessage(invalidArguments, "Invalid JSON arguments")));
            } catch (Throwable failure) {
                if (failure instanceof Error error) {
                    throw error;
                }
                if (failure instanceof CancellationException cancelled) {
                    throw cancelled;
                }
                LOGGER.warn("Unable to prepare tool '{}' call '{}'", call.name(), call.callId(), failure);
                outcomes.set(index, Outcome.unexpected(call, failure));
            }
        }

        cancellationToken.throwIfCancelled();
        if (prepared.isEmpty()) {
            ExecutionBatch batch = buildBatch(outcomes);
            cancellationToken.throwIfCancelled();
            return batch;
        }
        return executePrepared(prepared, outcomes, cancellationToken);
    }

    /**
     * Rejects the next tool iteration after {@code maxToolSteps} zero-based steps are consumed.
     *
     * <p>The caller invokes this before each tool loop iteration; step zero is therefore allowed
     * when the limit is one, while step one is exhausted.
     */
    public static void checkStepBudget(int currentStep, int maxToolSteps) {
        if (currentStep < 0) {
            throw new IllegalArgumentException("currentStep must not be negative");
        }
        if (maxToolSteps <= 0) {
            throw new IllegalArgumentException("maxToolSteps must be positive");
        }
        if (currentStep >= maxToolSteps) {
            throw new IllegalStateException(
                    "Tool step budget exhausted: " + currentStep + " >= " + maxToolSteps);
        }
    }

    /** Starts all prepared calls and resolves their outcomes only after ordered task drainage. */
    private ExecutionBatch executePrepared(
            List<PreparedCall> prepared,
            AtomicReferenceArray<Outcome> outcomes,
            CancellationToken parent) {
        CancellationToken.Source batchToken = CancellationToken.source();
        CompletableFuture<Void> cancellationSignal = new CompletableFuture<>();
        CancellationToken.Registration parentRegistration = parent.onCancel(batchToken::cancel);
        CancellationToken.Registration signalRegistration = batchToken.onCancel(() ->
                cancellationSignal.completeExceptionally(
                        new CancellationException("Tool execution cancelled")));
        TaskGroup group = new TaskGroup("tool-runner", batchToken);
        List<TaskGroup.Task> tasks = new ArrayList<>(prepared.size());
        AtomicReferenceArray<Thread> workers = new AtomicReferenceArray<>(outcomes.length());
        AtomicReference<Throwable> fatalFailure = new AtomicReference<>();
        ExecutionBatch batch = null;
        Throwable failure = null;

        try {
            for (PreparedCall call : prepared) {
                batchToken.throwIfCancelled();
                tasks.add(group.spawn("call-" + call.inputIndex(), token -> runTool(
                        call, outcomes, workers, batchToken, token, fatalFailure)));
            }
            awaitTasks(tasks, cancellationSignal);
            if (fatalFailure.get() != null) {
                throw propagate(fatalFailure.get());
            }
            batchToken.throwIfCancelled();
            if (!joinWorkers(workers, newDrainDeadline())) {
                throw new IllegalStateException("Completed tool workers did not terminate");
            }
            batchToken.throwIfCancelled();
            batch = buildBatch(outcomes);
        } catch (Throwable thrown) {
            failure = thrown;
        }

        Throwable fatal = fatalFailure.get();
        if (fatal instanceof Error error) {
            if (failure != null && failure != fatal) {
                fatal.addSuppressed(failure);
            }
            failure = fatal;
        } else if (failure == null && fatal != null) {
            failure = fatal;
        }

        boolean drained = false;
        long cleanupDeadline = newDrainDeadline();
        try {
            // A bounded worker-based drain avoids running arbitrary cancellation hooks on this thread.
            drained = group.closeAndAwait(remaining(cleanupDeadline));
            if (drained) {
                // TaskGroup removes tasks just before thread exit; join closes that small visibility race.
                drained = joinWorkers(workers, cleanupDeadline);
            }
        } catch (Throwable cleanupFailure) {
            if (failure == null) {
                failure = cleanupFailure;
            } else {
                failure.addSuppressed(cleanupFailure);
            }
        } finally {
            parentRegistration.close();
            signalRegistration.close();
        }

        if (!drained) {
            IllegalStateException leaked = new IllegalStateException(
                    "Tool tasks did not drain; live tasks: " + group.liveTaskCount());
            if (failure == null) {
                failure = leaked;
            } else {
                failure.addSuppressed(leaked);
            }
        }
        if (failure != null) {
            throw propagate(failure);
        }

        // This is the batch's commit linearization point; earlier cancellation cannot leak output.
        batchToken.throwIfCancelled();
        parent.throwIfCancelled();
        return Objects.requireNonNull(batch, "batch");
    }

    /** Waits for either complete task drainage or prompt cancellation notification. */
    private static void awaitTasks(
            List<TaskGroup.Task> tasks, CompletableFuture<Void> cancellationSignal) {
        CompletableFuture<?>[] completions = tasks.stream()
                .map(TaskGroup.Task::completion)
                .toArray(CompletableFuture<?>[]::new);
        CompletableFuture<Void> allTasks = CompletableFuture.allOf(completions);
        try {
            CompletableFuture.anyOf(allTasks, cancellationSignal).join();
        } catch (CompletionException wrapped) {
            Throwable cause = wrapped.getCause() == null ? wrapped : wrapped.getCause();
            throw propagate(cause);
        }
    }

    /**
     * Joins owned workers after task completion so normal cleanup cannot cancel finished tool hooks.
     *
     * <p>The deadline bounds only JVM thread termination, never tool execution. Interruption is
     * surfaced as cancellation and the caller's interrupt status is preserved.
     */
    private static boolean joinWorkers(AtomicReferenceArray<Thread> workers, long deadline) {
        for (int index = 0; index < workers.length(); index++) {
            Thread worker = workers.get(index);
            if (worker == null) {
                continue;
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0) {
                if (worker.isAlive()) {
                    return false;
                }
                continue;
            }
            try {
                if (!worker.join(Duration.ofNanos(remaining))) {
                    return false;
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new CancellationException("Interrupted while draining tool workers");
            }
        }
        return true;
    }

    /** Returns a nanoTime-based deadline for the bounded cleanup path. */
    private static long newDrainDeadline() {
        return System.nanoTime() + CANCELLATION_DRAIN_TIMEOUT.toNanos();
    }

    /** Converts the remaining deadline to a non-negative duration for TaskGroup. */
    private static Duration remaining(long deadline) {
        return Duration.ofNanos(Math.max(0, deadline - System.nanoTime()));
    }

    /** Executes one tool while containing expected failures and fencing cancelled results. */
    private void runTool(
            PreparedCall prepared,
            AtomicReferenceArray<Outcome> outcomes,
            AtomicReferenceArray<Thread> workers,
            CancellationToken.Source batchToken,
            CancellationToken taskToken,
            AtomicReference<Throwable> fatalFailure) {
        FunctionCallItem call = prepared.call();
        workers.set(prepared.inputIndex(), Thread.currentThread());
        try {
            batchToken.throwIfCancelled();
            taskToken.throwIfCancelled();
            ToolContext context = new InvocationContext(
                    call.callId(), call.name(), session, taskToken, userdata);
            ToolResult result = Objects.requireNonNull(
                    prepared.tool().execute(prepared.arguments(), context), "tool result");
            batchToken.throwIfCancelled();
            taskToken.throwIfCancelled();
            outcomes.set(prepared.inputIndex(), Outcome.from(call, result));
        } catch (CancellationException cancelled) {
            cancelBatch(batchToken, fatalFailure, cancelled);
            throw cancelled;
        } catch (Error error) {
            cancelBatch(batchToken, fatalFailure, error);
            throw error;
        } catch (ToolError toolError) {
            if (batchToken.isCancelled() || taskToken.isCancelled()) {
                CancellationException cancelled = new CancellationException("Tool execution cancelled");
                cancelBatch(batchToken, fatalFailure, cancelled);
                throw cancelled;
            }
            outcomes.set(prepared.inputIndex(), Outcome.error(
                    call.callId(), safeMessage(toolError, "Tool call failed")));
        } catch (Throwable unexpected) {
            if (batchToken.isCancelled() || taskToken.isCancelled()) {
                CancellationException cancelled = new CancellationException("Tool execution cancelled");
                cancelBatch(batchToken, fatalFailure, cancelled);
                throw cancelled;
            }
            LOGGER.warn("Tool '{}' call '{}' failed unexpectedly",
                    call.name(), call.callId(), unexpected);
            outcomes.set(prepared.inputIndex(), Outcome.unexpected(call, unexpected));
        }
    }

    /** Cancels sibling work without allowing a cancellation hook to mask the original failure. */
    private static void cancelBatch(
            CancellationToken.Source batchToken,
            AtomicReference<Throwable> fatalFailure,
            Throwable failure) {
        fatalFailure.compareAndSet(null, failure);
        try {
            batchToken.cancel();
        } catch (Throwable cancellationFailure) {
            failure.addSuppressed(cancellationFailure);
        }
    }

    /** Converts outcomes in input order, making handoff arbitration independent of thread timing. */
    private static ExecutionBatch buildBatch(AtomicReferenceArray<Outcome> outcomes) {
        List<FunctionCallOutputItem> outputs = new ArrayList<>(outcomes.length());
        List<ToolResult> results = new ArrayList<>(outcomes.length());
        List<Throwable> errors = new ArrayList<>();
        Agent handoff = null;
        String handoffCallId = null;
        boolean replyRequired = false;
        for (int index = 0; index < outcomes.length(); index++) {
            Outcome outcome = outcomes.get(index);
            if (outcome == null) {
                throw new IllegalStateException("Missing tool outcome at index " + index);
            }
            outputs.add(outcome.output());
            results.add(outcome.result());
            replyRequired |= outcome.replyRequired();
            if (outcome.unexpected() != null) {
                errors.add(outcome.unexpected());
            }
            if (outcome.handoff() != null) {
                if (handoff == null) {
                    handoff = outcome.handoff();
                    handoffCallId = outcome.output().callId();
                } else {
                    LOGGER.warn(
                            "Multiple tool handoffs requested; keeping call '{}' and ignoring call '{}'",
                            handoffCallId, outcome.output().callId());
                }
            }
        }
        return new ExecutionBatch(
                outputs, results, Optional.ofNullable(handoff), replyRequired, errors);
    }

    /** Validates the supported JSON Schema keywords recursively before user code is invoked. */
    private static void validateValue(Object value, Map<String, Object> schema, String path) {
        Object type = schema.get("type");
        if (type != null && !matchesType(value, type, path)) {
            throw new IllegalArgumentException(
                    path + " must be " + typeName(type) + " but was " + jsonType(value));
        }

        Object enumValues = schema.get("enum");
        if (enumValues != null) {
            if (!(enumValues instanceof List<?> choices) || !enumContains(choices, value)) {
                throw new IllegalArgumentException(path + " is not one of the allowed values");
            }
        }

        if (value instanceof Map<?, ?>) {
            @SuppressWarnings("unchecked")
            Map<String, Object> object = (Map<String, Object>) value;
            validateObject(object, schema, path);
        }
        if (value instanceof List<?> array && schema.get("items") != null) {
            Map<String, Object> itemSchema = asObject(schema.get("items"), path + ".items");
            for (int index = 0; index < array.size(); index++) {
                validateValue(array.get(index), itemSchema, path + "[" + index + "]");
            }
        }
    }

    /** Validates required, named, and additional object properties in deterministic order. */
    private static void validateObject(
            Map<String, Object> value, Map<String, Object> schema, String path) {
        Object required = schema.get("required");
        if (required != null && !(required instanceof List<?>)) {
            throw new IllegalArgumentException(path + " schema required must be an array");
        }
        if (required instanceof List<?> names) {
            for (Object name : names) {
                if (!(name instanceof String property)) {
                    throw new IllegalArgumentException(path + " schema required names must be strings");
                }
                if (!value.containsKey(property)) {
                    throw new IllegalArgumentException(
                            "Missing required property '" + property + "' at " + path);
                }
            }
        }

        Map<String, Object> properties = schema.get("properties") == null
                ? Map.of()
                : asObject(schema.get("properties"), path + ".properties");
        for (Map.Entry<String, Object> property : properties.entrySet()) {
            if (value.containsKey(property.getKey())) {
                validateValue(
                        value.get(property.getKey()),
                        asObject(property.getValue(), path + ".properties." + property.getKey()),
                        path + "." + property.getKey());
            }
        }

        Object additional = schema.get("additionalProperties");
        if (additional != null && !(additional instanceof Boolean)
                && !(additional instanceof Map<?, ?>)) {
            throw new IllegalArgumentException(
                    path + " schema additionalProperties must be boolean or an object");
        }
        for (String name : value.keySet()) {
            if (properties.containsKey(name)) {
                continue;
            }
            if (Boolean.FALSE.equals(additional)) {
                throw new IllegalArgumentException("Unknown property '" + name + "' at " + path);
            }
            if (additional instanceof Map<?, ?>) {
                validateValue(
                        value.get(name),
                        asObject(additional, path + ".additionalProperties"),
                        path + "." + name);
            }
        }
    }

    /** Matches the JSON types emitted by {@link ToolSchema}, including nullable type arrays. */
    private static boolean matchesType(Object value, Object type, String path) {
        if (type instanceof String name) {
            return matchesSingleType(value, name, path);
        }
        if (type instanceof List<?> names) {
            for (Object name : names) {
                if (!(name instanceof String text)) {
                    throw new IllegalArgumentException(path + " schema type names must be strings");
                }
                if (matchesSingleType(value, text, path)) {
                    return true;
                }
            }
            return false;
        }
        throw new IllegalArgumentException(path + " schema type must be a string or an array");
    }

    /** Implements one JSON Schema type without relying on Jackson data binding. */
    private static boolean matchesSingleType(Object value, String type, String path) {
        return switch (type) {
            case "object" -> value instanceof Map<?, ?>;
            case "array" -> value instanceof List<?>;
            case "string" -> value instanceof String;
            case "integer" -> value instanceof Number number && isInteger(number);
            case "number" -> value instanceof Number number && isFinite(number);
            case "boolean" -> value instanceof Boolean;
            case "null" -> value == null;
            default -> throw new IllegalArgumentException(
                    path + " uses unsupported schema type '" + type + "'");
        };
    }

    /** Accepts mathematically integral JSON numbers while rejecting fractional values. */
    private static boolean isInteger(Number number) {
        try {
            return new BigDecimal(number.toString()).stripTrailingZeros().scale() <= 0;
        } catch (NumberFormatException invalidNumber) {
            return false;
        }
    }

    /** Rejects non-finite floating-point values even if a parser extension accepts them. */
    private static boolean isFinite(Number number) {
        if (number instanceof Double doubleValue) {
            return Double.isFinite(doubleValue);
        }
        if (number instanceof Float floatValue) {
            return Float.isFinite(floatValue);
        }
        return true;
    }

    /** Compares enum values numerically when necessary so 1 and 1.0 have JSON semantics. */
    private static boolean enumContains(List<?> choices, Object value) {
        for (Object choice : choices) {
            if (Objects.equals(choice, value)) {
                return true;
            }
            if (choice instanceof Number left && value instanceof Number right) {
                try {
                    if (new BigDecimal(left.toString()).compareTo(
                            new BigDecimal(right.toString())) == 0) {
                        return true;
                    }
                } catch (NumberFormatException ignored) {
                    // Non-standard numbers simply do not match this enum candidate.
                }
            }
        }
        return false;
    }

    /** Casts Jackson's string-keyed objects while rejecting invalid hand-written schemas. */
    @SuppressWarnings("unchecked")
    private static Map<String, Object> asObject(Object value, String path) {
        if (!(value instanceof Map<?, ?>)) {
            throw new IllegalArgumentException(path + " schema must be an object");
        }
        return (Map<String, Object>) value;
    }

    /** Produces a stable schema description for model-visible validation errors. */
    private static String typeName(Object type) {
        return type instanceof List<?> ? type.toString() : String.valueOf(type);
    }

    /** Describes JSON values without exposing implementation class names to the model. */
    private static String jsonType(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof Map<?, ?>) {
            return "object";
        }
        if (value instanceof List<?>) {
            return "array";
        }
        if (value instanceof String) {
            return "string";
        }
        if (value instanceof Boolean) {
            return "boolean";
        }
        if (value instanceof Number) {
            return "number";
        }
        return value.getClass().getSimpleName();
    }

    /** Supplies a non-null model message without leaking an unexpected exception's details. */
    private static String safeMessage(Throwable failure, String fallback) {
        String message = failure.getMessage();
        return message == null || message.isBlank() ? fallback : message;
    }

    /** Preserves runtime failures and fatal errors while wrapping impossible checked throwables. */
    private static RuntimeException propagate(Throwable failure) {
        if (failure instanceof RuntimeException runtime) {
            return runtime;
        }
        if (failure instanceof Error error) {
            throw error;
        }
        return new IllegalStateException("Tool execution failed", failure);
    }

    /** One validated call and its original input position. */
    private record PreparedCall(
            int inputIndex, FunctionCallItem call, Tool tool, ToolArguments arguments) {
    }

    /** Invocation context whose cancellation token belongs to the owned virtual-thread task. */
    private record InvocationContext(
            String callId,
            String toolName,
            AgentSession session,
            CancellationToken cancellationToken,
            Map<String, Object> userdata) implements ToolContext {
        private InvocationContext {
            Objects.requireNonNull(callId, "callId");
            Objects.requireNonNull(toolName, "toolName");
            Objects.requireNonNull(cancellationToken, "cancellationToken");
            Objects.requireNonNull(userdata, "userdata");
        }
    }

    /** Immutable ordered outputs, originating results, handoff choice, reply accounting, and errors. */
    public record ExecutionBatch(
            List<FunctionCallOutputItem> outputs,
            List<ToolResult> results,
            Optional<Agent> handoffAgent,
            boolean replyRequired,
            List<Throwable> errors) {
        public ExecutionBatch {
            outputs = List.copyOf(Objects.requireNonNull(outputs, "outputs"));
            results = List.copyOf(Objects.requireNonNull(results, "results"));
            Objects.requireNonNull(handoffAgent, "handoffAgent");
            errors = List.copyOf(Objects.requireNonNull(errors, "errors"));
            if (results.size() != outputs.size()) {
                throw new IllegalArgumentException("results must align with outputs");
            }
            replyRequired |= outputs.stream().anyMatch(FunctionCallOutputItem::isError);
        }
    }

    /** One input-position outcome; unexpected failures remain separate from expected tool errors. */
    private record Outcome(
            FunctionCallOutputItem output,
            ToolResult result,
            Agent handoff,
            boolean replyRequired,
            Throwable unexpected) {
        private static Outcome from(FunctionCallItem call, ToolResult result) {
            return switch (result) {
                case ToolResult.TextOutput text -> new Outcome(
                        new FunctionCallOutputItem(call.callId(), text.content(), false),
                        text, null, text.replyRequired(), null);
                case ToolResult.ErrorOutput error -> new Outcome(
                        new FunctionCallOutputItem(call.callId(), error.message(), true),
                        error, null, true, null);
                case ToolResult.Handoff handoff -> new Outcome(
                        new FunctionCallOutputItem(call.callId(), handoff.message(), false),
                        handoff, handoff.nextAgent(), true, null);
            };
        }

        private static Outcome error(String callId, String message) {
            return new Outcome(new FunctionCallOutputItem(callId, message, true),
                    ToolResult.error(message), null, true, null);
        }

        private static Outcome unexpected(FunctionCallItem call, Throwable failure) {
            String message = "Tool '" + call.name()
                    + "' failed because of an internal error";
            return new Outcome(
                    new FunctionCallOutputItem(call.callId(), message, true),
                    ToolResult.error(message), null, true, failure);
        }
    }

    /** Valid calls plus isolated model-visible assembly errors for one completed LLM response. */
    public record AssemblyResult(
            List<FunctionCallItem> calls, List<FunctionCallOutputItem> errors) {
        public AssemblyResult {
            calls = List.copyOf(Objects.requireNonNull(calls, "calls"));
            errors = List.copyOf(Objects.requireNonNull(errors, "errors"));
        }
    }

    /**
     * Accumulates fragmented deltas by provider index and finishes them in deterministic index order.
     *
     * <p>The first occurrence of a call ID wins. Invalid or conflicting fragments become isolated
     * error outputs rather than escaping as session-fatal exceptions. Finishing is idempotent; an
     * assembler cannot be reused for a later LLM response.
     */
    public static final class ToolCallAssembler {
        private final Map<Integer, CallBuilder> builders = new TreeMap<>();
        private AssemblyResult finished;

        /** Accepts all tool deltas in one chunk; text and usage do not affect assembly. */
        public void accept(LlmChunk chunk) {
            Objects.requireNonNull(chunk, "chunk");
            ensureAccepting();
            chunk.toolCallDeltas().forEach(this::acceptFragment);
        }

        /** Accepts one fragment, including continuation fragments with empty IDs and names. */
        public void accept(ToolCallDelta delta) {
            Objects.requireNonNull(delta, "delta");
            ensureAccepting();
            acceptFragment(delta);
        }

        /** Finishes the response once and returns the same immutable result on subsequent calls. */
        public AssemblyResult finish() {
            if (finished != null) {
                return finished;
            }
            List<FunctionCallItem> calls = new ArrayList<>();
            List<FunctionCallOutputItem> errors = new ArrayList<>();
            Set<String> callIds = new HashSet<>();
            builders.forEach((index, builder) ->
                    finishCall(index, builder, callIds, calls, errors));
            builders.clear();
            finished = new AssemblyResult(calls, errors);
            return finished;
        }

        /** Appends a fragment while retaining the first non-empty ID/name and detecting conflicts. */
        private void acceptFragment(ToolCallDelta delta) {
            CallBuilder builder = builders.computeIfAbsent(delta.index(), CallBuilder::new);
            builder.append(delta);
        }

        /** Converts one indexed builder into either a call or a deterministic isolated error. */
        private static void finishCall(
                int index,
                CallBuilder builder,
                Set<String> callIds,
                List<FunctionCallItem> calls,
                List<FunctionCallOutputItem> errors) {
            String callId = builder.callId;
            String outputId = callId.isBlank() ? "<missing-callId:" + index + ">" : callId;
            String error = builder.error;
            if (!callId.isBlank() && !callIds.add(callId)) {
                error = "Duplicate tool callId '" + callId + "' was ignored";
            } else if (error == null && callId.isBlank()) {
                error = "Tool call at index " + index + " is missing a callId";
            } else if (error == null && builder.name.isBlank()) {
                error = "Tool call '" + outputId + "' is missing a tool name";
            }

            if (error != null) {
                errors.add(new FunctionCallOutputItem(outputId, error, true));
                return;
            }
            String arguments = builder.arguments.length() == 0
                    ? MISSING_ARGUMENTS
                    : builder.arguments.toString();
            calls.add(new FunctionCallItem(callId, builder.name, arguments));
        }

        /** Prevents late fragments from mutating an already committed assembly result. */
        private void ensureAccepting() {
            if (finished != null) {
                throw new IllegalStateException("Tool call assembly is already finished");
            }
        }

        /** Mutable state for exactly one provider tool-call index. */
        private static final class CallBuilder {
            private final int index;
            private final StringBuilder arguments = new StringBuilder();
            private String callId = "";
            private String name = "";
            private String error;

            private CallBuilder(int index) {
                this.index = index;
            }

            /** Merges identity fragments conservatively and always preserves argument slice order. */
            private void append(ToolCallDelta delta) {
                if (!delta.callId().isEmpty()) {
                    if (callId.isEmpty()) {
                        callId = delta.callId();
                    } else if (!callId.equals(delta.callId()) && error == null) {
                        error = "Conflicting callId fragments at index " + index;
                    }
                }
                if (!delta.name().isEmpty()) {
                    if (name.isEmpty()) {
                        name = delta.name();
                    } else if (!name.equals(delta.name()) && error == null) {
                        error = "Conflicting tool name fragments at index " + index;
                    }
                }
                arguments.append(delta.argumentsDelta());
            }
        }
    }
}
