/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.tools;

import java.util.Objects;

/** Immutable tool definition and execution contract. */
public interface Tool {

    String name();

    String description();

    ToolSchema schema();

    ToolResult execute(ToolArguments arguments, ToolContext context);

    /** Creates a tool without implementation-class boilerplate. */
    static Tool of(String name, String description, ToolSchema schema, Executor executor) {
        requireName(name);
        Objects.requireNonNull(description, "description");
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(executor, "executor");
        return new Tool() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public String description() {
                return description;
            }

            @Override
            public ToolSchema schema() {
                return schema;
            }

            @Override
            public ToolResult execute(ToolArguments arguments, ToolContext context) {
                Objects.requireNonNull(arguments, "arguments");
                Objects.requireNonNull(context, "context");
                return Objects.requireNonNull(
                        executor.execute(arguments, context), "tool result");
            }

            @Override
            public String toString() {
                return "Tool[" + name + "]";
            }
        };
    }

    /** Creates a tool with an empty object schema. */
    static Tool of(String name, String description, Executor executor) {
        return of(name, description, ToolSchema.builder().build(), executor);
    }

    @FunctionalInterface
    interface Executor {
        ToolResult execute(ToolArguments arguments, ToolContext context);
    }

    private static void requireName(String name) {
        Objects.requireNonNull(name, "name");
        if (name.isBlank()) {
            throw new IllegalArgumentException("name must not be blank");
        }
    }
}
