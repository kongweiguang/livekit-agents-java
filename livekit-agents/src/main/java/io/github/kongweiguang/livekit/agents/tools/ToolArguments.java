/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.tools;

import io.github.kongweiguang.livekit.agents.internal.json.InternalJson;
import java.math.BigDecimal;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.OptionalLong;
import java.util.Set;

/**
 * Immutable, typed view of one tool-call JSON object.
 *
 * <p>The exact top-level {@link #rawJson()} is retained for provider logging and retries. Required
 * getters throw for absent/null values; optional getters return empty for absent/null values.
 * Type mismatches always throw {@link IllegalArgumentException}.
 */
public final class ToolArguments {
    private static final ToolArguments EMPTY = new ToolArguments("{}");

    private final String rawJson;
    private final Map<String, Object> values;

    /** Parses and validates exactly one JSON object, rejecting malformed or trailing content. */
    public ToolArguments(String rawJson) {
        this.rawJson = Objects.requireNonNull(rawJson, "rawJson");
        this.values = freezeObject(InternalJson.parseObject(rawJson));
    }

    public static ToolArguments of(String rawJson) {
        return new ToolArguments(rawJson);
    }

    public static ToolArguments empty() {
        return EMPTY;
    }

    public String rawJson() {
        return rawJson;
    }

    public Set<String> names() {
        return values.keySet();
    }

    public boolean has(String name) {
        return values.containsKey(Objects.requireNonNull(name, "name"));
    }

    public String getString(String name) {
        Object value = required(name);
        if (value instanceof String text) {
            return text;
        }
        throw typeMismatch(name, "string", value);
    }

    public Optional<String> optionalString(String name) {
        Object value = values.get(Objects.requireNonNull(name, "name"));
        return value == null ? Optional.empty() : Optional.of(getString(name));
    }

    public int getInt(String name) {
        Object value = required(name);
        if (!(value instanceof Number number)) {
            throw typeMismatch(name, "integer", value);
        }
        try {
            return new BigDecimal(number.toString()).intValueExact();
        } catch (ArithmeticException | NumberFormatException e) {
            throw new IllegalArgumentException("Argument '" + name + "' is not a 32-bit integer", e);
        }
    }

    public OptionalInt optionalInt(String name) {
        Object value = values.get(Objects.requireNonNull(name, "name"));
        return value == null ? OptionalInt.empty() : OptionalInt.of(getInt(name));
    }

    public long getLong(String name) {
        Object value = required(name);
        if (!(value instanceof Number number)) {
            throw typeMismatch(name, "integer", value);
        }
        try {
            return new BigDecimal(number.toString()).longValueExact();
        } catch (ArithmeticException | NumberFormatException e) {
            throw new IllegalArgumentException("Argument '" + name + "' is not a 64-bit integer", e);
        }
    }

    public OptionalLong optionalLong(String name) {
        Object value = values.get(Objects.requireNonNull(name, "name"));
        return value == null ? OptionalLong.empty() : OptionalLong.of(getLong(name));
    }

    public double getDouble(String name) {
        Object value = required(name);
        if (!(value instanceof Number number)) {
            throw typeMismatch(name, "number", value);
        }
        double result = number.doubleValue();
        if (!Double.isFinite(result)) {
            throw new IllegalArgumentException("Argument '" + name + "' must be finite");
        }
        return result;
    }

    public OptionalDouble optionalDouble(String name) {
        Object value = values.get(Objects.requireNonNull(name, "name"));
        return value == null ? OptionalDouble.empty() : OptionalDouble.of(getDouble(name));
    }

    public boolean getBoolean(String name) {
        Object value = required(name);
        if (value instanceof Boolean bool) {
            return bool;
        }
        throw typeMismatch(name, "boolean", value);
    }

    public Optional<Boolean> optionalBoolean(String name) {
        Object value = values.get(Objects.requireNonNull(name, "name"));
        return value == null ? Optional.empty() : Optional.of(getBoolean(name));
    }

    /** Returns a nested object with canonical nested JSON; the top-level source remains untouched. */
    public ToolArguments getObject(String name) {
        Object value = required(name);
        if (value instanceof Map<?, ?>) {
            return new ToolArguments(InternalJson.toJson(value));
        }
        throw typeMismatch(name, "object", value);
    }

    public Optional<ToolArguments> optionalObject(String name) {
        Object value = values.get(Objects.requireNonNull(name, "name"));
        return value == null ? Optional.empty() : Optional.of(getObject(name));
    }

    private Object required(String name) {
        Objects.requireNonNull(name, "name");
        if (!values.containsKey(name) || values.get(name) == null) {
            throw new NoSuchElementException("Missing required argument: " + name);
        }
        return values.get(name);
    }

    private static IllegalArgumentException typeMismatch(String name, String expected, Object value) {
        return new IllegalArgumentException(
                "Argument '" + name + "' must be " + expected + " but was "
                        + value.getClass().getSimpleName());
    }

    private static Map<String, Object> freezeObject(Map<String, Object> source) {
        Map<String, Object> copy = new LinkedHashMap<>();
        source.forEach((name, value) -> copy.put(name, freezeValue(value)));
        return Collections.unmodifiableMap(copy);
    }

    private static Object freezeValue(Object value) {
        if (value instanceof Map<?, ?> map) {
            Map<String, Object> copy = new LinkedHashMap<>();
            map.forEach((key, nested) -> copy.put((String) key, freezeValue(nested)));
            return Collections.unmodifiableMap(copy);
        }
        if (value instanceof List<?> list) {
            return list.stream().map(ToolArguments::freezeValue).toList();
        }
        return value;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof ToolArguments arguments && rawJson.equals(arguments.rawJson);
    }

    @Override
    public int hashCode() {
        return rawJson.hashCode();
    }

    @Override
    public String toString() {
        return rawJson;
    }
}
