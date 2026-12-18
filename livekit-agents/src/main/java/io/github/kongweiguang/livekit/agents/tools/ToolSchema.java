/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.tools;

import io.github.kongweiguang.livekit.agents.internal.json.InternalJson;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Immutable provider-neutral JSON Schema.
 *
 * <p>The original JSON is preserved for raw schemas. Builders emit deterministic object schemas
 * with {@code additionalProperties: false}; Jackson appears only in the internal codec.
 */
public final class ToolSchema {
    private final String json;

    /** Validates one complete JSON object and preserves its exact source text. */
    public ToolSchema(String rawJson) {
        Objects.requireNonNull(rawJson, "rawJson");
        InternalJson.parseObject(rawJson);
        this.json = rawJson;
    }

    public static ToolSchema of(String rawJson) {
        return new ToolSchema(rawJson);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static ToolSchema string() {
        return simpleSchema("string", null);
    }

    public static ToolSchema string(String description) {
        return simpleSchema("string", description);
    }

    public static ToolSchema integer() {
        return simpleSchema("integer", null);
    }

    public static ToolSchema number() {
        return simpleSchema("number", null);
    }

    public static ToolSchema bool() {
        return simpleSchema("boolean", null);
    }

    public static ToolSchema enumeration(List<String> values) {
        Objects.requireNonNull(values, "values");
        if (values.isEmpty() || values.stream().anyMatch(Objects::isNull)) {
            throw new IllegalArgumentException("enum values must be non-empty and non-null");
        }
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("type", "string");
        schema.put("enum", List.copyOf(values));
        return new ToolSchema(InternalJson.toJson(schema));
    }

    public static ToolSchema array(ToolSchema elementSchema) {
        Objects.requireNonNull(elementSchema, "elementSchema");
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("type", "array");
        schema.put("items", InternalJson.parse(elementSchema.json));
        return new ToolSchema(InternalJson.toJson(schema));
    }

    public String toJsonSchema() {
        return json;
    }

    public String rawJson() {
        return json;
    }

    private static ToolSchema simpleSchema(String type, String description) {
        Map<String, Object> schema = new LinkedHashMap<>();
        schema.put("type", type);
        if (description != null) {
            if (description.isBlank()) {
                throw new IllegalArgumentException("description must not be blank");
            }
            schema.put("description", description);
        }
        return new ToolSchema(InternalJson.toJson(schema));
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof ToolSchema schema && json.equals(schema.json);
    }

    @Override
    public int hashCode() {
        return json.hashCode();
    }

    @Override
    public String toString() {
        return json;
    }

    /** Mutable builder for one immutable object schema; builders are not thread-safe. */
    public static final class Builder {
        private final Map<String, ToolSchema> properties = new LinkedHashMap<>();
        private final Set<String> required = new LinkedHashSet<>();
        private String description;

        private Builder() {
        }

        public Builder description(String description) {
            Objects.requireNonNull(description, "description");
            if (description.isBlank()) {
                throw new IllegalArgumentException("description must not be blank");
            }
            this.description = description;
            return this;
        }

        public Builder property(String name, ToolSchema schema) {
            return property(name, schema, false);
        }

        public Builder property(String name, ToolSchema schema, boolean isRequired) {
            requireName(name);
            Objects.requireNonNull(schema, "schema");
            if (properties.putIfAbsent(name, schema) != null) {
                throw new IllegalArgumentException("Duplicate property: " + name);
            }
            if (isRequired) {
                required.add(name);
            }
            return this;
        }

        public Builder requiredProperty(String name, ToolSchema schema) {
            return property(name, schema, true);
        }

        public Builder required(String... names) {
            Objects.requireNonNull(names, "names");
            for (String name : names) {
                requireName(name);
                required.add(name);
            }
            return this;
        }

        public Builder stringProperty(String name) {
            return stringProperty(name, false);
        }

        public Builder stringProperty(String name, boolean isRequired) {
            return property(name, string(), isRequired);
        }

        public Builder stringProperty(String name, String description, boolean isRequired) {
            return property(name, string(description), isRequired);
        }

        public Builder integerProperty(String name) {
            return integerProperty(name, false);
        }

        public Builder integerProperty(String name, boolean isRequired) {
            return property(name, integer(), isRequired);
        }

        public Builder numberProperty(String name) {
            return numberProperty(name, false);
        }

        public Builder numberProperty(String name, boolean isRequired) {
            return property(name, number(), isRequired);
        }

        public Builder booleanProperty(String name) {
            return booleanProperty(name, false);
        }

        public Builder booleanProperty(String name, boolean isRequired) {
            return property(name, bool(), isRequired);
        }

        public Builder enumProperty(String name, List<String> values) {
            return enumProperty(name, values, false);
        }

        public Builder enumProperty(String name, List<String> values, boolean isRequired) {
            return property(name, enumeration(values), isRequired);
        }

        public Builder arrayProperty(String name, ToolSchema elementSchema) {
            return arrayProperty(name, elementSchema, false);
        }

        public Builder arrayProperty(
                String name, ToolSchema elementSchema, boolean isRequired) {
            return property(name, array(elementSchema), isRequired);
        }

        public Builder objectProperty(String name, ToolSchema objectSchema) {
            return objectProperty(name, objectSchema, false);
        }

        public Builder objectProperty(
                String name, ToolSchema objectSchema, boolean isRequired) {
            Objects.requireNonNull(objectSchema, "objectSchema");
            Object type = InternalJson.parseObject(objectSchema.json).get("type");
            if (!"object".equals(type)) {
                throw new IllegalArgumentException("objectProperty requires an object schema");
            }
            return property(name, objectSchema, isRequired);
        }

        public ToolSchema build() {
            if (!properties.keySet().containsAll(required)) {
                List<String> missing = new ArrayList<>(required);
                missing.removeAll(properties.keySet());
                throw new IllegalStateException("Required properties are not defined: " + missing);
            }
            Map<String, Object> root = new LinkedHashMap<>();
            root.put("type", "object");
            if (description != null) {
                root.put("description", description);
            }
            Map<String, Object> propertyJson = new LinkedHashMap<>();
            properties.forEach((name, schema) -> propertyJson.put(name, InternalJson.parse(schema.json)));
            root.put("properties", propertyJson);
            if (!required.isEmpty()) {
                root.put("required", List.copyOf(required));
            }
            root.put("additionalProperties", false);
            return new ToolSchema(InternalJson.toJson(root));
        }

        private static void requireName(String name) {
            Objects.requireNonNull(name, "name");
            if (name.isBlank()) {
                throw new IllegalArgumentException("name must not be blank");
            }
        }
    }
}
