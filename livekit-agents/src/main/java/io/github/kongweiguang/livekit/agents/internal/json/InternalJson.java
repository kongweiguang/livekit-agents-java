/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.json;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import java.io.IOException;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Jackson-Core-only JSON codec; never referenced by a public API signature. */
public final class InternalJson {
    private static final JsonFactory JSON = new JsonFactory();

    private InternalJson() {
    }

    /** Parses exactly one JSON value and rejects trailing tokens and duplicate object names. */
    public static Object parse(String json) {
        if (json == null) {
            throw new NullPointerException("json");
        }
        try (JsonParser parser = JSON.createParser(json)) {
            JsonToken token = parser.nextToken();
            if (token == null) {
                throw new IllegalArgumentException("JSON must not be empty");
            }
            Object value = readValue(parser, token);
            if (parser.nextToken() != null) {
                throw new IllegalArgumentException("JSON must contain exactly one value");
            }
            return value;
        } catch (IllegalArgumentException e) {
            throw e;
        } catch (IOException e) {
            throw new IllegalArgumentException("Malformed JSON", e);
        }
    }

    public static Map<String, Object> parseObject(String json) {
        if (!(parse(json) instanceof Map<?, ?> value)) {
            throw new IllegalArgumentException("JSON root must be an object");
        }
        @SuppressWarnings("unchecked")
        Map<String, Object> object = (Map<String, Object>) value;
        return object;
    }

    /** Writes maps, iterables, strings, booleans, numbers, and null without data binding. */
    public static String toJson(Object value) {
        StringWriter output = new StringWriter();
        try (JsonGenerator generator = JSON.createGenerator(output)) {
            writeValue(generator, value);
        } catch (IOException e) {
            throw new IllegalStateException("Unable to generate JSON", e);
        }
        return output.toString();
    }

    private static Object readValue(JsonParser parser, JsonToken token) throws IOException {
        return switch (token) {
            case START_OBJECT -> readObject(parser);
            case START_ARRAY -> readArray(parser);
            case VALUE_STRING -> parser.getText();
            case VALUE_NUMBER_INT, VALUE_NUMBER_FLOAT -> parser.getNumberValue();
            case VALUE_TRUE -> Boolean.TRUE;
            case VALUE_FALSE -> Boolean.FALSE;
            case VALUE_NULL -> null;
            default -> throw new IOException("Unexpected JSON token: " + token);
        };
    }

    private static Map<String, Object> readObject(JsonParser parser) throws IOException {
        Map<String, Object> values = new LinkedHashMap<>();
        while (parser.nextToken() != JsonToken.END_OBJECT) {
            if (parser.currentToken() != JsonToken.FIELD_NAME) {
                throw new IOException("Expected a JSON object field");
            }
            String name = parser.currentName();
            if (values.containsKey(name)) {
                throw new IOException("Duplicate JSON field: " + name);
            }
            JsonToken valueToken = parser.nextToken();
            if (valueToken == null) {
                throw new IOException("Missing JSON field value");
            }
            values.put(name, readValue(parser, valueToken));
        }
        return values;
    }

    private static List<Object> readArray(JsonParser parser) throws IOException {
        List<Object> values = new ArrayList<>();
        JsonToken token;
        while ((token = parser.nextToken()) != JsonToken.END_ARRAY) {
            if (token == null) {
                throw new IOException("Unclosed JSON array");
            }
            values.add(readValue(parser, token));
        }
        return values;
    }

    private static void writeValue(JsonGenerator generator, Object value) throws IOException {
        if (value == null) {
            generator.writeNull();
        } else if (value instanceof String text) {
            generator.writeString(text);
        } else if (value instanceof Boolean bool) {
            generator.writeBoolean(bool);
        } else if (value instanceof Number number) {
            writeNumber(generator, number);
        } else if (value instanceof Map<?, ?> map) {
            generator.writeStartObject();
            for (Map.Entry<?, ?> entry : map.entrySet()) {
                if (!(entry.getKey() instanceof String name)) {
                    throw new IOException("JSON object names must be strings");
                }
                generator.writeFieldName(name);
                writeValue(generator, entry.getValue());
            }
            generator.writeEndObject();
        } else if (value instanceof Iterable<?> iterable) {
            generator.writeStartArray();
            for (Object element : iterable) {
                writeValue(generator, element);
            }
            generator.writeEndArray();
        } else {
            throw new IOException("Unsupported JSON value type: " + value.getClass().getName());
        }
    }

    private static void writeNumber(JsonGenerator generator, Number number) throws IOException {
        if (number instanceof Double doubleValue) {
            if (!Double.isFinite(doubleValue)) {
                throw new IOException("Non-finite numbers are not valid JSON");
            }
            generator.writeNumber(doubleValue);
        } else if (number instanceof Float floatValue) {
            if (!Float.isFinite(floatValue)) {
                throw new IOException("Non-finite numbers are not valid JSON");
            }
            generator.writeNumber(floatValue);
        } else if (number instanceof BigDecimal decimal) {
            generator.writeNumber(decimal);
        } else if (number instanceof BigInteger integer) {
            generator.writeNumber(integer);
        } else if (number instanceof Byte || number instanceof Short
                || number instanceof Integer || number instanceof Long) {
            generator.writeNumber(number.longValue());
        } else {
            generator.writeNumber(number.toString());
        }
    }
}
