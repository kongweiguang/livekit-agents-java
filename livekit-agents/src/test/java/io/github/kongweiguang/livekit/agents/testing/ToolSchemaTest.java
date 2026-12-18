/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.tools.ToolSchema;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

class ToolSchemaTest {

    @Test
    void builderSerializesEverySupportedPropertyType() {
        ToolSchema address = ToolSchema.builder()
                .stringProperty("city", true)
                .build();

        ToolSchema schema = ToolSchema.builder()
                .description("Order")
                .stringProperty("orderId", "ID", true)
                .integerProperty("quantity", true)
                .numberProperty("price")
                .booleanProperty("active")
                .enumProperty("status", List.of("NEW", "PAID"), true)
                .arrayProperty("tags", ToolSchema.string())
                .objectProperty("address", address, true)
                .build();

        assertThat(schema.toJsonSchema()).isEqualTo("{"
                + "\"type\":\"object\","
                + "\"description\":\"Order\","
                + "\"properties\":{"
                + "\"orderId\":{\"type\":\"string\",\"description\":\"ID\"},"
                + "\"quantity\":{\"type\":\"integer\"},"
                + "\"price\":{\"type\":\"number\"},"
                + "\"active\":{\"type\":\"boolean\"},"
                + "\"status\":{\"type\":\"string\",\"enum\":[\"NEW\",\"PAID\"]},"
                + "\"tags\":{\"type\":\"array\",\"items\":{\"type\":\"string\"}},"
                + "\"address\":{\"type\":\"object\",\"properties\":{"
                + "\"city\":{\"type\":\"string\"}},\"required\":[\"city\"],"
                + "\"additionalProperties\":false}},"
                + "\"required\":[\"orderId\",\"quantity\",\"status\",\"address\"],"
                + "\"additionalProperties\":false}");
    }

    @Test
    void rawJsonIsPreservedExactly() {
        String raw = "{\n  \"type\" : \"object\",\n  \"properties\" : {}\n}";

        ToolSchema schema = new ToolSchema(raw);

        assertThat(schema.rawJson()).isSameAs(raw);
        assertThat(schema.toJsonSchema()).isSameAs(raw);
        assertThat(ToolSchema.of(raw)).isEqualTo(schema);
    }

    @Test
    void malformedTrailingNonObjectAndDuplicateJsonAreRejected() {
        for (String raw : List.of("{", "{} {}", "[]", "{\"a\":1,\"a\":2}")) {
            assertThatThrownBy(() -> new ToolSchema(raw))
                    .as(raw)
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void requiredPropertiesMustBeDefined() {
        ToolSchema.Builder builder = ToolSchema.builder().required("missing");

        assertThatThrownBy(builder::build)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("missing");
    }

    @Test
    void duplicateAndBlankPropertiesAreRejected() {
        ToolSchema.Builder builder = ToolSchema.builder()
                .stringProperty("name");

        assertThatThrownBy(() -> builder.stringProperty("name"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Duplicate");
        assertThatThrownBy(() -> ToolSchema.builder().stringProperty(" "))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void nestedObjectPropertyRequiresObjectSchema() {
        assertThatThrownBy(() -> ToolSchema.builder()
                .objectProperty("bad", ToolSchema.string()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("object schema");
    }

    @Test
    void enumValuesMustBeNonEmptyAndNonNull() {
        assertThatThrownBy(() -> ToolSchema.enumeration(List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> ToolSchema.enumeration(Arrays.asList("A", null)))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
