/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.tools.ToolArguments;
import java.util.List;
import java.util.NoSuchElementException;
import org.junit.jupiter.api.Test;

class ToolArgumentsTest {

    @Test
    void typedGettersReadValidJson() {
        ToolArguments arguments = new ToolArguments(
                "{\"text\":\"hello\",\"count\":2,\"ratio\":1.25,\"enabled\":true}");

        assertThat(arguments.getString("text")).isEqualTo("hello");
        assertThat(arguments.getInt("count")).isEqualTo(2);
        assertThat(arguments.getLong("count")).isEqualTo(2L);
        assertThat(arguments.getDouble("ratio")).isEqualTo(1.25);
        assertThat(arguments.getBoolean("enabled")).isTrue();
        assertThat(arguments.names()).containsExactly("text", "count", "ratio", "enabled");
        assertThat(arguments.has("text")).isTrue();
    }

    @Test
    void optionalGettersTreatMissingAndNullAsEmpty() {
        ToolArguments arguments = new ToolArguments(
                "{\"present\":\"x\",\"nullValue\":null,\"number\":2}");

        assertThat(arguments.optionalString("present")).contains("x");
        assertThat(arguments.optionalString("nullValue")).isEmpty();
        assertThat(arguments.optionalString("missing")).isEmpty();
        assertThat(arguments.optionalInt("nullValue")).isEmpty();
        assertThat(arguments.optionalInt("missing")).isEmpty();
        assertThat(arguments.optionalDouble("number")).hasValue(2.0);
        assertThat(arguments.optionalBoolean("missing")).isEmpty();
        assertThat(arguments.optionalObject("missing")).isEmpty();
    }

    @Test
    void nestedObjectsHaveTypedAccessAndImmutableNames() {
        ToolArguments arguments = new ToolArguments(
                "{ \"address\" : { \"city\" : \"Paris\", \"zip\" : 75000 }, \"tags\" : [\"a\"] }");

        ToolArguments address = arguments.getObject("address");

        assertThat(address.getString("city")).isEqualTo("Paris");
        assertThat(address.getInt("zip")).isEqualTo(75_000);
        assertThat(address.rawJson()).isEqualTo("{\"city\":\"Paris\",\"zip\":75000}");
        assertThat(arguments.rawJson()).contains("{ \"address\"");
        assertThat(arguments.optionalObject("address")).contains(address);
        assertThatThrownBy(() -> arguments.names().add("no"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> address.names().add("no"))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    void missingRequiredValuesAndTypeMismatchesAreRejected() {
        ToolArguments arguments = new ToolArguments(
                "{\"text\":\"1\",\"nullValue\":null,\"decimal\":1.5}");

        assertThatThrownBy(() -> arguments.getString("missing"))
                .isInstanceOf(NoSuchElementException.class);
        assertThatThrownBy(() -> arguments.getString("nullValue"))
                .isInstanceOf(NoSuchElementException.class);
        assertThatThrownBy(() -> arguments.getInt("text"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> arguments.getInt("decimal"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> arguments.getBoolean("text"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> arguments.getObject("text"))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void numericBoundariesAreCheckedExactly() {
        ToolArguments arguments = new ToolArguments(
                "{\"tooBig\":2147483648,\"longMax\":9223372036854775807,\"integer\":3}");

        assertThatThrownBy(() -> arguments.getInt("tooBig"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(arguments.getLong("longMax")).isEqualTo(Long.MAX_VALUE);
        assertThat(arguments.getDouble("integer")).isEqualTo(3.0);
    }

    @Test
    void malformedJsonIsRejectedAndValidRawJsonIsPreserved() {
        String raw = "{ \"text\" : \"hello\", \"array\" : [1, 2] }";
        ToolArguments arguments = new ToolArguments(raw);

        assertThat(arguments.rawJson()).isSameAs(raw);
        assertThat(arguments.toString()).isSameAs(raw);
        for (String malformed : List.of("{", "{} {}", "[]", "{\"a\":1,\"a\":2}")) {
            assertThatThrownBy(() -> new ToolArguments(malformed))
                    .as(malformed)
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void emptyArgumentsAreSharedAndImmutable() {
        assertThat(ToolArguments.empty()).isSameAs(ToolArguments.empty());
        assertThat(ToolArguments.empty().rawJson()).isEqualTo("{}");
        assertThat(ToolArguments.empty().names()).isEmpty();
    }
}
