/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eou.onnx.internal;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Per-language unlikely-threshold table loaded from the model revision's {@code languages.json}.
 *
 * <p>Lookup tries the normalized full tag first (lowercased, underscores folded to hyphens), then
 * the base language prefix before the first hyphen so {@code zh-CN} falls back to {@code zh}. A
 * custom threshold configured on the detector overrides all per-language values.
 */
public final class LanguageThresholds {
    private final Map<String, Double> thresholds;

    private LanguageThresholds(Map<String, Double> thresholds) {
        this.thresholds = Map.copyOf(thresholds);
    }

    public static LanguageThresholds empty() {
        return new LanguageThresholds(Map.of());
    }

    /** Parses a {@code languages.json} file with clear failures for malformed entries. */
    public static LanguageThresholds fromPath(Path path) throws IOException {
        Objects.requireNonNull(path, "path");
        return fromJson(Files.readString(path, StandardCharsets.UTF_8));
    }

    /** Parses the {@code {"lang":{"threshold":0.5}}} table used by the turn-detector plugin. */
    public static LanguageThresholds fromJson(String json) throws IOException {
        Objects.requireNonNull(json, "json");
        JsonNode root;
        try {
            root = new ObjectMapper().readTree(json);
        } catch (JsonProcessingException failure) {
            throw new IOException("Invalid languages.json", failure);
        }
        if (root == null || !root.isObject()) {
            throw new IOException("Invalid languages.json: expected a JSON object");
        }
        Map<String, Double> parsed = new HashMap<>();
        Iterator<Map.Entry<String, JsonNode>> fields = root.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> field = fields.next();
            String key = normalizeTag(field.getKey());
            if (key.isEmpty()) {
                throw new IOException("Invalid languages.json: empty language tag");
            }
            JsonNode node = field.getValue();
            if (node == null || !node.isObject()) {
                throw new IOException(
                        "Invalid languages.json entry for '" + field.getKey() + "'");
            }
            JsonNode thresholdNode = node.get("threshold");
            if (thresholdNode == null || !thresholdNode.isNumber()) {
                throw new IOException(
                        "Invalid languages.json threshold for '" + field.getKey() + "'");
            }
            double threshold = thresholdNode.asDouble();
            if (!Double.isFinite(threshold) || threshold < 0.0 || threshold > 1.0) {
                throw new IOException(
                        "Threshold out of range for '" + field.getKey() + "': " + threshold);
            }
            parsed.put(key, threshold);
        }
        return new LanguageThresholds(parsed);
    }

    /** Returns the exact-tag threshold or base-language fallback, or {@code null} if unknown. */
    public Double find(String language) {
        if (language == null || language.isBlank()) {
            return null;
        }
        String tag = normalizeTag(language);
        Double exact = thresholds.get(tag);
        if (exact != null) {
            return exact;
        }
        int separator = tag.indexOf('-');
        if (separator > 0) {
            return thresholds.get(tag.substring(0, separator));
        }
        return null;
    }

    /** Returns the table language tags for diagnostics and tests. */
    public Set<String> languages() {
        return thresholds.keySet();
    }

    /** Normalizes tags consistently for both JSON keys and caller lookups. */
    public static String normalizeTag(String tag) {
        if (tag == null) {
            return "";
        }
        return tag.trim().toLowerCase(Locale.ROOT).replace('_', '-');
    }
}
