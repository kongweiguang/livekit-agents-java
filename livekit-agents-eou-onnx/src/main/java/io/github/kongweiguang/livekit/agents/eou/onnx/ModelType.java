/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eou.onnx;

import java.util.Locale;

/**
 * LiveKit Turn Detector model variants pinned to the official Python plugin revisions.
 *
 * <p>Each variant maps to a revision of {@value #REPO_ID} on HuggingFace. The same quantized ONNX
 * filename is used for both variants, while per-language thresholds come from that revision's
 * {@code languages.json}.
 */
public enum ModelType {
    EN("en", "v1.2.2-en"),
    MULTILINGUAL("multilingual", "v0.4.1-intl");

    public static final String REPO_ID = "livekit/turn-detector";
    public static final String ONNX_FILENAME = "model_q8.onnx";
    public static final String ONNX_RELATIVE_PATH = "onnx/model_q8.onnx";
    public static final String TOKENIZER_FILENAME = "tokenizer.json";
    public static final String LANGUAGES_FILENAME = "languages.json";

    private final String value;
    private final String revision;

    ModelType(String value, String revision) {
        this.value = value;
        this.revision = revision;
    }

    /** Short model identifier matching the Python plugin's literal values. */
    public String value() {
        return value;
    }

    /** Alias for {@link #value()} for callers that model this as an identifier. */
    public String id() {
        return value;
    }

    /** HuggingFace revision tag containing the ONNX model and tokenizer files. */
    public String revision() {
        return revision;
    }

    /** HuggingFace repository id containing all turn detector revisions. */
    public String repoId() {
        return REPO_ID;
    }

    /** Relative ONNX path under the repository revision. */
    public String onnxPath() {
        return ONNX_RELATIVE_PATH;
    }

    /** Resolves the enum from {@code "en"} or {@code "multilingual"} ignoring case. */
    public static ModelType fromValue(String value) {
        if (value == null) {
            throw new IllegalArgumentException("model type value must not be null");
        }
        String normalized = value.trim().toLowerCase(Locale.ROOT);
        for (ModelType type : values()) {
            if (type.value.equals(normalized)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unsupported turn detector model type: " + value);
    }
}
