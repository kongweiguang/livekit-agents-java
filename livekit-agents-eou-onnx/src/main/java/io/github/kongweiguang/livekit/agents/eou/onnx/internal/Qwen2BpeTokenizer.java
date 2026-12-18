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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Pure-Java HuggingFace ByteLevel BPE tokenizer for the Qwen2 turn-detector models.
 *
 * <p>Parses standard {@code tokenizer.json} vocab, merge entries in both legacy {@code "a b"}
 * string form and newer {@code ["a","b"]} array form, and {@code added_tokens} special tokens.
 * Encoding applies Qwen2/GPT-2 ByteLevel byte-to-Unicode mapping, pre-tokenization, lowest-rank BPE
 * merging, special-token splitting, and left truncation to 128 tokens for ONNX {@code input_ids}.
 * It intentionally implements only the deterministic encoder needed for inference, avoiding a
 * transformers runtime dependency.
 */
public final class Qwen2BpeTokenizer {
    public static final int MAX_HISTORY_TOKENS = 128;

    private static final String DEFAULT_PRETOKENIZER_REGEX =
            "(?i:'s|'t|'re|'ve|'m|'ll|'d)"
                    + "|[^\\r\\n\\p{L}\\p{N}]?\\p{L}+"
                    + "|\\p{N}"
                    + "| ?[^\\s\\p{L}\\p{N}]+[\\r\\n]*"
                    + "|\\s*[\\r\\n]+"
                    + "|\\s+(?!\\S)"
                    + "|\\s+";
    private static final int REGEX_FLAGS =
            Pattern.UNICODE_CASE | Pattern.UNICODE_CHARACTER_CLASS;
    private static final Pattern DEFAULT_PRETOKENIZER_PATTERN =
            Pattern.compile(DEFAULT_PRETOKENIZER_REGEX, REGEX_FLAGS);
    private static final char[] BYTE_TO_UNICODE = buildByteToUnicode();

    private final Map<String, Integer> vocab;
    private final Map<String, Integer> mergeRanks;
    private final Map<String, Integer> addedTokenIds;
    private final Map<Character, List<AddedToken>> addedTokensByFirstChar;
    private final Pattern preTokenizerPattern;
    private final Integer unkTokenId;

    private Qwen2BpeTokenizer(
            Map<String, Integer> vocab,
            Map<String, Integer> mergeRanks,
            Map<String, Integer> addedTokenIds,
            Pattern preTokenizerPattern,
            Integer unkTokenId) {
        this.vocab = Map.copyOf(vocab);
        this.mergeRanks = Map.copyOf(mergeRanks);
        this.addedTokenIds = Map.copyOf(addedTokenIds);
        this.addedTokensByFirstChar = indexAddedTokens(addedTokenIds);
        this.preTokenizerPattern = preTokenizerPattern;
        this.unkTokenId = unkTokenId;
    }

    /** Loads a tokenizer JSON file from local disk without any network access. */
    public static Qwen2BpeTokenizer fromTokenizerJson(Path path) throws IOException {
        Objects.requireNonNull(path, "path");
        return fromTokenizerJson(Files.readAllBytes(path));
    }

    /** Parses tokenizer JSON text, primarily for tests and in-memory assets. */
    public static Qwen2BpeTokenizer fromTokenizerJson(String json) throws IOException {
        Objects.requireNonNull(json, "json");
        JsonNode root;
        try {
            root = new ObjectMapper().readTree(json);
        } catch (JsonProcessingException failure) {
            throw new IOException("Invalid tokenizer.json", failure);
        }
        if (root == null || !root.isObject()) {
            throw new IOException("Invalid tokenizer.json: expected a JSON object");
        }

        Map<String, Integer> addedTokenIds = parseAddedTokens(root);
        JsonNode model = root.get("model");
        if (model == null || !model.isObject()) {
            throw new IOException("Invalid tokenizer.json: missing model object");
        }
        Map<String, Integer> vocab = parseVocab(model);
        Map<String, Integer> mergeRanks = parseMerges(model);
        Integer unkTokenId = resolveUnkToken(model, vocab, addedTokenIds);
        Pattern pattern = parsePreTokenizer(root);
        return new Qwen2BpeTokenizer(
                vocab, mergeRanks, addedTokenIds, pattern, unkTokenId);
    }

    /** Parses tokenizer JSON bytes. */
    public static Qwen2BpeTokenizer fromTokenizerJson(byte[] json) throws IOException {
        Objects.requireNonNull(json, "json");
        return fromTokenizerJson(new String(json, StandardCharsets.UTF_8));
    }

    /** Returns the full token id sequence for {@code text}. */
    public long[] encode(String text) {
        Objects.requireNonNull(text, "text");
        if (text.isEmpty()) {
            return new long[0];
        }
        List<Integer> ids = new ArrayList<>();
        StringBuilder normal = new StringBuilder();
        int index = 0;
        while (index < text.length()) {
            AddedToken added = matchAddedToken(text, index);
            if (added != null) {
                if (normal.length() > 0) {
                    encodeNormal(normal.toString(), ids);
                    normal.setLength(0);
                }
                ids.add(added.id());
                index += added.content().length();
            } else {
                normal.append(text.charAt(index));
                index++;
            }
        }
        if (normal.length() > 0) {
            encodeNormal(normal.toString(), ids);
        }
        return toLongArray(ids);
    }

    /**
     * Encodes text for ONNX inference, truncating from the left to 128 tokens like the Python
     * tokenizer configured with {@code truncation_side="left"}.
     */
    public long[] encodeForModel(String text) {
        long[] ids = encode(text);
        if (ids.length <= MAX_HISTORY_TOKENS) {
            return ids;
        }
        return Arrays.copyOfRange(ids, ids.length - MAX_HISTORY_TOKENS, ids.length);
    }

    public int vocabSize() {
        return vocab.size();
    }

    /** Splits normal text, maps UTF-8 bytes to ByteLevel Unicode chars, and runs greedy BPE. */
    private void encodeNormal(String text, List<Integer> output) {
        Matcher matcher = preTokenizerPattern.matcher(text);
        int cursor = 0;
        while (matcher.find()) {
            if (matcher.end() <= matcher.start()) {
                continue;
            }
            if (matcher.start() > cursor) {
                encodeChunk(text.substring(cursor, matcher.start()), output);
            }
            encodeChunk(matcher.group(), output);
            cursor = matcher.end();
        }
        if (cursor < text.length()) {
            encodeChunk(text.substring(cursor), output);
        }
    }

    private void encodeChunk(String chunk, List<Integer> output) {
        if (chunk.isEmpty()) {
            return;
        }
        String mapped = byteLevelEncode(chunk);
        bpe(mapped, output);
    }

    /** Applies the shared lowest-rank BPE merge repeatedly until no merge applies. */
    private void bpe(String mapped, List<Integer> output) {
        List<String> symbols = new ArrayList<>(mapped.length());
        for (int index = 0; index < mapped.length(); index++) {
            symbols.add(String.valueOf(mapped.charAt(index)));
        }
        while (symbols.size() >= 2) {
            int bestRank = Integer.MAX_VALUE;
            int bestIndex = -1;
            for (int index = 0; index + 1 < symbols.size(); index++) {
                Integer rank = mergeRanks.get(
                        pairKey(symbols.get(index), symbols.get(index + 1)));
                if (rank != null && rank < bestRank) {
                    bestRank = rank;
                    bestIndex = index;
                }
            }
            if (bestIndex < 0) {
                break;
            }
            String left = symbols.get(bestIndex);
            String right = symbols.get(bestIndex + 1);
            List<String> merged = new ArrayList<>(symbols.size());
            for (int index = 0; index < symbols.size(); ) {
                if (index + 1 < symbols.size()
                        && symbols.get(index).equals(left)
                        && symbols.get(index + 1).equals(right)) {
                    merged.add(left + right);
                    index += 2;
                } else {
                    merged.add(symbols.get(index));
                    index++;
                }
            }
            symbols = merged;
        }
        for (String symbol : symbols) {
            Integer id = vocab.get(symbol);
            if (id == null) {
                id = addedTokenIds.get(symbol);
            }
            if (id != null) {
                output.add(id);
            } else if (unkTokenId != null) {
                output.add(unkTokenId);
            }
        }
    }

    private AddedToken matchAddedToken(String text, int index) {
        List<AddedToken> candidates = addedTokensByFirstChar.get(text.charAt(index));
        if (candidates == null) {
            return null;
        }
        for (AddedToken candidate : candidates) {
            if (text.startsWith(candidate.content(), index)) {
                return candidate;
            }
        }
        return null;
    }

    private static String byteLevelEncode(String chunk) {
        byte[] bytes = chunk.getBytes(StandardCharsets.UTF_8);
        StringBuilder mapped = new StringBuilder(bytes.length);
        for (byte value : bytes) {
            mapped.append(BYTE_TO_UNICODE[value & 0xFF]);
        }
        return mapped.toString();
    }

    private static String pairKey(String left, String right) {
        return left + '\u0000' + right;
    }

    private static Map<Character, List<AddedToken>> indexAddedTokens(
            Map<String, Integer> addedTokenIds) {
        Map<Character, List<AddedToken>> byFirst = new HashMap<>();
        for (Map.Entry<String, Integer> entry : addedTokenIds.entrySet()) {
            String content = entry.getKey();
            if (content.isEmpty()) {
                continue;
            }
            byFirst.computeIfAbsent(content.charAt(0), ignored -> new ArrayList<>())
                    .add(new AddedToken(content, entry.getValue()));
        }
        for (List<AddedToken> tokens : byFirst.values()) {
            tokens.sort(Comparator.comparingInt(
                    (AddedToken token) -> token.content().length()).reversed());
        }
        return byFirst;
    }

    private static Map<String, Integer> parseAddedTokens(JsonNode root) throws IOException {
        Map<String, Integer> added = new HashMap<>();
        JsonNode node = root.get("added_tokens");
        if (node == null || node.isNull()) {
            return added;
        }
        if (!node.isArray()) {
            throw new IOException("Invalid tokenizer.json: added_tokens must be an array");
        }
        for (JsonNode token : node) {
            if (!token.isObject()) {
                throw new IOException("Invalid tokenizer.json: added token must be an object");
            }
            JsonNode contentNode = token.get("content");
            JsonNode idNode = token.get("id");
            if (contentNode == null || !contentNode.isTextual()) {
                throw new IOException("Invalid tokenizer.json: added token content missing");
            }
            int id = readId(idNode, "added token " + contentNode.asText());
            String content = contentNode.asText();
            if (!content.isEmpty()) {
                added.putIfAbsent(content, id);
            }
        }
        return added;
    }

    private static Map<String, Integer> parseVocab(JsonNode model) throws IOException {
        JsonNode vocabNode = model.get("vocab");
        if (vocabNode == null || !vocabNode.isObject()) {
            throw new IOException("Invalid tokenizer.json: model.vocab must be an object");
        }
        Map<String, Integer> vocab = new HashMap<>();
        Iterator<Map.Entry<String, JsonNode>> fields = vocabNode.fields();
        while (fields.hasNext()) {
            Map.Entry<String, JsonNode> field = fields.next();
            vocab.put(field.getKey(), readId(field.getValue(), "vocab token " + field.getKey()));
        }
        if (vocab.isEmpty()) {
            throw new IOException("Invalid tokenizer.json: model.vocab is empty");
        }
        return vocab;
    }

    private static Map<String, Integer> parseMerges(JsonNode model) throws IOException {
        Map<String, Integer> ranks = new HashMap<>();
        JsonNode merges = model.get("merges");
        if (merges == null || merges.isNull()) {
            return ranks;
        }
        if (!merges.isArray()) {
            throw new IOException("Invalid tokenizer.json: model.merges must be an array");
        }
        int rank = 0;
        for (JsonNode entry : merges) {
            String left;
            String right;
            if (entry.isTextual()) {
                String text = entry.asText();
                int separator = text.indexOf(' ');
                if (separator <= 0 || separator == text.length() - 1) {
                    throw new IOException("Invalid tokenizer.json merge entry: " + text);
                }
                left = text.substring(0, separator);
                right = text.substring(separator + 1);
            } else if (entry.isArray()
                    && entry.size() == 2
                    && entry.get(0).isTextual()
                    && entry.get(1).isTextual()) {
                left = entry.get(0).asText();
                right = entry.get(1).asText();
            } else {
                throw new IOException("Invalid tokenizer.json merge entry: " + entry);
            }
            ranks.putIfAbsent(pairKey(left, right), rank);
            rank++;
        }
        return ranks;
    }

    private static Integer resolveUnkToken(
            JsonNode model,
            Map<String, Integer> vocab,
            Map<String, Integer> addedTokenIds) {
        JsonNode unkNode = model.get("unk_token");
        if (unkNode == null || !unkNode.isTextual()) {
            return null;
        }
        String unk = unkNode.asText();
        Integer id = vocab.get(unk);
        return id != null ? id : addedTokenIds.get(unk);
    }

    private static int readId(JsonNode node, String label) throws IOException {
        if (node == null || !node.isIntegralNumber()) {
            throw new IOException("Invalid tokenizer.json: " + label + " id must be an integer");
        }
        long value = node.asLong();
        if (value < 0 || value > Integer.MAX_VALUE) {
            throw new IOException("Invalid tokenizer.json: " + label + " id out of range: " + value);
        }
        return (int) value;
    }

    /** Prefers the JSON pre-tokenizer regex when Java-compatible, else Qwen2's default. */
    private static Pattern parsePreTokenizer(JsonNode root) {
        String regex = findPreTokenizerRegex(root.get("pre_tokenizer"));
        if (regex != null && !regex.isBlank()) {
            try {
                return Pattern.compile(regex, REGEX_FLAGS);
            } catch (PatternSyntaxException ignored) {
                // Java regex syntax differs slightly from Rust regex; fall back to the Qwen2 pattern.
            }
        }
        return DEFAULT_PRETOKENIZER_PATTERN;
    }

    private static String findPreTokenizerRegex(JsonNode node) {
        if (node == null || !node.isObject()) {
            return null;
        }
        JsonNode pattern = node.get("pattern");
        if (pattern != null) {
            if (pattern.isTextual()) {
                return pattern.asText();
            }
            if (pattern.isObject() && pattern.has("Regex") && pattern.get("Regex").isTextual()) {
                return pattern.get("Regex").asText();
            }
        }
        JsonNode children = node.get("pretokenizers");
        if (children != null && children.isArray()) {
            for (JsonNode child : children) {
                String found = findPreTokenizerRegex(child);
                if (found != null) {
                    return found;
                }
            }
        }
        return null;
    }

    /** Builds the GPT-2/Qwen2 byte-to-Unicode mapping table once per JVM. */
    private static char[] buildByteToUnicode() {
        boolean[] direct = new boolean[256];
        List<Integer> bytes = new ArrayList<>(256);
        List<Integer> codePoints = new ArrayList<>(256);
        for (int value = 33; value <= 126; value++) {
            direct[value] = true;
            bytes.add(value);
            codePoints.add(value);
        }
        for (int value = 161; value <= 172; value++) {
            direct[value] = true;
            bytes.add(value);
            codePoints.add(value);
        }
        for (int value = 174; value <= 255; value++) {
            direct[value] = true;
            bytes.add(value);
            codePoints.add(value);
        }
        int offset = 0;
        for (int value = 0; value < 256; value++) {
            if (!direct[value]) {
                bytes.add(value);
                codePoints.add(256 + offset);
                offset++;
            }
        }
        char[] mapping = new char[256];
        for (int index = 0; index < bytes.size(); index++) {
            mapping[bytes.get(index)] = (char) (int) codePoints.get(index);
        }
        return mapping;
    }

    private static long[] toLongArray(List<Integer> ids) {
        long[] result = new long[ids.size()];
        for (int index = 0; index < ids.size(); index++) {
            result[index] = ids.get(index);
        }
        return result;
    }

    private record AddedToken(String content, int id) {
    }
}
