/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eou.onnx;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Builds tiny Qwen2-format tokenizer fixtures without external model files. */
final class TokenizerTestFixtures {
    private TokenizerTestFixtures() {
    }

    /** Purpose-built byte-level vocabulary and merges covering ASCII and UTF-8 CJK bytes. */
    static String tinyTokenizerJson(boolean arrayMerges) throws IOException {
        Map<String, Integer> vocab = new LinkedHashMap<>();
        for (int value = 0; value < 256; value++) {
            vocab.put(String.valueOf(byteToUnicode(value)), value);
        }

        List<String[]> merges = new ArrayList<>();
        merges.add(new String[] {"h", "e"});
        merges.add(new String[] {"l", "l"});
        merges.add(new String[] {"he", "ll"});
        merges.add(new String[] {"hell", "o"});
        vocab.put("he", 256);
        vocab.put("ll", 257);
        vocab.put("hell", 258);
        vocab.put("hello", 259);

        String niPrefix = new String(
                new char[] {byteToUnicode(0xE4), byteToUnicode(0xBD)});
        String ni = niPrefix + byteToUnicode(0xA0);
        String haoPrefix = new String(
                new char[] {byteToUnicode(0xE5), byteToUnicode(0xA5)});
        String hao = haoPrefix + byteToUnicode(0xBD);
        merges.add(new String[] {
                String.valueOf(byteToUnicode(0xE4)),
                String.valueOf(byteToUnicode(0xBD))});
        merges.add(new String[] {niPrefix, String.valueOf(byteToUnicode(0xA0))});
        merges.add(new String[] {
                String.valueOf(byteToUnicode(0xE5)),
                String.valueOf(byteToUnicode(0xA5))});
        merges.add(new String[] {haoPrefix, String.valueOf(byteToUnicode(0xBD))});
        merges.add(new String[] {ni, hao});
        vocab.put(niPrefix, 260);
        vocab.put(ni, 261);
        vocab.put(haoPrefix, 262);
        vocab.put(hao, 263);
        vocab.put(ni + hao, 264);

        Map<String, Object> root = new LinkedHashMap<>();
        root.put("version", "1.0");
        List<Map<String, Object>> addedTokens = new ArrayList<>();
        addedTokens.add(addedToken("<|im_start|>", 1000));
        addedTokens.add(addedToken("<|im_end|>", 1001));
        addedTokens.add(addedToken("<|endoftext|>", 1002));
        root.put("added_tokens", addedTokens);
        root.put("normalizer", null);
        root.put("pre_tokenizer", Map.of(
                "type", "Sequence",
                "pretokenizers", List.of(
                        Map.of(
                                "type", "Split",
                                "pattern", Map.of(
                                        "Regex",
                                        "(?i:'s|'t|'re|'ve|'m|'ll|'d)"
                                                + "|[^\\r\\n\\p{L}\\p{N}]?\\p{L}+"
                                                + "|\\p{N}"
                                                + "| ?[^\\s\\p{L}\\p{N}]+[\\r\\n]*"
                                                + "|\\s*[\\r\\n]+"
                                                + "|\\s+(?!\\S)"
                                                + "|\\s+"),
                                "behavior", "Isolated",
                                "invert", false),
                        Map.of(
                                "type", "ByteLevel",
                                "add_prefix_space", false,
                                "trim_offsets", true,
                                "use_regex", false))));

        Map<String, Object> model = new LinkedHashMap<>();
        model.put("type", "BPE");
        model.put("vocab", vocab);
        List<Object> serializedMerges = new ArrayList<>();
        for (String[] merge : merges) {
            if (arrayMerges) {
                serializedMerges.add(List.of(merge[0], merge[1]));
            } else {
                serializedMerges.add(merge[0] + " " + merge[1]);
            }
        }
        model.put("merges", serializedMerges);
        model.put("unk_token", null);
        root.put("model", model);

        try {
            return new ObjectMapper().writeValueAsString(root);
        } catch (JsonProcessingException failure) {
            throw new IOException("Failed to serialize test tokenizer", failure);
        }
    }

    static String byteLevelEncoded(String text) {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        StringBuilder encoded = new StringBuilder(bytes.length);
        for (byte value : bytes) {
            encoded.append(byteToUnicode(value & 0xFF));
        }
        return encoded.toString();
    }

    /** Independent copy of the GPT-2/Qwen2 byte-to-Unicode table for fixture construction. */
    static char byteToUnicode(int value) {
        boolean direct = (value >= 33 && value <= 126)
                || (value >= 161 && value <= 172)
                || (value >= 174 && value <= 255);
        if (direct) {
            return (char) value;
        }
        int offset = 0;
        for (int candidate = 0; candidate < value; candidate++) {
            boolean candidateDirect = (candidate >= 33 && candidate <= 126)
                    || (candidate >= 161 && candidate <= 172)
                    || (candidate >= 174 && candidate <= 255);
            if (!candidateDirect) {
                offset++;
            }
        }
        return (char) (256 + offset);
    }

    private static Map<String, Object> addedToken(String content, int id) {
        Map<String, Object> token = new LinkedHashMap<>();
        token.put("id", id);
        token.put("content", content);
        token.put("single_word", false);
        token.put("lstrip", false);
        token.put("rstrip", false);
        token.put("normalized", false);
        token.put("special", true);
        return token;
    }
}
