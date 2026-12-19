/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.examples;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Base64;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;

/**
 * Minimal pure-JDK HS256 JWT generator for local LiveKit dev servers.
 *
 * <p>It deliberately avoids any JWT library dependency so the examples module can connect to
 * {@code livekit-server --dev} with only the JDK. The generated token grants room join, publish,
 * subscribe, data publish, and own-metadata update permissions for the requested room and identity.
 */
public final class DevAccessToken {

    private static final Base64.Encoder BASE64_URL =
            Base64.getUrlEncoder().withoutPadding();
    private static final String HEADER =
            encode("{\"alg\":\"HS256\",\"typ\":\"JWT\"}");
    private static final long DEFAULT_TTL_SECONDS = 3600;

    private DevAccessToken() {
    }

    /** Generates a dev token using the identity as the display name. */
    public static String generate(
            String apiKey, String apiSecret, String roomName, String identity) {
        return generate(apiKey, apiSecret, roomName, identity, identity);
    }

    /**
     * Generates a dev token marked as {@code ParticipantKind.AGENT} so official LiveKit React
     * frontends ({@code useVoiceAssistant}, session state orbs) recognize the Java agent.
     */
    public static String generateAgent(
            String apiKey, String apiSecret, String roomName, String identity) {
        return generate(apiKey, apiSecret, roomName, identity, identity,
                true, true, true, true, DEFAULT_TTL_SECONDS);
    }

    /** Generates a dev token with the given display name and default grants. */
    public static String generate(
            String apiKey,
            String apiSecret,
            String roomName,
            String identity,
            String name) {
        return generate(apiKey, apiSecret, roomName, identity, name, true, true, true);
    }

    /** Generates a default-grants token with an explicit positive TTL. */
    public static String generate(
            String apiKey,
            String apiSecret,
            String roomName,
            String identity,
            long ttlSeconds) {
        return generate(apiKey, apiSecret, roomName, identity, identity, ttlSeconds);
    }

    /** Generates a named token with default grants and an explicit positive TTL. */
    public static String generate(
            String apiKey,
            String apiSecret,
            String roomName,
            String identity,
            String name,
            long ttlSeconds) {
        return generate(apiKey, apiSecret, roomName, identity, name,
                true, true, true, ttlSeconds);
    }

    /** Generates a dev token with explicit publish/subscribe/data grants. */
    public static String generate(
            String apiKey,
            String apiSecret,
            String roomName,
            String identity,
            String name,
            boolean canPublish,
            boolean canSubscribe,
            boolean canPublishData) {
        return generate(apiKey, apiSecret, roomName, identity, name,
                canPublish, canSubscribe, canPublishData, DEFAULT_TTL_SECONDS);
    }

    /**
     * Validates all security- and routing-sensitive inputs before signing so blank configuration
     * fails locally with an actionable message.
     */
    public static String generate(
            String apiKey,
            String apiSecret,
            String roomName,
            String identity,
            String name,
            boolean canPublish,
            boolean canSubscribe,
            boolean canPublishData,
            long ttlSeconds) {
        return generate(apiKey, apiSecret, roomName, identity, name,
                canPublish, canSubscribe, canPublishData, false, ttlSeconds);
    }

    /**
     * Validates all security- and routing-sensitive inputs before signing and optionally marks the
     * token as a LiveKit agent participant ({@code kind: "agent"} and {@code video.agent: true}).
     */
    public static String generate(
            String apiKey,
            String apiSecret,
            String roomName,
            String identity,
            String name,
            boolean canPublish,
            boolean canSubscribe,
            boolean canPublishData,
            boolean agent,
            long ttlSeconds) {
        apiKey = requireNonBlank(apiKey, "apiKey");
        apiSecret = requireNonBlank(apiSecret, "apiSecret");
        roomName = requireNonBlank(roomName, "room");
        identity = requireNonBlank(identity, "identity");
        if (ttlSeconds <= 0) {
            throw new IllegalArgumentException("ttlSeconds must be positive");
        }
        long now = Instant.now().getEpochSecond();
        final long expiresAt;
        try {
            expiresAt = Math.addExact(now, ttlSeconds);
        } catch (ArithmeticException overflow) {
            throw new IllegalArgumentException("ttlSeconds is too large", overflow);
        }
        StringBuilder payload = new StringBuilder(256);
        payload.append('{')
                .append("\"iss\":\"").append(escape(apiKey)).append("\",")
                .append("\"sub\":\"").append(escape(identity)).append("\",");
        if (name != null && !name.isEmpty()) {
            payload.append("\"name\":\"").append(escape(name)).append("\",");
        }
        if (agent) {
            payload.append("\"kind\":\"agent\",");
        }
        payload.append("\"nbf\":").append(now - 5).append(',')
                .append("\"exp\":").append(expiresAt).append(',')
                .append("\"video\":{")
                .append("\"room\":\"").append(escape(roomName)).append("\",")
                .append("\"roomJoin\":true,");
        if (agent) {
            payload.append("\"agent\":true,");
        }
        payload.append("\"canPublish\":").append(canPublish).append(',')
                .append("\"canSubscribe\":").append(canSubscribe).append(',')
                .append("\"canPublishData\":").append(canPublishData).append(',')
                .append("\"canUpdateOwnMetadata\":true")
                .append("}}");
        String signingInput = HEADER + "." + encode(payload.toString());
        byte[] signature = sign(signingInput, apiSecret);
        return signingInput + "." + BASE64_URL.encodeToString(signature);
    }

    /** Rejects null, empty, and whitespace-only values without trimming valid credentials. */
    private static String requireNonBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    private static byte[] sign(String signingInput, String apiSecret) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(
                    apiSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8));
        } catch (Exception failure) {
            throw new IllegalStateException("Failed to sign LiveKit dev token", failure);
        }
    }

    private static String encode(String value) {
        return BASE64_URL.encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String escape(String value) {
        StringBuilder escaped = new StringBuilder(value.length() + 8);
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> escaped.append("\\\"");
                case '\\' -> escaped.append("\\\\");
                case '\b' -> escaped.append("\\b");
                case '\f' -> escaped.append("\\f");
                case '\n' -> escaped.append("\\n");
                case '\r' -> escaped.append("\\r");
                case '\t' -> escaped.append("\\t");
                default -> {
                    if (c < 0x20) {
                        escaped.append(String.format("\\u%04x", (int) c));
                    } else {
                        escaped.append(c);
                    }
                }
            }
        }
        return escaped.toString();
    }
}
