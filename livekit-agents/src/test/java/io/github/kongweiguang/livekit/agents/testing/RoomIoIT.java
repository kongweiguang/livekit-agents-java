/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.internal.roomio.LiveKitWire;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.RoomListener;
import io.github.kongweiguang.livekit.rtc.audio.AudioStream;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.RemoteAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Real two-room WSL livekit-server verification for Direct RoomIO and wire compatibility. */
@Timeout(120)
class RoomIoIT {

    @Test
    void directRoomChatTranscriptionAudioAndTeardown() throws Exception {
        String livekitUrl = firstNonBlank(
                System.getProperty("livekit.url"), System.getenv("LIVEKIT_URL"));
        assumeTrue(livekitUrl != null, "livekit.url not configured; skipping live E2E");
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured and not on classpath; skipping live E2E");
        String apiKey = propertyOrDefault("livekit.apiKey", "devkey");
        String apiSecret = propertyOrDefault("livekit.apiSecret", "secret");
        String roomName = "livekit-agents-java-roomio-" + UUID.randomUUID();
        String agentToken = token(apiKey, apiSecret, roomName, "agent", "Agent");
        String userToken = token(apiKey, apiSecret, roomName, "user", "User");

        Room agentRoom = new Room();
        Room userRoom = new Room();
        AgentSession session = null;
        AudioStream subscribedStream = null;
        try {
            CountDownLatch audioSubscribed = new CountDownLatch(1);
            AtomicReference<RemoteTrackPublication> audioPublication = new AtomicReference<>();
            AtomicReference<RemoteAudioTrack> audioTrack = new AtomicReference<>();
            userRoom.addListener(new RoomListener() {
                @Override
                public void onTrackSubscribed(
                        Room room,
                        RemoteTrack track,
                        RemoteTrackPublication publication,
                        RemoteParticipant participant) {
                    if ("agent".equals(participant.identity())
                            && track instanceof RemoteAudioTrack remoteAudio
                            && LiveKitWire.AUDIO_TRACK_NAME.equals(publication.name())) {
                        audioPublication.set(publication);
                        audioTrack.set(remoteAudio);
                        audioSubscribed.countDown();
                    }
                }
            });
            CompletableFuture<ReceivedTranscript> transcript = new CompletableFuture<>();
            userRoom.registerTextStreamHandler(LiveKitWire.TOPIC_TRANSCRIPTION,
                    (reader, senderIdentity) -> Thread.ofVirtual()
                            .name("roomio-it-transcript-reader")
                            .start(() -> {
                                StringBuilder text = new StringBuilder();
                                try {
                                    // Incremental EOS merges trailer attributes before nextChunk
                                    // returns null; readAll may complete and close before that merge.
                                    for (String chunk : reader) {
                                        text.append(chunk);
                                    }
                                    Map<String, String> attributes = reader.info().attributes();
                                    String trackId = attributes.get(
                                            LiveKitWire.ATTRIBUTE_TRANSCRIPTION_TRACK_ID);
                                    if ("true".equals(attributes.get(
                                                    LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL))
                                            && trackId != null && !trackId.isBlank()) {
                                        // User snapshots may arrive first and have no microphone
                                        // track. Wait for the agent's audio-attributed final delta.
                                        transcript.complete(new ReceivedTranscript(
                                                text.toString(), senderIdentity, attributes));
                                    }
                                } catch (Throwable failure) {
                                    transcript.completeExceptionally(failure);
                                } finally {
                                    reader.close();
                                }
                            }));

            userRoom.connect(livekitUrl, userToken).get(20, TimeUnit.SECONDS);
            agentRoom.connect(livekitUrl, agentToken).get(20, TimeUnit.SECONDS);
            session = new AgentSession(SessionOptions.builder()
                    .turnHandling(TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build())
                    .sessionCloseTimeout(Duration.ofSeconds(5))
                    .build());
            session.start(
                    Agent.builder().build(),
                    agentRoom,
                    RoomOptions.builder().participantIdentity(null).build())
                    .get(20, TimeUnit.SECONDS);

            awaitCondition("lk.agent.state=listening", () -> {
                RemoteParticipant agent = userRoom.remoteParticipants().get("agent");
                return agent != null
                        && "listening".equals(agent.attributes().get(
                                LiveKitWire.ATTRIBUTE_AGENT_STATE));
            });
            assertThat(audioSubscribed.await(20, TimeUnit.SECONDS))
                    .as("user subscribed to roomio_audio")
                    .isTrue();
            assertThat(audioPublication.get().name()).isEqualTo(LiveKitWire.AUDIO_TRACK_NAME);
            subscribedStream = AudioStream.fromTrack(
                    audioTrack.get(),
                    AudioStream.Options.builder()
                            .sampleRate(48_000)
                            .numChannels(1)
                            .frameSizeMs(20)
                            .build());

            userRoom.localParticipant().sendText("hello roomio", LiveKitWire.TOPIC_CHAT)
                    .get(20, TimeUnit.SECONDS);
            ReceivedTranscript received = transcript.get(20, TimeUnit.SECONDS);
            assertThat(received.text()).isEqualTo("hello roomio");
            assertThat(received.senderIdentity()).isEqualTo("agent");
            assertThat(received.attributes())
                    .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL, "true");
            assertThat(received.attributes().get(
                    LiveKitWire.ATTRIBUTE_TRANSCRIPTION_SEGMENT_ID)).isNotBlank();
            assertThat(received.attributes().get(
                    LiveKitWire.ATTRIBUTE_TRANSCRIPTION_TRACK_ID)).isNotBlank();

            AgentSession closingSession = session;
            closingSession.close();
            closingSession.closed().get(10, TimeUnit.SECONDS);
            session = null;
            assertThat(agentRoom.isConnected())
                    .as("session.close must not close the caller-owned agent Room")
                    .isTrue();
            assertThat(userRoom.isConnected()).isTrue();
            awaitCondition("RoomIO audio publication removed",
                    () -> agentRoom.localParticipant().trackPublications().isEmpty());
        } finally {
            if (session != null) {
                try {
                    session.close();
                    session.closed().get(10, TimeUnit.SECONDS);
                } catch (Throwable ignored) {
                    // Best-effort cleanup after a failed assertion.
                }
            }
            if (subscribedStream != null) {
                try {
                    subscribedStream.close();
                } catch (Throwable ignored) {
                    // Best-effort cleanup.
                }
            }
            try {
                userRoom.unregisterTextStreamHandler(LiveKitWire.TOPIC_TRANSCRIPTION);
            } catch (Throwable ignored) {
                // The room may already be disconnected.
            }
            disconnectQuietly(agentRoom);
            disconnectQuietly(userRoom);
            closeQuietly(agentRoom);
            closeQuietly(userRoom);
            LiveKitRtc.shutdown();
        }
    }

    static void awaitCondition(String description, BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Timed out waiting for " + description);
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(10));
        }
    }

    static boolean nativeLibraryAvailable() {
        String configured = System.getProperty("livekit.ffi.path");
        if (configured != null && !configured.isBlank()) {
            return true;
        }
        String env = System.getenv("LIVEKIT_LIB_PATH");
        if (env != null && !env.isBlank()) {
            return true;
        }
        String os = System.getProperty("os.name", "").toLowerCase();
        String arch = System.getProperty("os.arch", "").toLowerCase();
        String classifier;
        String library;
        if (os.contains("win")) {
            classifier = arch.contains("aarch64") ? "windows-aarch64" : "windows-x86_64";
            library = "livekit_ffi.dll";
        } else if (os.contains("mac") || os.contains("darwin")) {
            classifier = arch.contains("aarch64") || arch.contains("arm64")
                    ? "macos-arm64" : "macos-x86_64";
            library = "liblivekit_ffi.dylib";
        } else {
            classifier = arch.contains("aarch64") || arch.contains("arm64")
                    ? "linux-aarch64" : "linux-x86_64";
            library = "liblivekit_ffi.so";
        }
        return RoomIoIT.class.getClassLoader().getResource(
                "META-INF/livekit-ffi/" + classifier + "/" + library) != null;
    }

    static String propertyOrDefault(String key, String fallback) {
        String value = System.getProperty(key);
        return value == null || value.isBlank() ? fallback : value;
    }

    static String firstNonBlank(String... values) {
        for (String value : values) {
            if (value != null && !value.isBlank()) {
                return value;
            }
        }
        return null;
    }

    static void disconnectQuietly(Room room) {
        try {
            if (room.isConnected()) {
                room.disconnect().get(10, TimeUnit.SECONDS);
            }
        } catch (Throwable ignored) {
            // Best-effort cleanup.
        }
    }

    static void closeQuietly(Room room) {
        try {
            room.close();
        } catch (Throwable ignored) {
            // Best-effort cleanup.
        }
    }

    /** Minimal HS256 LiveKit access token, identical to the RTC live-server test contract. */
    static String token(
            String apiKey, String apiSecret, String roomName, String identity, String name) {
        Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
        String header = encoder.encodeToString(
                "{\"alg\":\"HS256\",\"typ\":\"JWT\"}".getBytes(StandardCharsets.UTF_8));
        long now = Instant.now().getEpochSecond();
        String payloadJson = "{"
                + "\"iss\":\"" + jsonEscape(apiKey) + "\","
                + "\"sub\":\"" + jsonEscape(identity) + "\","
                + "\"name\":\"" + jsonEscape(name) + "\","
                + "\"nbf\":" + (now - 5) + ","
                + "\"exp\":" + (now + 3600) + ","
                + "\"video\":{"
                + "\"room\":\"" + jsonEscape(roomName) + "\","
                + "\"roomJoin\":true,"
                + "\"canPublish\":true,"
                + "\"canSubscribe\":true,"
                + "\"canPublishData\":true,"
                + "\"canUpdateOwnMetadata\":true"
                + "}}";
        String payload = encoder.encodeToString(payloadJson.getBytes(StandardCharsets.UTF_8));
        String signingInput = header + "." + payload;
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(
                    apiSecret.getBytes(StandardCharsets.UTF_8), "HmacSHA256"));
            return signingInput + "." + encoder.encodeToString(
                    mac.doFinal(signingInput.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception failure) {
            throw new IllegalStateException("Failed to sign LiveKit test token", failure);
        }
    }

    private static String jsonEscape(String value) {
        return Objects.requireNonNull(value, "value")
                .replace("\\", "\\\\")
                .replace("\"", "\\\"");
    }

    private record ReceivedTranscript(
            String text, String senderIdentity, Map<String, String> attributes) {
    }
}
