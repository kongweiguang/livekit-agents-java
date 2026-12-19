/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static io.github.kongweiguang.livekit.agents.testing.RoomIoIT.*;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.internal.roomio.LiveKitWire;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm.LlmChunk;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechEvent;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.model.Vad.VadEvent;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.LiveKitRtc;
import io.github.kongweiguang.livekit.rtc.Room;
import io.github.kongweiguang.livekit.rtc.RoomListener;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrameEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioSource;
import io.github.kongweiguang.livekit.rtc.audio.AudioStream;
import io.github.kongweiguang.livekit.rtc.participant.RemoteParticipant;
import io.github.kongweiguang.livekit.rtc.track.LocalAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.LocalTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.RemoteAudioTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrack;
import io.github.kongweiguang.livekit.rtc.track.RemoteTrackPublication;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import io.github.kongweiguang.livekit.rtc.track.TrackPublishOptions;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Real two-room audio -> agents pipeline -> audio/transcription verification, gated like RoomIoIT. */
@Timeout(120)
class VoicePipelineIT {

    @Test
    void realUserAudioProducesReplyAudioAndTranscription() throws Exception {
        String livekitUrl = firstNonBlank(
                System.getProperty("livekit.url"), System.getenv("LIVEKIT_URL"));
        assumeTrue(livekitUrl != null, "livekit.url not configured; skipping live E2E");
        assumeTrue(nativeLibraryAvailable(),
                "livekit-ffi native library not configured and not on classpath; skipping live E2E");
        String apiKey = propertyOrDefault("livekit.apiKey", "devkey");
        String apiSecret = propertyOrDefault("livekit.apiSecret", "secret");
        String roomName = "livekit-agents-java-voice-" + UUID.randomUUID();
        String agentToken = token(apiKey, apiSecret, roomName, "agent", "Agent");
        String userToken = token(apiKey, apiSecret, roomName, "user", "User");

        Room agentRoom = new Room();
        Room userRoom = new Room();
        AgentSession session = null;
        AudioSource userSource = null;
        AudioStream replyStream = null;
        try {
            CountDownLatch replyTrackSubscribed = new CountDownLatch(1);
            AtomicReference<RemoteAudioTrack> replyTrack = new AtomicReference<>();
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
                        replyTrack.set(remoteAudio);
                        replyTrackSubscribed.countDown();
                    }
                }
            });
            CompletableFuture<ReceivedTranscript> transcript = new CompletableFuture<>();
            userRoom.registerTextStreamHandler(LiveKitWire.TOPIC_TRANSCRIPTION,
                    (reader, senderIdentity) -> Thread.ofVirtual()
                            .name("voice-pipeline-it-transcript")
                            .start(() -> {
                                StringBuilder text = new StringBuilder();
                                try {
                                    for (String chunk : reader) {
                                        text.append(chunk);
                                    }
                                    Map<String, String> attributes = reader.info().attributes();
                                    if ("agent".equals(senderIdentity)
                                            && "true".equals(attributes.get(
                                                    LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL))) {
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
            userSource = new AudioSource(48_000, 1, 200);
            LocalAudioTrack userTrack = LocalAudioTrack.createAudioTrack(
                    "deterministic-user-voice", userSource);
            LocalTrackPublication userPublication = userRoom.localParticipant().publishTrack(
                    userTrack,
                    TrackPublishOptions.builder().source(TrackSource.MICROPHONE).build())
                    .get(20, TimeUnit.SECONDS);

            session = new AgentSession(SessionOptions.builder()
                    .turnHandling(TurnHandlingOptions.builder()
                            .turnMode(TurnMode.VAD)
                            .endpointing(EndpointingOptions.fixed(
                                    Duration.ofMillis(100),
                                    Duration.ofSeconds(2),
                                    Duration.ofMillis(500)))
                            .build())
                    .vad(new TwoFrameVad())
                    .stt(new TwoFrameStt())
                    .llm((request, token) -> AsyncStream.of(List.of(
                            LlmChunk.text("hello "), LlmChunk.text("user"))))
                    .tts(Tts.adaptWithTokenizer((text, options, token) ->
                            CompletableFuture.completedFuture(AudioFrame.fromPcm16(
                                    new short[480], 24_000, 1))))
                    .sessionCloseTimeout(Duration.ofSeconds(5))
                    .build());
            session.start(Agent.builder().instructions("Reply briefly").build(),
                    agentRoom, RoomOptions.defaults()).get(20, TimeUnit.SECONDS);

            assertThat(replyTrackSubscribed.await(20, TimeUnit.SECONDS))
                    .as("user subscribed to the agent reply track")
                    .isTrue();
            replyStream = AudioStream.fromTrack(
                    replyTrack.get(),
                    AudioStream.Options.builder()
                            .sampleRate(48_000)
                            .numChannels(1)
                            .frameSizeMs(20)
                            .build());
            String userTrackSid = userPublication.sid();
            awaitCondition("agent subscribed to user audio", () -> {
                RemoteParticipant user = agentRoom.remoteParticipants().get("user");
                if (user == null) {
                    return false;
                }
                RemoteTrackPublication publication = user.trackPublications().get(userTrackSid);
                return publication != null && publication.track() != null;
            });

            for (int frame = 0; frame < 2; frame++) {
                userSource.captureFrame(AudioFrame.fromPcm16(
                        new short[960], 48_000, 1)).get(20, TimeUnit.SECONDS);
            }

            Optional<AudioFrameEvent> replyFrame = replyStream.pollFrame(Duration.ofSeconds(20));
            assertThat(replyFrame).isPresent();
            assertThat(replyFrame.orElseThrow().frame().samplesPerChannel()).isPositive();
            ReceivedTranscript received = transcript.get(20, TimeUnit.SECONDS);
            assertThat(received.text()).isEqualTo("hello user");
            assertThat(received.senderIdentity()).isEqualTo("agent");
            assertThat(received.attributes())
                    .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL, "true");
            assertThat(received.attributes().get(
                    LiveKitWire.ATTRIBUTE_TRANSCRIPTION_TRACK_ID)).isNotBlank();
        } finally {
            if (session != null) {
                try {
                    session.close();
                    session.closed().get(10, TimeUnit.SECONDS);
                } catch (Throwable ignored) {
                    // Best-effort cleanup after a failed assertion.
                }
            }
            if (replyStream != null) {
                try {
                    replyStream.close();
                } catch (Throwable ignored) {
                    // Best-effort cleanup.
                }
            }
            if (userSource != null) {
                try {
                    userSource.close();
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

    /** Emits one deterministic utterance boundary for the first two received PCM frames. */
    private static final class TwoFrameVad implements Vad {
        @Override
        public VadStream openStream(CancellationToken cancellationToken) {
            return new VadStream() {
                private final AsyncChannel<VadEvent> events = new AsyncChannel<>(8);
                private final AtomicInteger frames = new AtomicInteger();

                @Override
                public void pushFrame(AudioFrame frame) {
                    int index = frames.incrementAndGet();
                    if (index == 1) {
                        events.send(new VadEvent(VadEvent.Type.START_OF_SPEECH), cancellationToken);
                    } else if (index == 2) {
                        events.send(new VadEvent(VadEvent.Type.END_OF_SPEECH), cancellationToken);
                    }
                }

                @Override
                public void flush() {
                }

                @Override
                public void endInput() {
                    events.complete();
                }

                @Override
                public AsyncStream<VadEvent> events() {
                    return events;
                }

                @Override
                public void close() {
                    events.abort();
                }
            };
        }
    }

    /** Emits one deterministic final transcript for the same two-frame utterance. */
    private static final class TwoFrameStt implements Stt {
        @Override
        public SttStream openStream(SttOptions options, CancellationToken cancellationToken) {
            return new SttStream() {
                private final AsyncChannel<SpeechEvent> events = new AsyncChannel<>(8);
                private final AtomicInteger frames = new AtomicInteger();

                @Override
                public void pushFrame(AudioFrame frame) {
                    if (frames.incrementAndGet() == 2) {
                        events.send(SpeechEvent.finalTranscript("hello user"), cancellationToken);
                    }
                }

                @Override
                public void flush() {
                }

                @Override
                public void endInput() {
                    events.complete();
                }

                @Override
                public AsyncStream<SpeechEvent> events() {
                    return events;
                }

                @Override
                public void close() {
                    events.abort();
                }
            };
        }
    }

    private record ReceivedTranscript(
            String text, String senderIdentity, Map<String, String> attributes) {
    }
}
