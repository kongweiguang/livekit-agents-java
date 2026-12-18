/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.internal.roomio.LiveKitWire;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.TextStreamConfig;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.TextWriterPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO.RoomTransport;
import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptPublisher;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.Test;

class TranscriptPublisherTest {

    @Test
    void deltaStreamingReusesWriterAndClosesWithFinalTrailer() {
        FakeTransport transport = new FakeTransport();
        TranscriptPublisher publisher = new TranscriptPublisher(
                transport, "agent", "track-1", true);

        publisher.sendTranscription("hel", false).join();
        publisher.sendTranscription("lo", true).join();

        assertThat(transport.opened).hasSize(1);
        FakeWriter writer = transport.opened.get(0);
        assertThat(writer.writes).containsExactly("hel", "lo");
        assertThat(writer.closeAttributes)
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL, "true");
        assertThat(transport.configs.get(0).attributes())
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL, "false");
        assertThat(writer.closeAttributes)
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_SEGMENT_ID,
                        transport.configs.get(0).attributes().get(
                                LiveKitWire.ATTRIBUTE_TRANSCRIPTION_SEGMENT_ID))
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_TRACK_ID, "track-1");
        assertThat(transport.configs.get(0).senderIdentity()).isEqualTo("agent");
    }

    @Test
    void wholeSnapshotModeKeepsSegmentAndTrackStable() {
        FakeTransport transport = new FakeTransport();
        TranscriptPublisher publisher = new TranscriptPublisher(
                transport, "user", "mic-1", false);

        publisher.sendTranscription("hel", false).join();
        publisher.sendTranscription("hello", true).join();

        assertThat(transport.sentTexts).containsExactly("hel", "hello");
        assertThat(transport.sentConfigs).hasSize(2);
        String segmentId = transport.sentConfigs.get(0).attributes()
                .get(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_SEGMENT_ID);
        assertThat(segmentId).isNotBlank();
        assertThat(transport.sentConfigs.get(1).attributes())
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_SEGMENT_ID, segmentId)
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_TRACK_ID, "mic-1")
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL, "true");
        assertThat(transport.sentConfigs.get(0).attributes())
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL, "false");
        assertThat(transport.sentConfigs).allMatch(config ->
                "user".equals(config.senderIdentity()));
    }

    @Test
    void lateInterimIsSuppressedUntilExplicitNextSegment() {
        FakeTransport transport = new FakeTransport();
        TranscriptPublisher publisher = new TranscriptPublisher(
                transport, "user", "mic-1", false);
        publisher.sendTranscription("first", false).join();
        publisher.sendTranscription("first final", true).join();
        String firstSegment = publisher.currentSegmentId().orElseThrow();
        int published = transport.sentTexts.size();

        publisher.sendTranscription("late interim", false).join();
        assertThat(transport.sentTexts).hasSize(published);
        assertThat(publisher.currentSegmentId()).contains(firstSegment);

        publisher.startSegment().join();
        publisher.sendTranscription("next", false).join();
        assertThat(publisher.currentSegmentId()).isPresent();
        assertThat(publisher.currentSegmentId().orElseThrow()).isNotEqualTo(firstSegment);
        assertThat(transport.sentTexts).containsExactly("first", "first final", "next");
    }

    @Test
    void sendTextPublishesCompleteDeltaSegmentForSessionBridge() {
        FakeTransport transport = new FakeTransport();
        TranscriptPublisher publisher = new TranscriptPublisher(
                transport, "agent", null, true);

        publisher.sendText("reply").join();

        assertThat(transport.opened).hasSize(1);
        assertThat(transport.opened.get(0).writes).containsExactly("reply");
        assertThat(transport.opened.get(0).closeAttributes)
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL, "true");
        publisher.close();
    }

    private static final class FakeTransport implements RoomTransport {
        private final List<FakeWriter> opened = new ArrayList<>();
        private final List<TextStreamConfig> configs = new ArrayList<>();
        private final List<String> sentTexts = new ArrayList<>();
        private final List<TextStreamConfig> sentConfigs = new ArrayList<>();

        @Override
        public CompletableFuture<TextWriterPort> streamText(
                String topic, TextStreamConfig config) {
            assertThat(topic).isEqualTo(LiveKitWire.TOPIC_TRANSCRIPTION);
            FakeWriter writer = new FakeWriter();
            opened.add(writer);
            configs.add(config);
            return CompletableFuture.completedFuture(writer);
        }

        @Override
        public CompletableFuture<Void> sendText(
                String text, String topic, TextStreamConfig config) {
            assertThat(topic).isEqualTo(LiveKitWire.TOPIC_TRANSCRIPTION);
            sentTexts.add(text);
            sentConfigs.add(config);
            return CompletableFuture.completedFuture(null);
        }
    }

    private static final class FakeWriter implements TextWriterPort {
        private final List<String> writes = new ArrayList<>();
        private Map<String, String> closeAttributes = Map.of();

        @Override
        public CompletableFuture<Void> write(String delta) {
            writes.add(delta);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> closeAsync(
                String reason, Map<String, String> attributes) {
            closeAttributes = attributes;
            return CompletableFuture.completedFuture(null);
        }
    }
}
