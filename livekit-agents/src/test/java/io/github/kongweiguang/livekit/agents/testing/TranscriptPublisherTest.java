/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.internal.roomio.LiveKitWire;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TextStreamConfig;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TextWriterPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport;
import io.github.kongweiguang.livekit.agents.internal.roomio.TranscriptPublisher;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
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

    @Test
    void multiFinalTranscriptionsRotateSegmentsAndPublishEveryFinalTurn() {
        FakeTransport snapshotTransport = new FakeTransport();
        TranscriptPublisher snapshots = new TranscriptPublisher(
                snapshotTransport, "user", "mic-1", false);
        snapshots.sendTranscription("first final", true).join();
        snapshots.sendTranscription("second final", true).join();

        assertThat(snapshotTransport.sentTexts)
                .containsExactly("first final", "second final");
        String firstSegment = snapshotTransport.sentConfigs.get(0).attributes()
                .get(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_SEGMENT_ID);
        String secondSegment = snapshotTransport.sentConfigs.get(1).attributes()
                .get(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_SEGMENT_ID);
        assertThat(firstSegment).isNotBlank();
        assertThat(secondSegment).isNotBlank().isNotEqualTo(firstSegment);
        assertThat(snapshotTransport.sentConfigs)
                .allMatch(config -> "true".equals(config.attributes()
                        .get(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL)));

        FakeTransport deltaTransport = new FakeTransport();
        TranscriptPublisher delta = new TranscriptPublisher(
                deltaTransport, "user", "mic-1", true);
        delta.sendTranscription("one", true).join();
        delta.sendTranscription("two", true).join();
        assertThat(deltaTransport.opened).hasSize(2);
        assertThat(deltaTransport.opened.get(0).writes).containsExactly("one");
        assertThat(deltaTransport.opened.get(1).writes).containsExactly("two");
        assertThat(deltaTransport.opened)
                .allMatch(writer -> "true".equals(writer.closeAttributes.get(
                        LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL)));
    }

    @Test
    void finalDeltaPropagatesWriteFailureInsteadOfSwallowingItOnClose() {
        FakeTransport transport = new FakeTransport();
        TranscriptPublisher publisher = new TranscriptPublisher(
                transport, "agent", "track-1", true);
        publisher.sendTranscription("hel", false).join();
        FakeWriter writer = transport.opened.get(0);
        writer.failWrites = true;

        CompletableFuture<Void> finalSend = publisher.sendTranscription("lo", true);

        assertThatThrownBy(finalSend::join)
                .hasRootCauseMessage("write failed");
        assertThat(writer.closeAttributes)
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL, "true");
    }

    @Test
    void closeDuringPendingStreamTextClosesOpenedWriterWithoutRetainingIt() throws Exception {
        FakeTransport transport = new FakeTransport();
        CompletableFuture<TextWriterPort> pendingOpen = new CompletableFuture<>();
        transport.pendingStream = pendingOpen;
        TranscriptPublisher publisher = new TranscriptPublisher(
                transport, "agent", "track-1", true);

        CompletableFuture<Void> send = publisher.sendTranscription("late", false);
        assertThat(transport.streamCalled.await(1, TimeUnit.SECONDS)).isTrue();
        publisher.close();

        FakeWriter writer = new FakeWriter();
        pendingOpen.complete(writer);
        assertThat(writer.closedLatch.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(writer.closeAttributes)
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL, "true");
        assertThat(send).isCompletedExceptionally();
        Field openWriters = TranscriptPublisher.class.getDeclaredField("openWriters");
        openWriters.setAccessible(true);
        assertThat((Map<?, ?>) openWriters.get(publisher)).isEmpty();
    }

    private static final class FakeTransport implements RoomTransport {
        private final List<FakeWriter> opened = new ArrayList<>();
        private final List<TextStreamConfig> configs = new ArrayList<>();
        private final List<String> sentTexts = new ArrayList<>();
        private final List<TextStreamConfig> sentConfigs = new ArrayList<>();
        private final CountDownLatch streamCalled = new CountDownLatch(1);
        private volatile CompletableFuture<TextWriterPort> pendingStream;

        @Override
        public CompletableFuture<TextWriterPort> streamText(
                String topic, TextStreamConfig config) {
            assertThat(topic).isEqualTo(LiveKitWire.TOPIC_TRANSCRIPTION);
            streamCalled.countDown();
            if (pendingStream != null) {
                return pendingStream;
            }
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
        private final CountDownLatch closedLatch = new CountDownLatch(1);
        private volatile Map<String, String> closeAttributes = Map.of();
        private volatile boolean failWrites;

        @Override
        public CompletableFuture<Void> write(String delta) {
            writes.add(delta);
            if (failWrites) {
                return CompletableFuture.failedFuture(
                        new IllegalStateException("write failed"));
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> closeAsync(
                String reason, Map<String, String> attributes) {
            closeAttributes = attributes;
            closedLatch.countDown();
            return CompletableFuture.completedFuture(null);
        }
    }
}
