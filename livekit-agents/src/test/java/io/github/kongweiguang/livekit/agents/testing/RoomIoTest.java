/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.internal.roomio.LiveKitWire;
import io.github.kongweiguang.livekit.agents.internal.roomio.ParticipantAudioInput;
import io.github.kongweiguang.livekit.agents.internal.roomio.ParticipantAudioOutput;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomIO;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioSourcePort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioStreamConfig;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.AudioStreamPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.ParticipantInfo;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.PublicationPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.ResamplerPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TextReaderPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TextStreamConfig;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TextStreamHandler;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TextWriterPort;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TrackInfo;
import io.github.kongweiguang.livekit.agents.internal.roomio.RoomTransport.TrackListener;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.PlaybackFinishedEvent;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import io.github.kongweiguang.livekit.rtc.participant.ParticipantKind;
import io.github.kongweiguang.livekit.rtc.track.TrackKind;
import io.github.kongweiguang.livekit.rtc.track.TrackSource;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(10)
class RoomIoTest {

    @Test
    void participantSelectionHonorsDefaultKindsAndExplicitIdentity() {
        FakeTransport automaticTransport = new FakeTransport();
        automaticTransport.participants.add(participant("agent-bot", ParticipantKind.AGENT));
        automaticTransport.participants.add(participant("egress", ParticipantKind.EGRESS));
        automaticTransport.participants.add(participant("user-1", ParticipantKind.STANDARD));
        ParticipantAudioInput automatic = new ParticipantAudioInput(
                automaticTransport, RoomOptions.defaults());
        automatic.start();

        assertThat(automatic.linkedParticipant()).isPresent();
        assertThat(automatic.linkedParticipant().orElseThrow().identity()).isEqualTo("user-1");
        automatic.close();

        FakeTransport explicitTransport = new FakeTransport();
        explicitTransport.participants.add(participant("user-1", ParticipantKind.STANDARD));
        explicitTransport.participants.add(participant("user-2", ParticipantKind.STANDARD));
        RoomOptions explicitOptions = RoomOptions.builder()
                .participantIdentity("user-2")
                .participantKinds(ParticipantKind.STANDARD)
                .build();
        ParticipantAudioInput explicit = new ParticipantAudioInput(
                explicitTransport, explicitOptions);
        explicit.start();

        assertThat(explicit.linkedParticipant()).isPresent();
        assertThat(explicit.linkedParticipant().orElseThrow().identity()).isEqualTo("user-2");
        explicit.close();
    }

    @Test
    void literalAgentIdentityIsAnExactFilterRatherThanAnAutomaticSentinel() {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("user-1", ParticipantKind.STANDARD));
        transport.participants.add(participant("agent", ParticipantKind.STANDARD));
        ParticipantAudioInput input = new ParticipantAudioInput(
                transport,
                RoomOptions.builder().participantIdentity("agent").build());

        input.start();

        assertThat(input.linkedParticipant()).isPresent();
        assertThat(input.linkedParticipant().orElseThrow().identity()).isEqualTo("agent");
        input.close();
    }

    @Test
    void trackHotSwapKeepsSingleChannelOpenAndDownmixesToMono() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantInfo user = participant("user", ParticipantKind.STANDARD);
        transport.participants.add(user);
        RoomOptions options = RoomOptions.builder()
                .inputSampleRate(16_000)
                .inputChannels(1)
                .inputFrameSizeMs(20)
                .noiseCancellation(true)
                .build();
        ParticipantAudioInput input = new ParticipantAudioInput(transport, options);
        input.start();
        TrackInfo first = track("mic-1", "user");
        TrackInfo second = track("mic-2", "user");

        transport.emitTrackSubscribed(first, participant("user", ParticipantKind.STANDARD, first));
        FakeStream firstStream = transport.streams.get("mic-1");
        firstStream.offer(stereoFrame(100, 200, 300, 500));
        AudioFrame firstFrame = nextFrame(input);
        assertThat(firstFrame.numChannels()).isEqualTo(1);
        assertThat(firstFrame.pcm16()).containsExactly(150, 400);
        assertThat(transport.streamConfigs.get(0).sampleRate()).isEqualTo(16_000);
        assertThat(transport.streamConfigs.get(0).numChannels()).isEqualTo(1);
        assertThat(transport.streamConfigs.get(0).frameSizeMs()).isEqualTo(20);
        assertThat(transport.streamConfigs.get(0).noiseCancellation()).isTrue();

        transport.emitTrackSubscribed(second,
                participant("user", ParticipantKind.STANDARD, first, second));
        FakeStream secondStream = transport.streams.get("mic-2");
        secondStream.offer(monoFrame(7, 8, 9));

        assertThat(nextFrame(input).pcm16()).containsExactly(7, 8, 9);
        assertThat(firstStream.closed).isTrue();
        assertThat(input.frames().isEnded()).isFalse();

        transport.emitTrackUnsubscribed(second, participant("user", ParticipantKind.STANDARD));
        assertThat(secondStream.closed).isTrue();
        assertThat(input.frames().isEnded()).isFalse();
        TrackInfo third = track("mic-3", "user");
        transport.emitTrackSubscribed(third, participant("user", ParticipantKind.STANDARD, third));
        transport.streams.get("mic-3").offer(monoFrame(10));
        assertThat(nextFrame(input).pcm16()).containsExactly(10);
        assertThat(input.frames().isEnded()).isFalse();
        input.close();
    }

    @Test
    void eosDrainPollsTailFramesBeforeCheckingEnded() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantAudioInput input = new ParticipantAudioInput(
                transport, RoomOptions.defaults());
        input.start();
        TrackInfo track = track("mic-tail", "user");
        transport.emitTrackSubscribed(track,
                participant("user", ParticipantKind.STANDARD, track));
        FakeStream stream = transport.streams.get("mic-tail");
        stream.offer(monoFrame(1));
        stream.offer(monoFrame(2));
        stream.offer(monoFrame(3));
        stream.ended = true;

        assertThat(nextFrame(input).pcm16()).containsExactly(1);
        assertThat(nextFrame(input).pcm16()).containsExactly(2);
        assertThat(nextFrame(input).pcm16()).containsExactly(3);
        assertThat(input.frames().poll(Duration.ofMillis(100))).isEmpty();
        assertThat(input.frames().isEnded()).isFalse();
        input.close();
    }

    @Test
    void agentStateAttributesAreUpdatedAndDisconnectFailuresAreIsolated() throws Exception {
        FakeTransport transport = new FakeTransport();
        FakeHooks hooks = new FakeHooks();
        RoomOptions options = RoomOptions.builder()
                .textInputEnabled(false)
                .transcriptionEnabled(false)
                .build();
        RoomIO roomIO = new RoomIO(transport, options, hooks);
        startReady(roomIO);
        hooks.state = AgentState.SPEAKING;
        hooks.emit(new SessionEvent.AgentStateChanged(AgentState.SPEAKING));

        assertThat(transport.attributes).contains(
                Map.of(LiveKitWire.ATTRIBUTE_AGENT_STATE, "listening"),
                Map.of(LiveKitWire.ATTRIBUTE_AGENT_STATE, "speaking"));
        transport.connected = false;
        hooks.emit(new SessionEvent.AgentStateChanged(AgentState.THINKING));
        assertThat(transport.attributes).hasSize(2);
        assertThat(hooks.errors).isEmpty();
        roomIO.close();
    }

    @Test
    void chatFiltersToLinkedParticipantAndTriggersReply() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("user", ParticipantKind.STANDARD));
        FakeHooks hooks = new FakeHooks();
        RoomOptions options = RoomOptions.builder()
                .transcriptionEnabled(false)
                .closeOnDisconnect(false)
                .build();
        RoomIO roomIO = new RoomIO(transport, options, hooks);
        startReady(roomIO);

        transport.emitChat("other", "ignore");
        assertThat(hooks.replies).isEmpty();
        CountDownLatch reply = hooks.expectReplies(1);
        transport.emitChat("user", "hello agent");
        assertThat(reply.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(hooks.replies).containsExactly("hello agent");
        roomIO.close();
        assertThat(transport.handlers).doesNotContainKey(LiveKitWire.TOPIC_CHAT);
        assertThat(transport.roomClosed).isFalse();
    }

    @Test
    void closeOnDisconnectClosesSessionWithoutClosingCallerRoom() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantInfo user = participant("user", ParticipantKind.STANDARD);
        transport.participants.add(user);
        FakeHooks hooks = new FakeHooks();
        RoomIO roomIO = new RoomIO(transport, RoomOptions.defaults(), hooks);
        hooks.closeAction = roomIO::close;
        startReady(roomIO);
        CountDownLatch closed = hooks.expectClose(1);

        transport.emitParticipantDisconnected(user);
        assertThat(closed.await(1, TimeUnit.SECONDS)).isTrue();

        assertThat(hooks.closeCalls).hasValue(1);
        assertThat(transport.roomClosed).isFalse();
        assertThat(transport.connectListeners).isEmpty();
        assertThat(transport.disconnectionListeners).isEmpty();
    }

    @Test
    void closingOneSessionDoesNotAffectAnotherSession() throws Exception {
        FakeTransport firstTransport = new FakeTransport();
        FakeTransport secondTransport = new FakeTransport();
        secondTransport.participants.add(participant("user", ParticipantKind.STANDARD));
        FakeHooks firstHooks = new FakeHooks();
        FakeHooks secondHooks = new FakeHooks();
        RoomOptions options = RoomOptions.builder()
                .transcriptionEnabled(false)
                .closeOnDisconnect(false)
                .build();
        RoomIO first = new RoomIO(firstTransport, options, firstHooks);
        RoomIO second = new RoomIO(secondTransport, options, secondHooks);
        startReady(first);
        startReady(second);

        first.close();
        secondHooks.emit(new SessionEvent.AgentStateChanged(AgentState.THINKING));
        CountDownLatch reply = secondHooks.expectReplies(1);
        secondTransport.emitChat("user", "still alive");

        assertThat(secondTransport.attributes).contains(
                Map.of(LiveKitWire.ATTRIBUTE_AGENT_STATE, "thinking"));
        assertThat(reply.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(secondHooks.replies).containsExactly("still alive");
        assertThat(secondTransport.roomClosed).isFalse();
        second.close();
    }

    @Test
    void closeWhileWaitingForSubscriberNeverHangs() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.subscription = new CompletableFuture<>();
        FakeHooks hooks = new FakeHooks();
        RoomIO roomIO = new RoomIO(transport, RoomOptions.defaults(), hooks);
        roomIO.start().join();
        CompletableFuture<Void> capture = roomIO.audioOutput().captureFrame(monoFrame(1, 2, 3));

        assertTimeoutPreemptively(Duration.ofSeconds(1), roomIO::close);

        assertThat(capture).isCompletedExceptionally();
        assertThat(roomIO.audioOutput().subscribed()).isCompletedExceptionally();
        assertThat(transport.roomClosed).isFalse();
    }

    @Test
    void clearReconcilesInFlightCaptureBeforeNewGeneration() throws Exception {
        FakeTransport transport = new FakeTransport();
        FakeSource source = transport.source;
        CompletableFuture<Void> firstNative = new CompletableFuture<>();
        source.captureResults.add(firstNative);
        source.captureResults.add(CompletableFuture.completedFuture(null));
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);
        CompletableFuture<Void> first = output.captureFrame(monoFrame(new short[960]));
        assertThat(source.firstCapture.await(1, TimeUnit.SECONDS)).isTrue();

        output.clearBuffer().get(1, TimeUnit.SECONDS);
        assertThat(first).isCompletedExceptionally();
        CompletableFuture<Void> second = output.captureFrame(monoFrame(new short[960]));
        assertThat(second).isNotDone();
        assertThat(source.frames).hasSize(1);

        firstNative.complete(null);
        second.get(1, TimeUnit.SECONDS);

        assertThat(source.frames).hasSize(2);
        assertThat(source.clearCount.get()).isGreaterThanOrEqualTo(2);
        assertThat(output.submittedSamples()).isEqualTo(1920);
        output.close();
    }

    @Test
    void outputSlicesFlushesAndReportsPlayoutCursor() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);

        output.captureFrame(monoFrame(new short[1440])).get(1, TimeUnit.SECONDS);
        assertThat(transport.source.frames)
                .extracting(AudioFrame::samplesPerChannel)
                .containsExactly(960);
        output.flush().get(1, TimeUnit.SECONDS);
        PlaybackFinishedEvent playout = output.waitForPlayout().get(1, TimeUnit.SECONDS);

        assertThat(transport.source.frames)
                .extracting(AudioFrame::samplesPerChannel)
                .containsExactly(960, 480);
        assertThat(output.submittedSamples()).isEqualTo(1440);
        assertThat(playout.playedSamples()).isEqualTo(1440);
        assertThat(playout.playoutDuration()).isEqualTo(Duration.ofMillis(30));
        assertThat(playout.interrupted()).isFalse();
        output.close();
    }

    @Test
    void outputDownmixesAndResamplesBeforeSlicingAndClosesResampler() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantAudioOutput output = new ParticipantAudioOutput(
                transport, RoomOptions.defaults());
        output.start().get(1, TimeUnit.SECONDS);
        short[] stereo = new short[640];
        for (int sample = 0; sample < 320; sample++) {
            stereo[sample * 2] = 100;
            stereo[sample * 2 + 1] = 200;
        }

        output.captureFrame(AudioFrame.fromPcm16(stereo, 16_000, 2))
                .get(1, TimeUnit.SECONDS);

        FakeResampler resampler = transport.resampler;
        assertThat(resampler).isNotNull();
        assertThat(resampler.inputRate).isEqualTo(16_000);
        assertThat(resampler.outputRate).isEqualTo(48_000);
        assertThat(resampler.channels).isEqualTo(1);
        assertThat(resampler.lastInput.numChannels()).isEqualTo(1);
        assertThat(resampler.lastInput.samplesPerChannel()).isEqualTo(320);
        assertThat(resampler.lastInput.pcm16()).containsOnly(150);
        assertThat(transport.source.frames).hasSize(1);
        assertThat(transport.source.frames.get(0).sampleRate()).isEqualTo(48_000);
        assertThat(transport.source.frames.get(0).samplesPerChannel()).isEqualTo(960);

        output.close();
        assertThat(resampler.closeLatch.await(1, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void agentTextWaitsForPublicationTrackIdBeforeOpeningTranscription() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.publicationFuture = new CompletableFuture<>();
        RoomIO roomIO = new RoomIO(transport, RoomOptions.defaults(), new FakeHooks());
        roomIO.start().join();

        CompletableFuture<Void> send = roomIO.textOutput().sendText("reply");
        assertThat(send).isNotDone();
        assertThat(transport.textConfigs).isEmpty();

        transport.publicationFuture.complete(new FakePublication(
                "track-42", CompletableFuture.completedFuture(null)));
        send.get(1, TimeUnit.SECONDS);

        assertThat(transport.textConfigs).hasSize(1);
        assertThat(transport.textConfigs.get(0).attributes())
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_TRACK_ID, "track-42");
        assertThat(transport.textWriters.get(0).writes).containsExactly("reply");
        assertThat(transport.textWriters.get(0).closeAttributes)
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_TRACK_ID, "track-42")
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_FINAL, "true");
        roomIO.close();
    }

    /** B30: playhead reporting remains enabled even when remote transcription sync is disabled. */
    @Test
    void syncTranscriptionOptionDoesNotDisablePlayheadReporting() {
        RoomIO disabled = new RoomIO(
                new FakeTransport(),
                RoomOptions.builder().syncTranscription(false).build(),
                new FakeHooks());
        RoomIO enabled = new RoomIO(
                new FakeTransport(), RoomOptions.defaults(), new FakeHooks());
        assertThat(disabled.audioOutput().supportsPlayheadReporting()).isTrue();
        assertThat(enabled.audioOutput().supportsPlayheadReporting()).isTrue();
        assertThat(disabled.syncTranscription()).isFalse();
        assertThat(enabled.syncTranscription()).isTrue();
        disabled.close();
        enabled.close();
    }

    /** P1-09: RoomIO wires syncTranscription=false into its TranscriptSynchronizer factory. */
    @Test
    void roomIoSynchronizerEmitsImmediatelyWhenSyncTranscriptionDisabled() throws Exception {
        FakeTransport transport = new FakeTransport();
        FakeHooks hooks = new FakeHooks();
        RoomIO roomIO = new RoomIO(
                transport,
                RoomOptions.builder().syncTranscription(false).build(),
                hooks);
        startReady(roomIO);

        var sync = roomIO.createTranscriptSynchronizer(hooks::reportError);
        assertThat(sync.syncTranscription()).isFalse();
        sync.beginSegment();
        sync.pushText("one two three four");
        sync.pushTimedText(new io.github.kongweiguang.livekit.agents.model.Tts.TimedText(
                "one two three four", Duration.ZERO, Duration.ofSeconds(4), 0));
        sync.awaitOutput();
        assertThat(transport.textWriters).hasSize(1);
        assertThat(transport.textWriters.get(0).writes).containsExactly("one two three four");

        sync.advancePlayhead(Duration.ofSeconds(1));
        var result = sync.finish(Duration.ofSeconds(1), true);
        sync.awaitOutput();
        assertThat(result.committedText()).isEqualTo("one ");
        assertThat(hooks.errors).isEmpty();
        roomIO.close();
    }

    @Test
    void concurrentAgentStateUpdatesSerializeAttributeRpcCalls() throws Exception {
        FakeTransport transport = new FakeTransport();
        FakeHooks hooks = new FakeHooks();
        RoomOptions options = RoomOptions.builder()
                .textInputEnabled(false)
                .transcriptionEnabled(false)
                .build();
        RoomIO roomIO = new RoomIO(transport, options, hooks);
        startReady(roomIO);
        assertThat(transport.attributeCallQueue.poll(1, TimeUnit.SECONDS))
                .containsEntry(LiveKitWire.ATTRIBUTE_AGENT_STATE, "listening");

        CompletableFuture<Void> firstRpc = new CompletableFuture<>();
        transport.attributeResults.add(firstRpc);
        hooks.emit(new SessionEvent.AgentStateChanged(AgentState.SPEAKING));
        assertThat(transport.attributeCallQueue.poll(1, TimeUnit.SECONDS))
                .containsEntry(LiveKitWire.ATTRIBUTE_AGENT_STATE, "speaking");

        hooks.emit(new SessionEvent.AgentStateChanged(AgentState.THINKING));
        assertThat(transport.attributes).hasSize(2);
        firstRpc.complete(null);

        assertThat(transport.attributeCallQueue.poll(1, TimeUnit.SECONDS))
                .containsEntry(LiveKitWire.ATTRIBUTE_AGENT_STATE, "thinking");
        assertThat(transport.attributes).containsExactly(
                Map.of(LiveKitWire.ATTRIBUTE_AGENT_STATE, "listening"),
                Map.of(LiveKitWire.ATTRIBUTE_AGENT_STATE, "speaking"),
                Map.of(LiveKitWire.ATTRIBUTE_AGENT_STATE, "thinking"));
        roomIO.close();
    }

    @Test
    void chatEnforcesParticipantKindsWhenNoParticipantIsLinked() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("agent-bot", ParticipantKind.AGENT));
        transport.participants.add(participant("egress", ParticipantKind.EGRESS));
        FakeHooks hooks = new FakeHooks();
        RoomOptions options = RoomOptions.builder()
                .transcriptionEnabled(false)
                .closeOnDisconnect(false)
                .build();
        RoomIO roomIO = new RoomIO(transport, options, hooks);
        startReady(roomIO);
        assertThat(roomIO.linkedParticipant()).isEmpty();

        transport.emitChat("agent-bot", "ignore");
        transport.emitChat("egress", "ignore");

        assertThat(hooks.replies).isEmpty();
        assertThat(transport.createdReaders).hasSize(2)
                .allMatch(reader -> reader.closed);
        roomIO.close();
    }

    @Test
    void chatCloseReleasesPendingReaderWithoutLeak() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("user", ParticipantKind.STANDARD));
        FakeHooks hooks = new FakeHooks();
        RoomOptions options = RoomOptions.builder()
                .transcriptionEnabled(false)
                .closeOnDisconnect(false)
                .build();
        RoomIO roomIO = new RoomIO(transport, options, hooks);
        startReady(roomIO);
        CompletableFuture<String> pending = new CompletableFuture<>();
        transport.chatReadResult = pending;
        transport.emitChat("user", "pending");
        assertThat(transport.createdReaders).hasSize(1);
        assertThat(transport.createdReaders.get(0).closed).isFalse();

        roomIO.close();
        assertThat(transport.createdReaders.get(0).closed).isTrue();
        pending.complete("late");
        assertThat(hooks.replies).isEmpty();
    }

    @Test
    void rtcDisconnectCallbackDoesNotBlockOnSessionClose() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantInfo user = participant("user", ParticipantKind.STANDARD);
        transport.participants.add(user);
        FakeHooks hooks = new FakeHooks();
        RoomIO roomIO = new RoomIO(transport, RoomOptions.defaults(), hooks);
        startReady(roomIO);
        CountDownLatch closeEntered = new CountDownLatch(1);
        CountDownLatch releaseClose = new CountDownLatch(1);
        CountDownLatch closedLatch = hooks.expectClose(1);
        hooks.closeAction = () -> {
            closeEntered.countDown();
            awaitLatch(releaseClose);
        };

        assertTimeoutPreemptively(Duration.ofSeconds(1),
                () -> transport.emitParticipantDisconnected(user));
        assertThat(closeEntered.await(1, TimeUnit.SECONDS)).isTrue();
        releaseClose.countDown();
        assertThat(closedLatch.await(1, TimeUnit.SECONDS)).isTrue();
        roomIO.close();
    }

    @Test
    void rtcChatCallbackDoesNotBlockOnReplyGeneration() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("user", ParticipantKind.STANDARD));
        FakeHooks hooks = new FakeHooks();
        RoomOptions options = RoomOptions.builder()
                .transcriptionEnabled(false)
                .closeOnDisconnect(false)
                .build();
        RoomIO roomIO = new RoomIO(transport, options, hooks);
        startReady(roomIO);
        CountDownLatch replyEntered = new CountDownLatch(1);
        CountDownLatch releaseReply = new CountDownLatch(1);
        CountDownLatch replyLatch = hooks.expectReplies(1);
        hooks.replyAction = text -> {
            replyEntered.countDown();
            awaitLatch(releaseReply);
        };

        assertTimeoutPreemptively(Duration.ofSeconds(1),
                () -> transport.emitChat("user", "blocking reply"));
        assertThat(replyEntered.await(1, TimeUnit.SECONDS)).isTrue();
        releaseReply.countDown();
        assertThat(replyLatch.await(1, TimeUnit.SECONDS)).isTrue();
        roomIO.close();
    }

    @Test
    void localIdentityRefreshesAfterConstruction() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.localIdentity = "";
        RoomIO roomIO = new RoomIO(transport, RoomOptions.defaults(), new FakeHooks());
        transport.localIdentity = "late-agent";
        startReady(roomIO);

        roomIO.textOutput().sendText("hello").get(1, TimeUnit.SECONDS);

        assertThat(transport.textConfigs).hasSize(1);
        assertThat(transport.textConfigs.get(0).senderIdentity()).isEqualTo("late-agent");
        roomIO.close();
    }

    @Test
    void userTranscriptionClearsSenderAndTrackOnUnlink() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantInfo user = participant("user", ParticipantKind.STANDARD);
        transport.participants.add(user);
        FakeHooks hooks = new FakeHooks();
        RoomIO roomIO = new RoomIO(transport, RoomOptions.defaults(), hooks);
        startReady(roomIO);
        TrackInfo track = track("mic-1", "user");
        transport.emitTrackSubscribed(track,
                participant("user", ParticipantKind.STANDARD, track));

        hooks.emit(new SessionEvent.UserInputTranscribed("first", true));
        assertThat(transport.sentTexts).containsExactly("first");
        TextStreamConfig firstConfig = transport.sentTextConfigs.get(0);
        assertThat(firstConfig.senderIdentity()).isEqualTo("user");
        assertThat(firstConfig.attributes())
                .containsEntry(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_TRACK_ID, "mic-1");

        transport.emitParticipantDisconnected(user);
        hooks.emit(new SessionEvent.UserInputTranscribed("second", true));
        TextStreamConfig secondConfig = transport.sentTextConfigs.get(1);
        assertThat(secondConfig.senderIdentity()).isNull();
        assertThat(secondConfig.attributes())
                .doesNotContainKey(LiveKitWire.ATTRIBUTE_TRANSCRIPTION_TRACK_ID);
        roomIO.close();
    }

    @Test
    void explicitParticipantIdentityOverridesKindFilter() {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("agent-bot", ParticipantKind.AGENT));
        ParticipantAudioInput input = new ParticipantAudioInput(
                transport,
                RoomOptions.builder().participantIdentity("agent-bot").build());
        input.start();
        assertThat(input.linkedParticipant()).isPresent();
        assertThat(input.linkedParticipant().orElseThrow().identity()).isEqualTo("agent-bot");
        input.close();
    }

    /** B22: per-participant chat replies remain strictly ordered even if readAll finishes out of order. */
    @Test
    void chatMessagesPreserveArrivalOrderWhenReadAllCompletesOutOfOrder() throws Exception {
        FakeTransport transport = new FakeTransport();
        transport.participants.add(participant("user", ParticipantKind.STANDARD));
        FakeHooks hooks = new FakeHooks();
        RoomOptions options = RoomOptions.builder()
                .transcriptionEnabled(false)
                .closeOnDisconnect(false)
                .build();
        RoomIO roomIO = new RoomIO(transport, options, hooks);
        startReady(roomIO);

        CountDownLatch twoReplies = hooks.expectReplies(2);
        CompletableFuture<String> firstRead = new CompletableFuture<>();
        transport.chatReadResult = firstRead;
        transport.emitChat("user", "first");

        CompletableFuture<String> secondRead = CompletableFuture.completedFuture("second");
        transport.chatReadResult = secondRead;
        transport.emitChat("user", "second");

        /* Give any background tasks a chance to run if improperly unserialized. */
        assertThat(twoReplies.await(40, TimeUnit.MILLISECONDS)).isFalse();
        assertThat(hooks.replies).isEmpty();

        firstRead.complete("first");
        assertThat(twoReplies.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(hooks.replies).containsExactly("first", "second");
        roomIO.close();
    }

    /** B23: chat stream completed after participant unlink/switch is discarded before reply. */
    @Test
    void chatMessageDiscardedWhenParticipantChangesBeforeReadAllCompletes() throws Exception {
        FakeTransport transport = new FakeTransport();
        ParticipantInfo user1 = participant("user-1", ParticipantKind.STANDARD);
        ParticipantInfo user2 = participant("user-2", ParticipantKind.STANDARD);
        transport.participants.add(user1);
        FakeHooks hooks = new FakeHooks();
        RoomOptions options = RoomOptions.builder()
                .transcriptionEnabled(false)
                .closeOnDisconnect(false)
                .build();
        RoomIO roomIO = new RoomIO(transport, options, hooks);
        startReady(roomIO);

        CompletableFuture<String> slowRead = new CompletableFuture<>();
        transport.chatReadResult = slowRead;
        transport.emitChat("user-1", "stale");

        /* Switch linked participant before user-1's readAll settles. */
        transport.participants.add(user2);
        transport.emitParticipantDisconnected(user1);
        assertThat(roomIO.linkedParticipant())
                .isPresent()
                .get()
                .extracting(ParticipantInfo::identity)
                .isEqualTo("user-2");

        slowRead.complete("stale message from user-1");
        CountDownLatch user2Reply = hooks.expectReplies(1);
        transport.chatReadResult = null;
        transport.emitChat("user-2", "fresh from user-2");
        assertThat(user2Reply.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(hooks.replies).containsExactly("fresh from user-2");
        roomIO.close();
    }

    /** P1-F: RoomOptions exposes outputSubscriberTimeout (default ZERO) and wires it to RoomIO. */
    @Test
    void roomOptionsConfiguresOutputSubscriberTimeoutAndBackwardCompatConstructor()
            throws Exception {
        RoomOptions defaults = RoomOptions.defaults();
        assertThat(defaults.outputSubscriberTimeout()).isEqualTo(Duration.ZERO);

        RoomOptions compat = new RoomOptions(
                defaults.participantIdentity(),
                defaults.participantKinds(),
                defaults.inputSampleRate(),
                defaults.inputChannels(),
                defaults.inputFrameSizeMs(),
                defaults.outputSampleRate(),
                defaults.outputChannels(),
                defaults.noiseCancellation(),
                defaults.textInputEnabled(),
                defaults.transcriptionEnabled(),
                defaults.syncTranscription(),
                defaults.closeOnDisconnect());
        assertThat(compat.outputSubscriberTimeout()).isEqualTo(Duration.ZERO);

        RoomOptions configured = RoomOptions.builder()
                .outputSubscriberTimeout(Duration.ofMillis(60))
                .build();
        assertThat(configured.toBuilder().build().outputSubscriberTimeout())
                .isEqualTo(Duration.ofMillis(60));
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> RoomOptions.builder().outputSubscriberTimeout(Duration.ofMillis(-1)))
                .isInstanceOf(IllegalArgumentException.class);

        FakeTransport transport = new FakeTransport();
        transport.subscription = new CompletableFuture<>();
        FakeHooks hooks = new FakeHooks();
        RoomIO roomIO = new RoomIO(transport, configured, hooks);
        List<io.github.kongweiguang.livekit.agents.voice.AudioOutput.RecoveryOutcome> outcomes =
                new CopyOnWriteArrayList<>();
        CountDownLatch negativeOutcome = new CountDownLatch(1);
        roomIO.audioOutput().onRecoveryOutcome(outcome -> {
            outcomes.add(outcome);
            if (!outcome.recovered()) {
                negativeOutcome.countDown();
            }
        });
        roomIO.start().join();
        assertThat(negativeOutcome.await(2, TimeUnit.SECONDS)).isTrue();
        assertThat(outcomes).singleElement().satisfies(outcome -> {
            assertThat(outcome.epoch()).isZero();
            assertThat(outcome.recovered()).isFalse();
            assertThat(outcome.cause()).isInstanceOf(java.util.concurrent.TimeoutException.class);
        });
        roomIO.close();
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(2, TimeUnit.SECONDS)) {
                throw new AssertionError("Timed out waiting for latch");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while waiting for latch", interrupted);
        }
    }

    private static void startReady(RoomIO roomIO) throws Exception {
        roomIO.start().join();
        roomIO.audioOutput().subscribed().get(1, TimeUnit.SECONDS);
    }

    private static AudioFrame nextFrame(ParticipantAudioInput input) throws Exception {
        Optional<AudioFrame> frame = input.frames().poll(Duration.ofSeconds(1));
        assertThat(frame).isPresent();
        return frame.orElseThrow();
    }

    private static ParticipantInfo participant(String identity, ParticipantKind kind) {
        return new ParticipantInfo(identity, kind);
    }

    private static ParticipantInfo participant(
            String identity, ParticipantKind kind, TrackInfo... tracks) {
        return new ParticipantInfo(identity, kind, List.of(tracks));
    }

    private static TrackInfo track(String id, String identity) {
        return new TrackInfo(id, identity, TrackKind.AUDIO, TrackSource.MICROPHONE);
    }

    private static AudioFrame monoFrame(long... samples) {
        short[] pcm = new short[samples.length];
        for (int i = 0; i < samples.length; i++) {
            pcm[i] = (short) samples[i];
        }
        return AudioFrame.fromPcm16(pcm, 48_000, 1);
    }

    private static AudioFrame monoFrame(short[] samples) {
        return AudioFrame.fromPcm16(samples, 48_000, 1);
    }

    private static AudioFrame stereoFrame(long... samples) {
        short[] pcm = new short[samples.length];
        for (int i = 0; i < samples.length; i++) {
            pcm[i] = (short) samples[i];
        }
        return AudioFrame.fromPcm16(pcm, 48_000, 2);
    }

    private static final class FakeHooks implements RoomIO.SessionHooks {
        private final List<Consumer<SessionEvent>> listeners = new CopyOnWriteArrayList<>();
        private final List<String> replies = new CopyOnWriteArrayList<>();
        private final List<Throwable> errors = new CopyOnWriteArrayList<>();
        private final AtomicInteger closeCalls = new AtomicInteger();
        private volatile AgentState state = AgentState.LISTENING;
        private volatile Runnable closeAction = () -> {
        };
        private volatile Consumer<String> replyAction = text -> {
        };
        private volatile CountDownLatch replyLatch = new CountDownLatch(0);
        private volatile CountDownLatch closeLatch = new CountDownLatch(0);

        private CountDownLatch expectReplies(int count) {
            replyLatch = new CountDownLatch(count);
            return replyLatch;
        }

        private CountDownLatch expectClose(int count) {
            closeLatch = new CountDownLatch(count);
            return closeLatch;
        }

        @Override
        public CancellationToken.Registration onEvent(Consumer<SessionEvent> listener) {
            listeners.add(listener);
            return () -> listeners.remove(listener);
        }

        @Override
        public void generateReply(String text) {
            replyAction.accept(text);
            replies.add(text);
            replyLatch.countDown();
        }

        @Override
        public void closeSession() {
            closeCalls.incrementAndGet();
            try {
                closeAction.run();
            } finally {
                closeLatch.countDown();
            }
        }

        @Override
        public AgentState state() {
            return state;
        }

        @Override
        public void reportError(Throwable failure) {
            errors.add(failure);
        }

        private void emit(SessionEvent event) {
            for (Consumer<SessionEvent> listener : listeners) {
                listener.accept(event);
            }
        }
    }

    private static final class FakeTransport implements RoomTransport {
        private final List<ParticipantInfo> participants = new CopyOnWriteArrayList<>();
        private final List<Consumer<ParticipantInfo>> connectListeners =
                new CopyOnWriteArrayList<>();
        private final List<Consumer<ParticipantInfo>> disconnectionListeners =
                new CopyOnWriteArrayList<>();
        private final List<TrackListener> subscribedListeners = new CopyOnWriteArrayList<>();
        private final List<TrackListener> unsubscribedListeners = new CopyOnWriteArrayList<>();
        private final List<Runnable> disconnectListeners = new CopyOnWriteArrayList<>();
        private final Map<String, TextStreamHandler> handlers = new ConcurrentHashMap<>();
        private final List<AudioStreamConfig> streamConfigs = new CopyOnWriteArrayList<>();
        private final Map<String, FakeStream> streams = new ConcurrentHashMap<>();
        private final List<Map<String, String>> attributes = new CopyOnWriteArrayList<>();
        private final List<TextStreamConfig> textConfigs = new CopyOnWriteArrayList<>();
        private final List<FakeTextWriter> textWriters = new CopyOnWriteArrayList<>();
        private final FakeSource source = new FakeSource();
        private final Queue<CompletableFuture<Void>> attributeResults =
                new ConcurrentLinkedQueue<>();
        private final java.util.concurrent.BlockingQueue<Map<String, String>> attributeCallQueue =
                new java.util.concurrent.LinkedBlockingQueue<>();
        private final List<String> sentTexts = new CopyOnWriteArrayList<>();
        private final List<TextStreamConfig> sentTextConfigs = new CopyOnWriteArrayList<>();
        private final List<FakeReader> createdReaders = new CopyOnWriteArrayList<>();
        private volatile String localIdentity = "agent";
        private volatile CompletableFuture<String> chatReadResult;
        private volatile CompletableFuture<PublicationPort> publicationFuture;
        private volatile FakeResampler resampler;
        private volatile CompletableFuture<Void> subscription =
                CompletableFuture.completedFuture(null);
        private volatile boolean connected = true;
        private volatile boolean roomClosed;

        @Override
        public String localIdentity() {
            return localIdentity;
        }

        @Override
        public boolean isConnected() {
            return connected;
        }

        @Override
        public List<ParticipantInfo> remoteParticipants() {
            return List.copyOf(participants);
        }

        @Override
        public AutoCloseable onParticipantConnected(Consumer<ParticipantInfo> listener) {
            connectListeners.add(listener);
            return () -> connectListeners.remove(listener);
        }

        @Override
        public AutoCloseable onParticipantDisconnected(Consumer<ParticipantInfo> listener) {
            disconnectionListeners.add(listener);
            return () -> disconnectionListeners.remove(listener);
        }

        @Override
        public AutoCloseable onTrackSubscribed(TrackListener listener) {
            subscribedListeners.add(listener);
            return () -> subscribedListeners.remove(listener);
        }

        @Override
        public AutoCloseable onTrackUnsubscribed(TrackListener listener) {
            unsubscribedListeners.add(listener);
            return () -> unsubscribedListeners.remove(listener);
        }

        @Override
        public AutoCloseable onDisconnected(Runnable listener) {
            disconnectListeners.add(listener);
            return () -> disconnectListeners.remove(listener);
        }

        @Override
        public AudioStreamPort openAudioStream(TrackInfo track, AudioStreamConfig config) {
            streamConfigs.add(config);
            return streams.computeIfAbsent(track.trackId(), ignored -> new FakeStream());
        }

        @Override
        public AudioSourcePort createAudioSource(
                int sampleRate, int numChannels, int queueSizeMs) {
            return source;
        }

        @Override
        public CompletableFuture<PublicationPort> publishAudioTrack(
                AudioSourcePort source, String trackName) {
            if (publicationFuture != null) {
                return publicationFuture;
            }
            return CompletableFuture.completedFuture(
                    new FakePublication("published-track", subscription));
        }

        @Override
        public CompletableFuture<TextWriterPort> streamText(
                String topic, TextStreamConfig config) {
            FakeTextWriter writer = new FakeTextWriter();
            textConfigs.add(config);
            textWriters.add(writer);
            return CompletableFuture.completedFuture(writer);
        }

        @Override
        public ResamplerPort createResampler(
                int inputRate, int outputRate, int numChannels) {
            resampler = new FakeResampler(inputRate, outputRate, numChannels);
            return resampler;
        }

        @Override
        public CompletableFuture<Void> setAttributes(Map<String, String> updated) {
            Map<String, String> snapshot = Map.copyOf(updated);
            attributes.add(snapshot);
            attributeCallQueue.add(snapshot);
            CompletableFuture<Void> result = attributeResults.poll();
            return result == null ? CompletableFuture.completedFuture(null) : result;
        }

        @Override
        public CompletableFuture<Void> sendText(
                String text, String topic, TextStreamConfig config) {
            sentTexts.add(text);
            sentTextConfigs.add(config);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void registerTextStreamHandler(String topic, TextStreamHandler handler) {
            handlers.put(topic, handler);
        }

        @Override
        public void unregisterTextStreamHandler(String topic) {
            handlers.remove(topic);
        }

        private void emitTrackSubscribed(TrackInfo track, ParticipantInfo participant) {
            for (TrackListener listener : subscribedListeners) {
                listener.onTrack(track, participant);
            }
        }

        private void emitTrackUnsubscribed(TrackInfo track, ParticipantInfo participant) {
            for (TrackListener listener : unsubscribedListeners) {
                listener.onTrack(track, participant);
            }
        }

        private void emitParticipantDisconnected(ParticipantInfo participant) {
            participants.remove(participant);
            for (Consumer<ParticipantInfo> listener : disconnectionListeners) {
                listener.accept(participant);
            }
        }

        private void emitChat(String identity, String text) {
            FakeReader reader = new FakeReader(text, chatReadResult);
            createdReaders.add(reader);
            handlers.get(LiveKitWire.TOPIC_CHAT).onTextStream(reader, identity);
        }
    }

    private static final class FakeStream implements AudioStreamPort {
        private final LinkedBlockingQueue<AudioFrame> frames = new LinkedBlockingQueue<>();
        private volatile boolean ended;
        private volatile boolean closed;

        @Override
        public Optional<AudioFrame> pollFrame(Duration timeout) {
            try {
                return Optional.ofNullable(frames.poll(
                        timeout.toNanos(), TimeUnit.NANOSECONDS));
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return Optional.empty();
            }
        }

        @Override
        public boolean isEnded() {
            return ended || closed;
        }

        @Override
        public void close() {
            closed = true;
        }

        private void offer(AudioFrame frame) {
            frames.add(frame);
        }
    }

    private static final class FakeSource implements AudioSourcePort {
        private final List<AudioFrame> frames = new CopyOnWriteArrayList<>();
        private final Queue<CompletableFuture<Void>> captureResults =
                new ConcurrentLinkedQueue<>();
        private final AtomicInteger clearCount = new AtomicInteger();
        private final CountDownLatch firstCapture = new CountDownLatch(1);
        private volatile boolean closed;

        @Override
        public CompletableFuture<Void> captureFrame(AudioFrame frame) {
            frames.add(frame);
            firstCapture.countDown();
            CompletableFuture<Void> result = captureResults.poll();
            return result == null ? CompletableFuture.completedFuture(null) : result;
        }

        @Override
        public void clearQueue() {
            clearCount.incrementAndGet();
        }

        @Override
        public double queuedDurationSeconds() {
            return 0;
        }

        @Override
        public CompletableFuture<Void> waitForPlayout() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close() {
            closed = true;
        }
    }

    private static final class FakeResampler implements ResamplerPort {
        private final int inputRate;
        private final int outputRate;
        private final int channels;
        private final CountDownLatch closeLatch = new CountDownLatch(1);
        private volatile AudioFrame lastInput;
        private volatile boolean closed;

        private FakeResampler(int inputRate, int outputRate, int channels) {
            this.inputRate = inputRate;
            this.outputRate = outputRate;
            this.channels = channels;
        }

        @Override
        public List<AudioFrame> push(AudioFrame frame) {
            lastInput = frame;
            short[] input = frame.pcm16();
            short[] output = new short[input.length * 3];
            for (int i = 0; i < input.length; i++) {
                output[i * 3] = input[i];
                output[i * 3 + 1] = input[i];
                output[i * 3 + 2] = input[i];
            }
            return List.of(AudioFrame.fromPcm16(output, outputRate, channels));
        }

        @Override
        public List<AudioFrame> flush() {
            return List.of();
        }

        @Override
        public void close() {
            closed = true;
            closeLatch.countDown();
        }
    }

    private record FakePublication(String trackId, CompletableFuture<Void> subscription)
            implements PublicationPort {
        @Override
        public CompletableFuture<Void> waitForSubscription() {
            return subscription;
        }

        @Override
        public CompletableFuture<Void> unpublish() {
            return CompletableFuture.completedFuture(null);
        }
    }

    private static final class FakeTextWriter implements TextWriterPort {
        private final List<String> writes = new CopyOnWriteArrayList<>();
        private volatile Map<String, String> closeAttributes = Map.of();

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

    private static final class FakeReader implements TextReaderPort {
        private final String text;
        private final CompletableFuture<String> pendingRead;
        private volatile boolean closed;

        private FakeReader(String text, CompletableFuture<String> pendingRead) {
            this.text = text;
            this.pendingRead = pendingRead;
        }

        @Override
        public CompletableFuture<String> readAll() {
            return pendingRead != null
                    ? pendingRead
                    : CompletableFuture.completedFuture(text);
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
