/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eot.smartturn;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import com.sun.net.httpserver.HttpServer;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.eot.smartturn.internal.OrtSmartTurnModel;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.OptionalDouble;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(30)
class SmartTurnDetectorTest {

    @TempDir
    Path tempDir;

    @Test
    void supportsFullLifecycleFromModelFileDirectoryBuilderAndDownloader() throws Exception {
        byte[] modelBytes = buildMinimalSmartTurnOnnxModel(800);
        Path explicitModel = tempDir.resolve("custom-smart-turn.onnx");
        Files.write(explicitModel, modelBytes);

        // 1. fromModelFile + capabilities + idempotent close + post-close rejection
        SmartTurnDetector fileDetector = SmartTurnDetector.fromModelFile(explicitModel);
        assertThat(fileDetector.capabilities())
                .isEqualTo(new TurnDetector.Capabilities(true, false, false, 16_000));
        assertThat(fileDetector.isClosed()).isFalse();

        SmartTurnStream stream = fileDetector.openStream(
                TurnDetector.StreamOptions.defaults(), CancellationToken.none());
        assertThat(stream.isClosed()).isFalse();

        fileDetector.close();
        fileDetector.close();
        assertThat(fileDetector.isClosed()).isTrue();
        assertThat(stream.isClosed()).isTrue();

        assertThatThrownBy(() -> fileDetector.openStream(
                        TurnDetector.StreamOptions.defaults(), CancellationToken.none()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");
        assertThatThrownBy(() -> stream.pushAudio(AudioFrame.create(16_000, 1, 320)))
                .isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> stream.reset(1L))
                .isInstanceOf(IllegalStateException.class);
        CompletableFuture<TurnDetector.Prediction> closedPredict = stream.predict(
                new TurnDetector.PredictionRequest(1L, 0L, 0L, 0L, null, null),
                CancellationToken.none());
        assertThat(closedPredict).isCompletedExceptionally();

        // 2. fromDirectory
        Path dir = tempDir.resolve("model-dir");
        Files.createDirectories(dir);
        Files.write(dir.resolve(SmartTurnOptions.DEFAULT_MODEL_FILENAME), modelBytes);
        try (SmartTurnDetector dirDetector = SmartTurnDetector.fromDirectory(dir)) {
            assertThat(dirDetector.capabilities().expectedSampleRate()).isEqualTo(16_000);
            try (SmartTurnStream s = dirDetector.openStream(
                    new TurnDetector.StreamOptions(16_000, "zh"), CancellationToken.none())) {
                TurnDetector.Prediction prediction = s.predict(
                                new TurnDetector.PredictionRequest(1L, 1L, 1L, 0L, "zh", null),
                                CancellationToken.none())
                        .get(10, TimeUnit.SECONDS);
                assertThat(prediction.requestId()).isEqualTo(1L);
                assertThat(prediction.turnId()).isEqualTo(1L);
                assertThat(prediction.speechRevision()).isEqualTo(1L);
                assertThat(prediction.backchannelProbability()).isEqualTo(OptionalDouble.empty());
                assertThat(prediction.threshold()).isEqualTo(SmartTurnOptions.DEFAULT_THRESHOLD);
                assertThat(prediction.model()).isEqualTo(SmartTurnDetector.MODEL_NAME);
                assertThat(prediction.inferenceDuration()).isGreaterThanOrEqualTo(Duration.ZERO);
                // Zero-filled input -> all Mel entries -1.5 -> sigmoid(-1.5) ~= 0.1824255
                assertThat(prediction.probability())
                        .isCloseTo(sigmoid(-1.5), within(1e-4));
            }
        }

        // 3. builder() with SHA-256 verification and custom threshold
        String sha256 = sha256Hex(modelBytes);
        try (SmartTurnDetector built = SmartTurnDetector.builder()
                .modelFile(explicitModel)
                .expectedSha256(sha256)
                .threshold(0.65)
                .intraOpThreads(1)
                .build()) {
            try (SmartTurnStream s = built.openStream(
                    TurnDetector.StreamOptions.defaults(), CancellationToken.none())) {
                TurnDetector.Prediction p = s.predict(
                                new TurnDetector.PredictionRequest(2L, 0L, 0L, 0L, null, null),
                                CancellationToken.none())
                        .get(10, TimeUnit.SECONDS);
                assertThat(p.threshold()).isEqualTo(0.65);
            }
        }

        assertThatThrownBy(() -> SmartTurnDetector.builder()
                        .modelFile(explicitModel)
                        .expectedSha256("0".repeat(64))
                        .build())
                .isInstanceOf(IOException.class)
                .hasMessageContaining("SHA-256 mismatch");
        assertThatThrownBy(() -> SmartTurnDetector.fromDirectory(tempDir.resolve("missing-dir")))
                .isInstanceOf(FileNotFoundException.class);
        assertThatThrownBy(() -> SmartTurnDetector.fromDirectory(explicitModel))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("not a directory");

        // 4. downloadAndLoad with local HTTP mirror
        HttpServer server = HttpServer.create(
                new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        ExecutorService serverPool = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(serverPool);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(200, modelBytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(modelBytes);
            }
        });
        server.start();
        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            SmartTurnModelDownloader downloader = SmartTurnModelDownloader.builder()
                    .baseUrl(baseUrl)
                    .expectedSha256(sha256)
                    .build();
            Path cacheRoot = tempDir.resolve("download-cache");
            try (SmartTurnDetector downloaded =
                    SmartTurnDetector.downloadAndLoad(cacheRoot, downloader)) {
                assertThat(downloaded.capabilities().streamingAudio()).isTrue();
                assertThat(Files.isRegularFile(
                                cacheRoot.resolve(SmartTurnOptions.DEFAULT_MODEL_FILENAME)))
                        .isTrue();
            }
        } finally {
            server.stop(0);
            serverPool.shutdownNow();
        }
    }

    @Test
    void isolatesConcurrentStreamsSharingOneDetectorWithoutCrossTalk() throws Exception {
        Path modelFile = tempDir.resolve(SmartTurnOptions.DEFAULT_MODEL_FILENAME);
        Files.write(modelFile, buildMinimalSmartTurnOnnxModel(800));

        try (SmartTurnDetector detector = SmartTurnDetector.fromModelFile(modelFile);
                SmartTurnStream streamA = detector.openStream(
                        new TurnDetector.StreamOptions(16_000, "en"), CancellationToken.none());
                SmartTurnStream streamB = detector.openStream(
                        new TurnDetector.StreamOptions(16_000, "zh"), CancellationToken.none())) {

            // Stream A receives 4s of broadband multi-tone audio
            streamA.onUserSpeechStart(
                    new TurnDetector.SpeechBoundary(1L, 1L, 0L, Duration.ZERO));
            streamA.pushAudio(multiToneFrame(16_000, 1, 4 * 16_000));

            // Stream B receives 2s of silence
            streamB.onUserSpeechStart(
                    new TurnDetector.SpeechBoundary(1L, 1L, 0L, Duration.ZERO));
            streamB.pushAudio(AudioFrame.create(16_000, 1, 2 * 16_000));

            assertThat(streamA.bufferedSamples()).isEqualTo(4 * 16_000);
            assertThat(streamA.turnSamples()).isEqualTo(4 * 16_000);
            assertThat(streamB.bufferedSamples()).isEqualTo(2 * 16_000);
            assertThat(streamB.turnSamples()).isEqualTo(2 * 16_000);

            CompletableFuture<TurnDetector.Prediction> futA = streamA.predict(
                    new TurnDetector.PredictionRequest(10L, 1L, 1L, streamA.turnSamples(), "en", null),
                    CancellationToken.none());
            CompletableFuture<TurnDetector.Prediction> futB = streamB.predict(
                    new TurnDetector.PredictionRequest(20L, 1L, 1L, streamB.turnSamples(), "zh", null),
                    CancellationToken.none());

            TurnDetector.Prediction predA = futA.get(10, TimeUnit.SECONDS);
            TurnDetector.Prediction predB = futB.get(10, TimeUnit.SECONDS);

            assertThat(predA.requestId()).isEqualTo(10L);
            assertThat(predB.requestId()).isEqualTo(20L);
            // Stream B is pure silence -> sigmoid(-1.5) ~= 0.1824; Stream A has broadband harmonics
            assertThat(predB.probability()).isCloseTo(sigmoid(-1.5), within(1e-4));
            assertThat(predA.probability()).isGreaterThan(predB.probability() + 0.10);

            // Resetting stream A must not disturb stream B
            streamA.reset(2L);
            assertThat(streamA.bufferedSamples()).isZero();
            assertThat(streamA.turnSamples()).isZero();
            assertThat(streamB.bufferedSamples()).isEqualTo(2 * 16_000);
            assertThat(streamB.turnSamples()).isEqualTo(2 * 16_000);
        }
    }

    @Test
    void trimsPreTurnAudioWithPrefixPaddingResetsAndResamples48kHzStereoTo16kHz()
            throws Exception {
        Path modelFile = tempDir.resolve(SmartTurnOptions.DEFAULT_MODEL_FILENAME);
        Files.write(modelFile, buildMinimalSmartTurnOnnxModel(800));

        try (SmartTurnDetector detector = SmartTurnDetector.fromModelFile(modelFile);
                SmartTurnStream stream = detector.openStream(
                        TurnDetector.StreamOptions.defaults(), CancellationToken.none())) {

            // 1. Push 3 seconds of 48 kHz stereo audio in 20 ms chunks -> normalizes to 48,000 samples at 16 kHz
            AudioFrame chunk48kStereo = multiToneFrame(48_000, 2, 960);
            for (int i = 0; i < 150; i++) {
                stream.pushAudio(chunk48kStereo);
            }
            long samplesAfterPreRoll = stream.totalSamples();
            assertThat(samplesAfterPreRoll).isBetween(47_900L, 48_000L);
            assertThat(stream.bufferedSamples()).isEqualTo((int) samplesAfterPreRoll);
            assertThat(stream.turnSamples()).isZero();

            // 2. onUserSpeechStart with elapsed=200ms trims old silence/turn buffer down to elapsed + 0.5s prefix
            stream.onUserSpeechStart(new TurnDetector.SpeechBoundary(
                    1L, 1L, samplesAfterPreRoll, Duration.ofMillis(200)));
            int expectedRetained = (int) ((0.2 + 0.5) * 16_000); // 11,200 samples
            assertThat(stream.bufferedSamples()).isEqualTo(expectedRetained);
            assertThat(stream.turnSamples()).isEqualTo(expectedRetained);
            assertThat(stream.isSpeechActive()).isTrue();

            // 3. Continuation within the same turn (speechRevision=2) must NOT trim current turn audio
            stream.pushAudio(AudioFrame.create(16_000, 1, 16_000)); // +1s
            TurnDetector.SpeechBoundary endBoundary = new TurnDetector.SpeechBoundary(
                    1L, 1L, stream.totalSamples(), Duration.ofMillis(1_200));
            stream.onUserSpeechEnd(endBoundary);
            assertThat(stream.isSpeechActive()).isFalse();
            assertThat(stream.lastSpeechEndBoundary()).isEqualTo(endBoundary);

            stream.pushAudio(AudioFrame.create(16_000, 1, 3_200)); // +0.2s pause
            stream.onUserSpeechStart(new TurnDetector.SpeechBoundary(
                    1L, 2L, stream.totalSamples(), Duration.ofMillis(100)));
            assertThat(stream.bufferedSamples()).isEqualTo(expectedRetained + 16_000 + 3_200);
            assertThat(stream.turnSamples()).isEqualTo(expectedRetained + 16_000 + 3_200);

            // 4. Pushing > 8s caps bufferedSamples to ring capacity and snapshot in predict uses trailing 8s
            for (int i = 0; i < 10; i++) {
                stream.pushAudio(AudioFrame.create(16_000, 1, 16_000));
            }
            assertThat(stream.bufferedSamples()).isEqualTo(9 * 16_000);
            TurnDetector.Prediction fullWindowPrediction = stream.predict(
                            new TurnDetector.PredictionRequest(
                                    99L, 1L, 2L, stream.turnSamples(), null, null),
                            CancellationToken.none())
                    .get(10, TimeUnit.SECONDS);
            // Trailing 8s is all zeros -> sigmoid(-1.5)
            assertThat(fullWindowPrediction.probability())
                    .isCloseTo(sigmoid(-1.5), within(1e-4));

            // 5. reset(turnId) clears buffered audio & turnSamples while totalSamples stays monotonic
            long totalBeforeReset = stream.totalSamples();
            stream.reset(2L);
            assertThat(stream.bufferedSamples()).isZero();
            assertThat(stream.turnSamples()).isZero();
            assertThat(stream.totalSamples()).isEqualTo(totalBeforeReset);
            assertThat(stream.lastSpeechEndBoundary()).isNull();
        }
    }

    @Test
    void cancelsInFlightAndPreCancelledPredictionsViaRequestIdTokenResetAndClose()
            throws Exception {
        Path modelFile = tempDir.resolve(SmartTurnOptions.DEFAULT_MODEL_FILENAME);
        Files.write(modelFile, buildMinimalSmartTurnOnnxModel(800));
        SmartTurnOptions options = SmartTurnOptions.builder()
                .modelFile(modelFile)
                .intraOpThreads(1)
                .build();

        CountDownLatch entered1 = new CountDownLatch(1);
        CountDownLatch release1 = new CountDownLatch(1);
        CountDownLatch entered2 = new CountDownLatch(1);
        CountDownLatch release2 = new CountDownLatch(1);
        CountDownLatch entered3 = new CountDownLatch(1);
        CountDownLatch release3 = new CountDownLatch(1);
        AtomicInteger callIndex = new AtomicInteger();

        try (OrtSmartTurnModel realModel = OrtSmartTurnModel.load(modelFile, options);
                SmartTurnDetector detector = SmartTurnDetector.forTesting(
                        options,
                        realModel,
                        features -> {
                            int idx = callIndex.incrementAndGet();
                            try {
                                if (idx == 1) {
                                    entered1.countDown();
                                    release1.await(5, TimeUnit.SECONDS);
                                } else if (idx == 2) {
                                    entered2.countDown();
                                    release2.await(5, TimeUnit.SECONDS);
                                } else if (idx == 3) {
                                    entered3.countDown();
                                    release3.await(5, TimeUnit.SECONDS);
                                }
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                            }
                            return realModel.predict(features);
                        })) {

            // Pre-cancelled token never starts inference
            CancellationToken.Source preCancelled = CancellationToken.source();
            preCancelled.cancel();
            try (SmartTurnStream stream = detector.openStream(
                    TurnDetector.StreamOptions.defaults(), CancellationToken.none())) {
                CompletableFuture<TurnDetector.Prediction> preFut = stream.predict(
                        new TurnDetector.PredictionRequest(1L, 0L, 0L, 0L, null, null),
                        preCancelled.token());
                assertThat(preFut).isCancelled();
                assertThat(callIndex.get()).isZero();

                // 1. Cancel via cancelPrediction(requestId) while inference is blocked
                CompletableFuture<TurnDetector.Prediction> byIdFut = stream.predict(
                        new TurnDetector.PredictionRequest(101L, 0L, 0L, 0L, null, null),
                        CancellationToken.none());
                assertThat(entered1.await(5, TimeUnit.SECONDS)).isTrue();
                stream.cancelPrediction(101L);
                assertThat(byIdFut).isCancelled();
                assertThat(stream.inFlightCount()).isZero();
                release1.countDown();

                // 2. Cancel via caller CancellationToken while inference is blocked
                CancellationToken.Source reqToken = CancellationToken.source();
                CompletableFuture<TurnDetector.Prediction> byTokenFut = stream.predict(
                        new TurnDetector.PredictionRequest(102L, 0L, 0L, 0L, null, null),
                        reqToken.token());
                assertThat(entered2.await(5, TimeUnit.SECONDS)).isTrue();
                reqToken.cancel();
                assertThat(byTokenFut).isCancelled();
                assertThat(stream.inFlightCount()).isZero();
                release2.countDown();

                // 3. Cancel via stream.reset(turnId) while inference is blocked
                CompletableFuture<TurnDetector.Prediction> byResetFut = stream.predict(
                        new TurnDetector.PredictionRequest(103L, 0L, 0L, 0L, null, null),
                        CancellationToken.none());
                assertThat(entered3.await(5, TimeUnit.SECONDS)).isTrue();
                stream.reset(1L);
                assertThat(byResetFut).isCancelled();
                assertThat(stream.inFlightCount()).isZero();
                release3.countDown();
            }

            // 4. Stream-level CancellationToken cancels the stream and rejects subsequent operations
            CancellationToken.Source streamSource = CancellationToken.source();
            SmartTurnStream tokenBoundStream = detector.openStream(
                    TurnDetector.StreamOptions.defaults(), streamSource.token());
            streamSource.cancel();
            assertThat(tokenBoundStream.isClosed()).isTrue();
            assertThatThrownBy(() -> tokenBoundStream.pushAudio(AudioFrame.create(16_000, 1, 160)))
                    .isInstanceOf(CancellationException.class);
        } finally {
            release1.countDown();
            release2.countDown();
            release3.countDown();
        }
    }

    @Test
    void handlesHighConcurrencyStressAcrossSharedDetectorAndMultipleStreams() throws Exception {
        Path modelFile = tempDir.resolve(SmartTurnOptions.DEFAULT_MODEL_FILENAME);
        Files.write(modelFile, buildMinimalSmartTurnOnnxModel(800));

        // Expected silence probability vs broadband signal probability
        double silenceProb = sigmoid(-1.5);
        AudioFrame silence2s = AudioFrame.create(16_000, 1, 2 * 16_000);
        AudioFrame tone48k = multiToneFrame(48_000, 1, 2 * 48_000);

        int workerCount = 12;
        int roundsPerWorker = 4;
        CountDownLatch ready = new CountDownLatch(workerCount);
        CountDownLatch start = new CountDownLatch(1);

        try (SmartTurnDetector detector = SmartTurnDetector.fromModelFile(modelFile);
                ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Void>> futures = new ArrayList<>();
            for (int w = 0; w < workerCount; w++) {
                final int workerId = w;
                final boolean expectSilence = (w % 2 == 0);
                futures.add(pool.submit((Callable<Void>) () -> {
                    ready.countDown();
                    assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                    try (SmartTurnStream stream = detector.openStream(
                            TurnDetector.StreamOptions.defaults(), CancellationToken.none())) {
                        for (int r = 0; r < roundsPerWorker; r++) {
                            long turnId = r + 1L;
                            stream.onUserSpeechStart(new TurnDetector.SpeechBoundary(
                                    turnId, 1L, stream.totalSamples(), Duration.ZERO));
                            stream.pushAudio(expectSilence ? silence2s : tone48k);
                            stream.onUserSpeechEnd(new TurnDetector.SpeechBoundary(
                                    turnId, 1L, stream.totalSamples(), Duration.ofSeconds(2)));

                            long reqId = (long) workerId * 100 + r;
                            TurnDetector.Prediction prediction = stream.predict(
                                            new TurnDetector.PredictionRequest(
                                                    reqId,
                                                    turnId,
                                                    1L,
                                                    stream.turnSamples(),
                                                    null,
                                                    null),
                                            CancellationToken.none())
                                    .get(15, TimeUnit.SECONDS);

                            assertThat(prediction.requestId()).isEqualTo(reqId);
                            assertThat(prediction.turnId()).isEqualTo(turnId);
                            if (expectSilence) {
                                assertThat(prediction.probability())
                                        .isCloseTo(silenceProb, within(1e-4));
                            } else {
                                assertThat(prediction.probability())
                                        .isGreaterThan(silenceProb + 0.10);
                            }
                            stream.reset(turnId + 1);
                        }
                    }
                    return null;
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();

            for (Future<Void> future : futures) {
                future.get(25, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void enforcesBoundedConcurrentInferenceAdmissionAndCancelsWaitersBeforeExecution()
            throws Exception {
        Path modelFile = tempDir.resolve(SmartTurnOptions.DEFAULT_MODEL_FILENAME);
        Files.write(modelFile, buildMinimalSmartTurnOnnxModel(800));
        SmartTurnOptions options = SmartTurnOptions.builder()
                .modelFile(modelFile)
                .intraOpThreads(1)
                .maxConcurrentInferences(1)
                .build();

        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maxActive = new AtomicInteger();
        AtomicInteger totalExecuted = new AtomicInteger();

        try (OrtSmartTurnModel realModel = OrtSmartTurnModel.load(modelFile, options);
                SmartTurnDetector detector = SmartTurnDetector.forTesting(
                        options,
                        realModel,
                        features -> {
                            int now = active.incrementAndGet();
                            maxActive.accumulateAndGet(now, Math::max);
                            int count = totalExecuted.incrementAndGet();
                            try {
                                if (count == 1) {
                                    firstEntered.countDown();
                                    releaseFirst.await(10, TimeUnit.SECONDS);
                                }
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                            } finally {
                                active.decrementAndGet();
                            }
                            return realModel.predict(features);
                        })) {
            List<SmartTurnStream> streams = new ArrayList<>();
            List<CancellationToken.Source> sources = new ArrayList<>();
            List<CompletableFuture<TurnDetector.Prediction>> futures = new ArrayList<>();
            try {
                for (int i = 0; i < 5; i++) {
                    SmartTurnStream stream = detector.openStream(
                            TurnDetector.StreamOptions.defaults(), CancellationToken.none());
                    streams.add(stream);
                    CancellationToken.Source source = CancellationToken.source();
                    sources.add(source);
                    futures.add(stream.predict(
                            new TurnDetector.PredictionRequest(i + 1L, 0L, 0L, 0L, null, null),
                            source.token()));
                }
                assertThat(firstEntered.await(5, TimeUnit.SECONDS)).isTrue();
                // Cancel waiters 2..4 while request 1 occupies the single permit
                for (int i = 1; i < 4; i++) {
                    sources.get(i).cancel();
                    assertThat(futures.get(i)).isCancelled();
                }
                assertThat(totalExecuted.get()).isEqualTo(1);
                assertThat(maxActive.get()).isEqualTo(1);

                releaseFirst.countDown();
                assertThat(futures.get(0).get(10, TimeUnit.SECONDS).requestId()).isEqualTo(1L);
                assertThat(futures.get(4).get(10, TimeUnit.SECONDS).requestId()).isEqualTo(5L);
                assertThat(totalExecuted.get()).isEqualTo(2);
                assertThat(maxActive.get()).isEqualTo(1);
            } finally {
                releaseFirst.countDown();
                for (SmartTurnStream stream : streams) {
                    stream.close();
                }
            }
            assertThat(detector.activeStreamCount()).isZero();
        }
    }

    @Test
    void cancelsSupersededPredictionOnSameStreamBeforeAdmission() throws Exception {
        Path modelFile = tempDir.resolve(SmartTurnOptions.DEFAULT_MODEL_FILENAME);
        Files.write(modelFile, buildMinimalSmartTurnOnnxModel(800));
        SmartTurnOptions options = SmartTurnOptions.builder()
                .modelFile(modelFile)
                .intraOpThreads(1)
                .maxConcurrentInferences(1)
                .build();

        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        try (OrtSmartTurnModel realModel = OrtSmartTurnModel.load(modelFile, options);
                SmartTurnDetector detector = SmartTurnDetector.forTesting(
                        options,
                        realModel,
                        features -> {
                            entered.countDown();
                            try {
                                release.await(10, TimeUnit.SECONDS);
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                            }
                            return 0.75;
                        });
                SmartTurnStream stream = detector.openStream(
                        TurnDetector.StreamOptions.defaults(), CancellationToken.none())) {
            CompletableFuture<TurnDetector.Prediction> first = stream.predict(
                    new TurnDetector.PredictionRequest(10L, 1L, 1L, 0L, null, null),
                    CancellationToken.none());
            assertThat(entered.await(5, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<TurnDetector.Prediction> second = stream.predict(
                    new TurnDetector.PredictionRequest(11L, 1L, 2L, 0L, null, null),
                    CancellationToken.none());
            assertThat(first).isCancelled();
            release.countDown();
            assertThat(second.get(10, TimeUnit.SECONDS).requestId()).isEqualTo(11L);
            assertThat(stream.inFlightCount()).isZero();
        } finally {
            release.countDown();
        }
    }

    @Test
    void longHistoryAbsoluteTimestampBoundaryExcludesPriorTurnAudioAndNextUtterance()
            throws Exception {
        Path modelFile = tempDir.resolve(SmartTurnOptions.DEFAULT_MODEL_FILENAME);
        Files.write(modelFile, buildMinimalSmartTurnOnnxModel(800));
        double silenceProb = sigmoid(-1.5);

        try (SmartTurnDetector detector = SmartTurnDetector.fromModelFile(modelFile);
                SmartTurnStream stream = detector.openStream(
                        TurnDetector.StreamOptions.defaults(), CancellationToken.none())) {
            // Turn 1: 10 seconds of loud multi-tone speech ending in 0.5s of quiet pre-roll
            stream.pushAudio(multiToneFrame(16_000, 1, 10 * 16_000));
            stream.pushAudio(AudioFrame.create(16_000, 1, 8_000)); // 0.5s silence lead-in
            long turn2Start = stream.totalSamples(); // 168,000 samples (10.5s)

            // Production PipelineEngine passes absolute event.timestamp() as boundary.elapsed()
            stream.onUserSpeechStart(new TurnDetector.SpeechBoundary(
                    2L, 1L, turn2Start, Duration.ofMillis(turn2Start * 1_000L / 16_000L)));
            assertThat(stream.bufferedSamples()).isEqualTo(8_000);
            assertThat(stream.turnStartSample()).isEqualTo(turn2Start - 8_000);

            // Turn 2: 1 second of silence followed by speech end boundary
            stream.pushAudio(AudioFrame.create(16_000, 1, 16_000));
            long turn2End = stream.totalSamples();
            stream.onUserSpeechEnd(new TurnDetector.SpeechBoundary(
                    2L, 1L, turn2End, Duration.ofMillis(turn2End * 1_000L / 16_000L)));

            // Simulate branch skew: loud Turn 3 audio arrives BEFORE predict() executes for Turn 2
            stream.pushAudio(multiToneFrame(16_000, 1, 2 * 16_000));

            TurnDetector.Prediction prediction = stream.predict(
                            new TurnDetector.PredictionRequest(
                                    77L, 2L, 1L, turn2End - (turn2Start - 8_000), null, null),
                            CancellationToken.none())
                    .get(10, TimeUnit.SECONDS);
            // Both Turn 1 tone and Turn 3 tone must be excluded -> pure silence probability
            assertThat(prediction.probability()).isCloseTo(silenceProb, within(1e-4));
        }
    }

    @Test
    void openStreamCancellationRaceLeavesZeroActiveStreams() throws Exception {
        Path modelFile = tempDir.resolve(SmartTurnOptions.DEFAULT_MODEL_FILENAME);
        Files.write(modelFile, buildMinimalSmartTurnOnnxModel(800));

        try (SmartTurnDetector detector = SmartTurnDetector.fromModelFile(modelFile);
                ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 100; i++) {
                CancellationToken.Source source = CancellationToken.source();
                CountDownLatch ready = new CountDownLatch(2);
                CountDownLatch start = new CountDownLatch(1);
                Future<SmartTurnStream> openFuture = pool.submit(() -> {
                    ready.countDown();
                    start.await(2, TimeUnit.SECONDS);
                    try {
                        return detector.openStream(
                                TurnDetector.StreamOptions.defaults(), source.token());
                    } catch (CancellationException expected) {
                        return null;
                    }
                });
                Future<?> cancelFuture = pool.submit(() -> {
                    ready.countDown();
                    start.await(2, TimeUnit.SECONDS);
                    source.cancel();
                    return null;
                });
                assertThat(ready.await(2, TimeUnit.SECONDS)).isTrue();
                start.countDown();
                SmartTurnStream opened = openFuture.get(5, TimeUnit.SECONDS);
                cancelFuture.get(5, TimeUnit.SECONDS);
                if (opened != null) {
                    opened.close();
                }
                assertThat(detector.activeStreamCount()).isZero();
            }
        }
    }

    @Test
    void builderPropagatesExpectedSha256IntoDownloader() throws Exception {
        byte[] modelBytes = buildMinimalSmartTurnOnnxModel(800);
        HttpServer server = HttpServer.create(
                new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        ExecutorService serverPool = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(serverPool);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(200, modelBytes.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(modelBytes);
            }
        });
        server.start();
        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            SmartTurnModelDownloader downloader = SmartTurnModelDownloader.builder()
                    .baseUrl(baseUrl)
                    .expectedSha256(null)
                    .build();
            Path destination = tempDir.resolve("propagated").resolve("model.onnx");
            assertThatThrownBy(() -> SmartTurnDetector.builder()
                            .downloader(downloader)
                            .modelFile(destination)
                            .expectedSha256("f".repeat(64))
                            .build())
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining("SHA-256 mismatch");
            // Propagated check must reject during download BEFORE installing destination file
            assertThat(Files.exists(destination)).isFalse();
        } finally {
            server.stop(0);
            serverPool.shutdownNow();
        }
    }

    @Test
    void completionCallbackSchedulingNestedPredictionOnSinglePermitDoesNotDeadlock()
            throws Exception {
        Path modelFile = tempDir.resolve(SmartTurnOptions.DEFAULT_MODEL_FILENAME);
        Files.write(modelFile, buildMinimalSmartTurnOnnxModel(800));
        SmartTurnOptions options = SmartTurnOptions.builder()
                .modelFile(modelFile)
                .intraOpThreads(1)
                .maxConcurrentInferences(1)
                .build();

        CountDownLatch enteredA = new CountDownLatch(1);
        CountDownLatch releaseA = new CountDownLatch(1);
        AtomicInteger executionCount = new AtomicInteger();
        AtomicReference<Thread> callbackThread = new AtomicReference<>();
        AtomicReference<TurnDetector.Prediction> nestedResult = new AtomicReference<>();

        try (OrtSmartTurnModel realModel = OrtSmartTurnModel.load(modelFile, options);
                SmartTurnDetector detector = SmartTurnDetector.forTesting(
                        options,
                        realModel,
                        features -> {
                            if (executionCount.incrementAndGet() == 1) {
                                enteredA.countDown();
                                try {
                                    releaseA.await(10, TimeUnit.SECONDS);
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                }
                            }
                            return realModel.predict(features);
                        });
                SmartTurnStream streamA = detector.openStream(
                        TurnDetector.StreamOptions.defaults(), CancellationToken.none());
                SmartTurnStream streamB = detector.openStream(
                        TurnDetector.StreamOptions.defaults(), CancellationToken.none())) {
            CompletableFuture<TurnDetector.Prediction> predA = streamA.predict(
                    new TurnDetector.PredictionRequest(100L, 1L, 1L, 0L, null, null),
                    CancellationToken.none());
            assertThat(enteredA.await(5, TimeUnit.SECONDS)).isTrue();

            CompletableFuture<Void> chained = predA.thenAccept(result -> {
                callbackThread.set(Thread.currentThread());
                TurnDetector.Prediction predB = streamB.predict(
                                new TurnDetector.PredictionRequest(200L, 2L, 1L, 0L, null, null),
                                CancellationToken.none())
                        .join();
                nestedResult.set(predB);
            });

            releaseA.countDown();
            chained.get(5, TimeUnit.SECONDS);

            assertThat(callbackThread.get()).isNotNull();
            assertThat(nestedResult.get()).isNotNull();
            assertThat(nestedResult.get().requestId()).isEqualTo(200L);
            assertThat(executionCount.get()).isEqualTo(2);
            assertThat(streamA.inFlightCount()).isZero();
            assertThat(streamB.inFlightCount()).isZero();
        } finally {
            releaseA.countDown();
        }
    }

    @Test
    void admissionWaitPreservesPreWaitPcmSnapshotAndEvictedBoundaryFailsExplicitly()
            throws Exception {
        Path modelFile = tempDir.resolve(SmartTurnOptions.DEFAULT_MODEL_FILENAME);
        Files.write(modelFile, buildMinimalSmartTurnOnnxModel(800));
        SmartTurnOptions options = SmartTurnOptions.builder()
                .modelFile(modelFile)
                .intraOpThreads(1)
                .maxConcurrentInferences(1)
                .build();

        CountDownLatch enteredA = new CountDownLatch(1);
        CountDownLatch releaseA = new CountDownLatch(1);
        AtomicInteger executionCount = new AtomicInteger();
        AtomicReference<float[]> featuresForB = new AtomicReference<>();

        try (OrtSmartTurnModel realModel = OrtSmartTurnModel.load(modelFile, options);
                SmartTurnDetector detector = SmartTurnDetector.forTesting(
                        options,
                        realModel,
                        features -> {
                            int idx = executionCount.incrementAndGet();
                            if (idx == 1) {
                                enteredA.countDown();
                                try {
                                    releaseA.await(10, TimeUnit.SECONDS);
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                }
                            } else if (idx == 2) {
                                featuresForB.set(features.clone());
                            }
                            return realModel.predict(features);
                        });
                SmartTurnStream streamA = detector.openStream(
                        TurnDetector.StreamOptions.defaults(), CancellationToken.none());
                SmartTurnStream streamB = detector.openStream(
                        TurnDetector.StreamOptions.defaults(), CancellationToken.none())) {
            CompletableFuture<TurnDetector.Prediction> predA = streamA.predict(
                    new TurnDetector.PredictionRequest(1L, 1L, 1L, 0L, null, null),
                    CancellationToken.none());
            assertThat(enteredA.await(5, TimeUnit.SECONDS)).isTrue();

            // Stream B has 2 seconds of pure silence when predict() is called.
            streamB.onUserSpeechStart(
                    new TurnDetector.SpeechBoundary(1L, 1L, 0L, Duration.ZERO));
            streamB.pushAudio(AudioFrame.create(16_000, 1, 2 * 16_000));
            CompletableFuture<TurnDetector.Prediction> predB = streamB.predict(
                    new TurnDetector.PredictionRequest(2L, 1L, 1L, 2 * 16_000L, null, null),
                    CancellationToken.none());

            // While B waits for the single permit, overwrite its entire 9s ring buffer with tone.
            streamB.pushAudio(multiToneFrame(16_000, 1, 10 * 16_000));
            assertThat(executionCount.get()).isEqualTo(1);

            releaseA.countDown();
            assertThat(predA.get(5, TimeUnit.SECONDS).requestId()).isEqualTo(1L);
            TurnDetector.Prediction resultB = predB.get(5, TimeUnit.SECONDS);
            assertThat(resultB.requestId()).isEqualTo(2L);
            assertThat(resultB.probability()).isCloseTo(sigmoid(-1.5), within(1e-4));
            assertThat(featuresForB.get()).isNotNull();
            assertThat(featuresForB.get()).containsOnly(-1.5f);

            // An explicit speech-end boundary already evicted from the ring buffer fails explicitly.
            streamB.reset(2L);
            streamB.pushAudio(AudioFrame.create(16_000, 1, 16_000)); // 1s
            long endSample = streamB.totalSamples();
            streamB.onUserSpeechEnd(new TurnDetector.SpeechBoundary(
                    2L, 1L, endSample, Duration.ofSeconds(1)));
            streamB.pushAudio(AudioFrame.create(16_000, 1, 10 * 16_000)); // evicts endSample
            CompletableFuture<TurnDetector.Prediction> evicted = streamB.predict(
                    new TurnDetector.PredictionRequest(3L, 2L, 1L, 16_000L, null, null),
                    CancellationToken.none());
            assertThat(evicted).isCompletedExceptionally();
            assertThatThrownBy(evicted::join)
                    .hasCauseInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("evicted");
        } finally {
            releaseA.countDown();
        }
    }

    private static AudioFrame multiToneFrame(
            int sampleRate, int channels, int samplesPerChannel) {
        short[] samples = new short[samplesPerChannel * channels];
        for (int i = 0; i < samplesPerChannel; i++) {
            double t = i / (double) sampleRate;
            double sum = 0.0;
            for (int h = 1; h <= 16; h++) {
                sum += Math.sin(2.0 * Math.PI * (220.0 * h) * t);
            }
            short sample = (short) Math.round((sum / 16.0) * 16_000.0);
            int base = i * channels;
            for (int ch = 0; ch < channels; ch++) {
                samples[base + ch] = sample;
            }
        }
        return AudioFrame.fromPcm16(samples, sampleRate, channels);
    }

    private static double sigmoid(double x) {
        return 1.0 / (1.0 + Math.exp(-x));
    }

    private static String sha256Hex(byte[] data) throws Exception {
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(data);
        return HexFormat.of().formatHex(digest);
    }

    /**
     * Builds a minimal valid ONNX opset-13 {@code ModelProto}:
     * {@code input_features[1, 80, frames] -> ReduceMean(axes=[1,2], keepdims=1) -> Sigmoid -> prob[1, 1, 1]}.
     */
    private static byte[] buildMinimalSmartTurnOnnxModel(int frames) {
        byte[] axesAttr = proto(out -> {
            writeString(out, 1, "axes");
            writeVarintField(out, 8, 1);
            writeVarintField(out, 8, 2);
            writeVarintField(out, 20, 7); // INTS
        });
        byte[] keepdimsAttr = proto(out -> {
            writeString(out, 1, "keepdims");
            writeVarintField(out, 3, 1);
            writeVarintField(out, 20, 2); // INT
        });
        byte[] reduceMeanNode = proto(out -> {
            writeString(out, 1, "input_features");
            writeString(out, 2, "mean");
            writeString(out, 4, "ReduceMean");
            writeBytes(out, 5, axesAttr);
            writeBytes(out, 5, keepdimsAttr);
        });
        byte[] sigmoidNode = proto(out -> {
            writeString(out, 1, "mean");
            writeString(out, 2, "prob");
            writeString(out, 4, "Sigmoid");
        });

        byte[] inputInfo = valueInfo("input_features", 1, 80, frames);
        byte[] outputInfo = valueInfo("prob", 1, 1, 1);

        byte[] graph = proto(out -> {
            writeBytes(out, 1, reduceMeanNode);
            writeBytes(out, 1, sigmoidNode);
            writeString(out, 2, "smart_turn_test");
            writeBytes(out, 11, inputInfo);
            writeBytes(out, 12, outputInfo);
        });
        byte[] opset = proto(out -> writeVarintField(out, 2, 13));

        return proto(out -> {
            writeVarintField(out, 1, 8); // ir_version = 8
            writeBytes(out, 7, graph);
            writeBytes(out, 8, opset);
        });
    }

    private static byte[] valueInfo(String name, long... dims) {
        byte[] shape = proto(out -> {
            for (long dim : dims) {
                writeBytes(out, 1, proto(d -> writeVarintField(d, 1, dim)));
            }
        });
        byte[] tensorType = proto(out -> {
            writeVarintField(out, 1, 1); // FLOAT
            writeBytes(out, 2, shape);
        });
        byte[] typeProto = proto(out -> writeBytes(out, 1, tensorType));
        return proto(out -> {
            writeString(out, 1, name);
            writeBytes(out, 2, typeProto);
        });
    }

    private static byte[] proto(java.util.function.Consumer<ByteArrayOutputStream> writer) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writer.accept(out);
        return out.toByteArray();
    }

    private static void writeVarintField(ByteArrayOutputStream out, int field, long value) {
        writeVarint(out, ((long) field << 3));
        writeVarint(out, value);
    }

    private static void writeString(ByteArrayOutputStream out, int field, String value) {
        writeBytes(out, field, value.getBytes(StandardCharsets.UTF_8));
    }

    private static void writeBytes(ByteArrayOutputStream out, int field, byte[] payload) {
        writeVarint(out, ((long) field << 3) | 2);
        writeVarint(out, payload.length);
        out.writeBytes(payload);
    }

    private static void writeVarint(ByteArrayOutputStream out, long value) {
        long v = value;
        while ((v & ~0x7FL) != 0) {
            out.write((int) ((v & 0x7F) | 0x80));
            v >>>= 7;
        }
        out.write((int) v);
    }
}
