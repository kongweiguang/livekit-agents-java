/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eot.smartturn;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpServer;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(30)
class SmartTurnModelDownloaderTest {

    private static final String MODEL_PATH =
            "/pipecat-ai/smart-turn-v3/resolve/main/smart-turn-v3.2-cpu.onnx";

    @TempDir
    Path tempDir;

    private HttpServer server;
    private ExecutorService serverExecutor;

    @AfterEach
    void stopServer() {
        if (server != null) {
            server.stop(0);
            server = null;
        }
        if (serverExecutor != null) {
            serverExecutor.shutdownNow();
            serverExecutor = null;
        }
    }

    @Test
    void downloadsAtomicallySkipsValidCacheAndForceRefreshes() throws Exception {
        byte[] v1 = "SMART-TURN-V3-MODEL-V1".getBytes(StandardCharsets.UTF_8);
        byte[] v2 = "SMART-TURN-V3-MODEL-V2".getBytes(StandardCharsets.UTF_8);
        AtomicReference<byte[]> currentPayload = new AtomicReference<>(v1);
        AtomicInteger hits = new AtomicInteger();

        startServer(exchange -> {
            if (!MODEL_PATH.equals(exchange.getRequestURI().getPath())) {
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            hits.incrementAndGet();
            byte[] payload = currentPayload.get();
            exchange.sendResponseHeaders(200, payload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(payload);
            }
        });

        String shaV1 = sha256Hex(v1);
        SmartTurnModelDownloader downloader = SmartTurnModelDownloader.builder()
                .baseUrl(baseUrl() + "/")
                .expectedSha256(shaV1)
                .build();
        assertThat(downloader.modelUrl()).isEqualTo(baseUrl() + MODEL_PATH);

        Path targetDir = tempDir.resolve("cache");
        Path downloaded = downloader.download(targetDir);
        assertThat(downloaded).isEqualTo(targetDir.resolve(SmartTurnModelDownloader.DEFAULT_MODEL_FILENAME));
        assertThat(Files.readAllBytes(downloaded)).isEqualTo(v1);
        assertThat(hits.get()).isEqualTo(1);
        assertNoTempFiles(targetDir);

        // Second call hits valid cache and avoids HTTP request
        assertThat(downloader.download(targetDir)).isEqualTo(downloaded);
        assertThat(hits.get()).isEqualTo(1);

        // Force refresh replaces atomically
        currentPayload.set(v2);
        SmartTurnModelDownloader forced = SmartTurnModelDownloader.builder()
                .baseUrl(baseUrl())
                .expectedSha256(sha256Hex(v2))
                .force(true)
                .build();
        assertThat(forced.download(targetDir)).isEqualTo(downloaded);
        assertThat(Files.readAllBytes(downloaded)).isEqualTo(v2);
        assertThat(hits.get()).isEqualTo(2);
        assertNoTempFiles(targetDir);
    }

    @Test
    void concurrentDownloadsSerializeCleanlyWithoutCorruptionOrRaces() throws Exception {
        byte[] payload = "CONCURRENT-SMART-TURN-PAYLOAD-1234567890".getBytes(StandardCharsets.UTF_8);
        String expectedSha = sha256Hex(payload);
        AtomicInteger hits = new AtomicInteger();
        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);

        startServer(exchange -> {
            hits.incrementAndGet();
            firstEntered.countDown();
            try {
                releaseFirst.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            exchange.sendResponseHeaders(200, payload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(payload);
            }
        });

        SmartTurnModelDownloader downloader = SmartTurnModelDownloader.builder()
                .baseUrl(baseUrl())
                .expectedSha256(expectedSha)
                .build();
        Path targetDir = tempDir.resolve("concurrent");

        int workers = 8;
        CountDownLatch ready = new CountDownLatch(workers);
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Path>> futures = new ArrayList<>();
            for (int i = 0; i < workers; i++) {
                futures.add(pool.submit((Callable<Path>) () -> {
                    ready.countDown();
                    assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                    return downloader.download(targetDir);
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            assertThat(firstEntered.await(5, TimeUnit.SECONDS)).isTrue();
            releaseFirst.countDown();

            for (Future<Path> future : futures) {
                Path result = future.get(15, TimeUnit.SECONDS);
                assertThat(Files.readAllBytes(result)).isEqualTo(payload);
            }
        } finally {
            releaseFirst.countDown();
        }

        // First winner downloads once; remaining 7 callers observe valid cache under lock
        assertThat(hits.get()).isEqualTo(1);
        assertNoTempFiles(targetDir);
        assertThat(SmartTurnModelDownloader.activeLockEntryCount()).isZero();
    }

    @Test
    void recoversFromEmptyOrChecksumCorruptedCacheAndRejectsCorruptDownload() throws Exception {
        byte[] goodPayload = "VALID-SMART-TURN-BYTES".getBytes(StandardCharsets.UTF_8);
        String goodSha = sha256Hex(goodPayload);
        AtomicReference<byte[]> served = new AtomicReference<>(goodPayload);
        AtomicInteger hits = new AtomicInteger();

        startServer(exchange -> {
            hits.incrementAndGet();
            byte[] payload = served.get();
            if (payload.length == 0) {
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(200, payload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(payload);
            }
        });

        SmartTurnModelDownloader downloader = SmartTurnModelDownloader.builder()
                .baseUrl(baseUrl())
                .expectedSha256(goodSha)
                .build();
        Path targetDir = tempDir.resolve("repair");
        Files.createDirectories(targetDir);
        Path destination = targetDir.resolve(SmartTurnModelDownloader.DEFAULT_MODEL_FILENAME);

        // 1. Empty cached file -> re-downloaded automatically
        Files.write(destination, new byte[0]);
        downloader.download(targetDir);
        assertThat(Files.readAllBytes(destination)).isEqualTo(goodPayload);
        assertThat(hits.get()).isEqualTo(1);

        // 2. Corrupted cached file (SHA mismatch) -> re-downloaded automatically
        Files.write(destination, "CORRUPTED-BYTES".getBytes(StandardCharsets.UTF_8));
        downloader.download(targetDir);
        assertThat(Files.readAllBytes(destination)).isEqualTo(goodPayload);
        assertThat(hits.get()).isEqualTo(2);

        // 3. Server serves corrupt bytes -> fails SHA check without clobbering clean target
        Path freshDir = tempDir.resolve("bad-remote");
        served.set("TAMPERED-REMOTE-PAYLOAD".getBytes(StandardCharsets.UTF_8));
        assertThatThrownBy(() -> downloader.download(freshDir))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("SHA-256 mismatch");
        assertThat(Files.exists(freshDir.resolve(SmartTurnModelDownloader.DEFAULT_MODEL_FILENAME)))
                .isFalse();
        assertNoTempFiles(freshDir);

        // 4. Server serves 0-byte body -> fails empty check
        served.set(new byte[0]);
        assertThatThrownBy(() -> downloader.download(freshDir))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("empty");
        assertThat(Files.exists(freshDir.resolve(SmartTurnModelDownloader.DEFAULT_MODEL_FILENAME)))
                .isFalse();
        assertNoTempFiles(freshDir);
    }

    @Test
    void defaultDescriptorRejectsCorrupted100ByteCacheAndRedownloads() throws Exception {
        AtomicInteger hits = new AtomicInteger();
        startServer(exchange -> {
            hits.incrementAndGet();
            byte[] badRemote = new byte[128];
            exchange.sendResponseHeaders(200, badRemote.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(badRemote);
            }
        });

        SmartTurnModelDownloader officialMirror = SmartTurnModelDownloader.builder()
                .baseUrl(baseUrl())
                .build();
        assertThat(officialMirror.expectedSize())
                .isEqualTo(SmartTurnModelDownloader.DEFAULT_EXPECTED_SIZE);
        assertThat(officialMirror.expectedSha256())
                .isEqualTo(SmartTurnModelDownloader.DEFAULT_SHA256);

        Path targetDir = tempDir.resolve("official-corrupt-cache");
        Files.createDirectories(targetDir);
        Path destination = targetDir.resolve(SmartTurnModelDownloader.DEFAULT_MODEL_FILENAME);
        Files.write(destination, new byte[100]);

        // Corrupted 100-byte cache must NOT be accepted; downloader must attempt re-download and
        // reject the mismatched remote artifact.
        assertThatThrownBy(() -> officialMirror.download(targetDir))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Size mismatch");
        assertThat(hits.get()).isEqualTo(1);
        assertNoTempFiles(targetDir);
        assertThat(SmartTurnModelDownloader.activeLockEntryCount()).isZero();
    }

    @Test
    void cancellationCompletesPromptlyWhileWaitingForOccupiedDownloadLock() throws Exception {
        CountDownLatch holderEntered = new CountDownLatch(1);
        CountDownLatch releaseHolder = new CountDownLatch(1);
        AtomicInteger hits = new AtomicInteger();

        startServer(exchange -> {
            hits.incrementAndGet();
            holderEntered.countDown();
            try {
                releaseHolder.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            byte[] payload = "HELD-DOWNLOAD".getBytes(StandardCharsets.UTF_8);
            try {
                exchange.sendResponseHeaders(200, payload.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(payload);
                }
            } catch (IOException ignored) {
                // Ignored when test releases after cancellation check.
            }
        });

        byte[] expectedPayload = "HELD-DOWNLOAD".getBytes(StandardCharsets.UTF_8);
        SmartTurnModelDownloader downloader = SmartTurnModelDownloader.builder()
                .baseUrl(baseUrl())
                .expectedSha256(sha256Hex(expectedPayload))
                .build();
        Path targetDir = tempDir.resolve("lock-cancel");

        CancellationToken.Source holderToken = CancellationToken.source();
        CancellationToken.Source waiterToken = CancellationToken.source();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Path> holder = pool.submit(() -> downloader.download(targetDir, holderToken.token()));
            assertThat(holderEntered.await(5, TimeUnit.SECONDS)).isTrue();

            Future<Path> waiter = pool.submit(() -> downloader.download(targetDir, waiterToken.token()));
            // Cancel waiter while holder still blocks inside HTTP response handler holding path lock
            waiterToken.cancel();
            assertThatThrownBy(() -> waiter.get(2, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(CancellationException.class);
            // Holder is still blocked -> confirms waiter exited cooperatively without waiting for holder
            assertThat(holder.isDone()).isFalse();

            releaseHolder.countDown();
            Path downloaded = holder.get(10, TimeUnit.SECONDS);
            assertThat(Files.readAllBytes(downloaded)).isEqualTo(expectedPayload);
            assertThat(hits.get()).isEqualTo(1);
        } finally {
            releaseHolder.countDown();
        }
        assertThat(SmartTurnModelDownloader.activeLockEntryCount()).isZero();
    }

    @Test
    void httpErrorThrowsModelDownloadExceptionAndCleansTempFiles() throws Exception {
        startServer(exchange -> {
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        });

        SmartTurnModelDownloader downloader = SmartTurnModelDownloader.builder()
                .baseUrl(baseUrl())
                .build();
        Path targetDir = tempDir.resolve("not-found");
        assertThatThrownBy(() -> downloader.download(targetDir))
                .isInstanceOf(SmartTurnModelDownloader.ModelDownloadException.class)
                .hasMessageContaining("HTTP 404")
                .satisfies(err -> {
                    var ex = (SmartTurnModelDownloader.ModelDownloadException) err;
                    assertThat(ex.statusCode()).isEqualTo(404);
                    assertThat(ex.url()).endsWith(MODEL_PATH);
                });
        assertThat(Files.exists(targetDir.resolve(SmartTurnModelDownloader.DEFAULT_MODEL_FILENAME)))
                .isFalse();
        assertNoTempFiles(targetDir);
    }

    @Test
    void cancellationAbortsInFlightDownloadAndPreCancelledSkipsHttp() throws Exception {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger hits = new AtomicInteger();

        startServer(exchange -> {
            hits.incrementAndGet();
            started.countDown();
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            byte[] payload = "LATE-PAYLOAD".getBytes(StandardCharsets.UTF_8);
            try {
                exchange.sendResponseHeaders(200, payload.length);
                try (OutputStream out = exchange.getResponseBody()) {
                    out.write(payload);
                }
            } catch (IOException ignored) {
                // Expected when OkHttp cancels the socket mid-flight.
            }
        });

        SmartTurnModelDownloader downloader = SmartTurnModelDownloader.builder()
                .baseUrl(baseUrl())
                .build();
        Path targetDir = tempDir.resolve("cancel");

        CancellationToken.Source preCancelled = CancellationToken.source();
        preCancelled.cancel();
        assertThatThrownBy(() -> downloader.download(targetDir, preCancelled.token()))
                .isInstanceOf(CancellationException.class);
        assertThat(hits.get()).isZero();

        CancellationToken.Source inFlight = CancellationToken.source();
        try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
            Future<Path> future = pool.submit(
                    () -> downloader.download(targetDir, inFlight.token()));
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
            inFlight.cancel();
            assertThatThrownBy(() -> future.get(10, TimeUnit.SECONDS))
                    .hasCauseInstanceOf(CancellationException.class);
        } finally {
            release.countDown();
        }

        assertThat(Files.exists(targetDir.resolve(SmartTurnModelDownloader.DEFAULT_MODEL_FILENAME)))
                .isFalse();
        assertNoTempFiles(targetDir);
        assertThat(SmartTurnModelDownloader.activeLockEntryCount()).isZero();
    }

    @Test
    void defaultCacheIsolatesCustomRevisionsAndReposWithSameFilename() throws Exception {
        byte[] payloadA = "CUSTOM-REV-A-PAYLOAD".getBytes(StandardCharsets.UTF_8);
        byte[] payloadB = "CUSTOM-REV-B-PAYLOAD".getBytes(StandardCharsets.UTF_8);
        AtomicInteger hits = new AtomicInteger();

        startServer(exchange -> {
            hits.incrementAndGet();
            String path = exchange.getRequestURI().getPath();
            byte[] payload;
            if (path.contains("/resolve/rev-a/")) {
                payload = payloadA;
            } else if (path.contains("/resolve/rev-b/")) {
                payload = payloadB;
            } else {
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(200, payload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(payload);
            }
        });

        String originalHome = System.getProperty("user.home");
        System.setProperty("user.home", tempDir.toString());
        try {
            Path official = SmartTurnModelDownloader.defaultCacheDirectory();
            assertThat(SmartTurnModelDownloader.cacheDirectoryFor(
                    SmartTurnModelDownloader.DEFAULT_REPO_ID,
                    SmartTurnModelDownloader.DEFAULT_REVISION))
                    .isEqualTo(official);

            Path slashRev = SmartTurnModelDownloader.cacheDirectoryFor("org/repo", "feature/a");
            Path underscoreRev = SmartTurnModelDownloader.cacheDirectoryFor("org/repo", "feature_a");
            Path traversalRev = SmartTurnModelDownloader.cacheDirectoryFor("org/repo", "../escape");
            assertThat(slashRev).isNotEqualTo(underscoreRev);
            assertThat(slashRev).isNotEqualTo(official);
            assertThat(traversalRev.normalize()).startsWithRaw(official.getParent().normalize());

            SmartTurnModelDownloader revA = SmartTurnModelDownloader.builder()
                    .baseUrl(baseUrl())
                    .repoId("org/custom-turn")
                    .revision("rev-a")
                    .modelFilename("model.onnx")
                    .build();
            SmartTurnModelDownloader revB = SmartTurnModelDownloader.builder()
                    .baseUrl(baseUrl())
                    .repoId("org/custom-turn")
                    .revision("rev-b")
                    .modelFilename("model.onnx")
                    .build();

            Path fileA = revA.downloadToDefaultCache(CancellationToken.none());
            Path fileB = revB.downloadToDefaultCache(CancellationToken.none());

            assertThat(fileA).isNotEqualTo(fileB);
            assertThat(fileA.getParent()).isNotEqualTo(official);
            assertThat(fileB.getParent()).isNotEqualTo(official);
            assertThat(Files.readAllBytes(fileA)).isEqualTo(payloadA);
            assertThat(Files.readAllBytes(fileB)).isEqualTo(payloadB);
            assertThat(hits.get()).isEqualTo(2);

            // Re-using either downloader hits its own isolated cache without overwriting the other.
            assertThat(revA.downloadToDefaultCache(CancellationToken.none())).isEqualTo(fileA);
            assertThat(revB.downloadToDefaultCache(CancellationToken.none())).isEqualTo(fileB);
            assertThat(hits.get()).isEqualTo(2);
            assertThat(Files.readAllBytes(fileA)).isEqualTo(payloadA);
            assertThat(Files.readAllBytes(fileB)).isEqualTo(payloadB);
        } finally {
            if (originalHome == null) {
                System.clearProperty("user.home");
            } else {
                System.setProperty("user.home", originalHome);
            }
        }
    }

    private void startServer(com.sun.net.httpserver.HttpHandler handler) throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        serverExecutor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(serverExecutor);
        server.createContext("/", handler);
        server.start();
    }

    private String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private static String sha256Hex(byte[] data) throws Exception {
        byte[] digest = MessageDigest.getInstance("SHA-256").digest(data);
        return HexFormat.of().formatHex(digest);
    }

    private static void assertNoTempFiles(Path directory) throws IOException {
        if (!Files.exists(directory)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(directory)) {
            List<Path> leftovers = walk.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(".tmp"))
                    .toList();
            assertThat(leftovers).isEmpty();
        }
    }
}
