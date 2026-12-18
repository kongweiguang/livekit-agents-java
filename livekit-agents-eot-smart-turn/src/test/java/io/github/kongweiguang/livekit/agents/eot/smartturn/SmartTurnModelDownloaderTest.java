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
        assertNoTempOrLockFiles(targetDir);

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
        assertNoTempOrLockFiles(targetDir);
    }

    @Test
    void concurrentDownloadsSerializeCleanlyWithoutCorruptionOrRaces() throws Exception {
        byte[] payload = "CONCURRENT-SMART-TURN-PAYLOAD-1234567890".getBytes(StandardCharsets.UTF_8);
        String expectedSha = sha256Hex(payload);
        AtomicInteger hits = new AtomicInteger();

        startServer(exchange -> {
            hits.incrementAndGet();
            try {
                Thread.sleep(50);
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

            for (Future<Path> future : futures) {
                Path result = future.get(15, TimeUnit.SECONDS);
                assertThat(Files.readAllBytes(result)).isEqualTo(payload);
            }
        }

        // First winner downloads once; remaining 7 callers observe valid cache under lock
        assertThat(hits.get()).isEqualTo(1);
        assertNoTempOrLockFiles(targetDir);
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
        assertNoTempOrLockFiles(freshDir);

        // 4. Server serves 0-byte body -> fails empty check
        served.set(new byte[0]);
        assertThatThrownBy(() -> downloader.download(freshDir))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("empty");
        assertThat(Files.exists(freshDir.resolve(SmartTurnModelDownloader.DEFAULT_MODEL_FILENAME)))
                .isFalse();
        assertNoTempOrLockFiles(freshDir);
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
        assertNoTempOrLockFiles(targetDir);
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
        assertNoTempOrLockFiles(targetDir);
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

    private static void assertNoTempOrLockFiles(Path directory) throws IOException {
        if (!Files.exists(directory)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(directory)) {
            List<Path> leftovers = walk.filter(Files::isRegularFile)
                    .filter(p -> {
                        String name = p.getFileName().toString();
                        return name.endsWith(".tmp") || name.endsWith(".lock");
                    })
                    .toList();
            assertThat(leftovers).isEmpty();
        }
    }
}
