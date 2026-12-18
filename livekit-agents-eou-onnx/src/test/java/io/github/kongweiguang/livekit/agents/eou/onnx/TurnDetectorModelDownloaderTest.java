/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eou.onnx;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;
import okhttp3.Interceptor;
import okhttp3.OkHttpClient;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(30)
class TurnDetectorModelDownloaderTest {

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
    void downloadsAtomicallySkipsCachedAndForceRefreshesAllModelTypes() throws Exception {
        Map<String, byte[]> responses = new ConcurrentHashMap<>();
        Map<String, AtomicInteger> requests = new ConcurrentHashMap<>();
        String enPrefix = "/livekit/turn-detector/resolve/v1.2.2-en/";
        String intlPrefix = "/livekit/turn-detector/resolve/v0.4.1-intl/";
        responses.put(enPrefix + "onnx/model_q8.onnx", bytes("ONNX-Q8"));
        responses.put(enPrefix + "tokenizer.json", bytes("{\"tokenizer\":1}"));
        responses.put(enPrefix + "languages.json", bytes("{\"en\":{\"threshold\":0.5}}"));
        responses.put(intlPrefix + "onnx/model_q8.onnx", bytes("ONNX-INTL"));
        responses.put(intlPrefix + "tokenizer.json", bytes("{\"tokenizer\":2}"));
        responses.put(intlPrefix + "languages.json", bytes("{\"zh\":{\"threshold\":0.8}}"));
        serveResponses(responses, requests);

        TurnDetectorModelDownloader downloader = TurnDetectorModelDownloader.builder()
                .baseUrl(baseUrl() + "/")
                .build();
        Path target = tempDir.resolve(ModelType.EN.revision());
        assertThat(downloader.download(ModelType.EN, target)).isEqualTo(target);
        assertThat(Files.readString(target.resolve("onnx/model_q8.onnx")))
                .isEqualTo("ONNX-Q8");
        assertThat(Files.readString(target.resolve("tokenizer.json")))
                .isEqualTo("{\"tokenizer\":1}");
        assertThat(Files.readString(target.resolve("languages.json")))
                .isEqualTo("{\"en\":{\"threshold\":0.5}}");
        assertThat(requests)
                .containsOnlyKeys(
                        enPrefix + "onnx/model_q8.onnx",
                        enPrefix + "tokenizer.json",
                        enPrefix + "languages.json");
        assertThat(requests.values()).allSatisfy(count ->
                assertThat(count.get()).isEqualTo(1));
        assertNoTempFiles(target);

        downloader.download(ModelType.EN, target);
        assertThat(requests.values()).allSatisfy(count ->
                assertThat(count.get()).isEqualTo(1));

        responses.put(enPrefix + "onnx/model_q8.onnx", bytes("ONNX-Q8-V2"));
        responses.put(enPrefix + "tokenizer.json", bytes("{\"tokenizer\":10}"));
        responses.put(enPrefix + "languages.json", bytes("{\"en\":{\"threshold\":0.6}}"));
        TurnDetectorModelDownloader forced = TurnDetectorModelDownloader.builder()
                .baseUrl(baseUrl())
                .force(true)
                .build();
        forced.download(ModelType.EN, target);
        assertThat(Files.readString(target.resolve("onnx/model_q8.onnx")))
                .isEqualTo("ONNX-Q8-V2");
        assertThat(requests.values()).allSatisfy(count ->
                assertThat(count.get()).isEqualTo(2));
        assertNoTempFiles(target);

        Path intlTarget = tempDir.resolve("intl");
        downloader.download(ModelType.MULTILINGUAL, intlTarget, CancellationToken.none());
        assertThat(Files.readString(intlTarget.resolve("onnx/model_q8.onnx")))
                .isEqualTo("ONNX-INTL");
        assertThat(Files.readString(intlTarget.resolve("languages.json")))
                .isEqualTo("{\"zh\":{\"threshold\":0.8}}");
        assertThat(requests.get(intlPrefix + "tokenizer.json").get()).isEqualTo(1);
    }

    @Test
    void httpErrorsThrowModelDownloadExceptionAndCleanTempFiles() throws Exception {
        Map<String, byte[]> responses = new ConcurrentHashMap<>();
        Map<String, AtomicInteger> requests = new ConcurrentHashMap<>();
        String prefix = "/livekit/turn-detector/resolve/v1.2.2-en/";
        responses.put(prefix + "onnx/model_q8.onnx", bytes("ONNX"));
        // tokenizer.json intentionally missing -> 404
        responses.put(prefix + "languages.json", bytes("{\"en\":{\"threshold\":0.5}}"));
        serveResponses(responses, requests);

        TurnDetectorModelDownloader downloader = TurnDetectorModelDownloader.builder()
                .baseUrl(baseUrl())
                .build();
        Path target = tempDir.resolve("failed");
        assertThatThrownBy(() -> downloader.download(ModelType.EN, target))
                .isInstanceOf(TurnDetectorModelDownloader.ModelDownloadException.class)
                .hasMessageContaining("HTTP 404")
                .satisfies(failure -> {
                    TurnDetectorModelDownloader.ModelDownloadException exception =
                            (TurnDetectorModelDownloader.ModelDownloadException) failure;
                    assertThat(exception.statusCode()).isEqualTo(404);
                    assertThat(exception.url()).endsWith(prefix + "tokenizer.json");
                });
        assertThat(Files.isRegularFile(target.resolve("onnx/model_q8.onnx"))).isTrue();
        assertThat(Files.exists(target.resolve("tokenizer.json"))).isFalse();
        assertThat(Files.exists(target.resolve("languages.json"))).isFalse();
        assertNoTempFiles(target);
    }

    @Test
    void downloadAndLoadResolvesRevisionDirectoryAndReportsInvalidModel() throws Exception {
        Map<String, byte[]> responses = new ConcurrentHashMap<>();
        Map<String, AtomicInteger> requests = new ConcurrentHashMap<>();
        String prefix = "/livekit/turn-detector/resolve/v1.2.2-en/";
        responses.put(prefix + "onnx/model_q8.onnx", bytes("not-a-valid-onnx-model"));
        responses.put(
                prefix + "tokenizer.json",
                TokenizerTestFixtures.tinyTokenizerJson(false).getBytes(StandardCharsets.UTF_8));
        responses.put(prefix + "languages.json", bytes("{\"en\":{\"threshold\":0.5}}"));
        serveResponses(responses, requests);

        TurnDetectorModelDownloader downloader = TurnDetectorModelDownloader.builder()
                .baseUrl(baseUrl())
                .build();
        Path cacheRoot = tempDir.resolve("cache-root");
        assertThatThrownBy(() -> OnnxTurnDetector.downloadAndLoad(
                        ModelType.EN, cacheRoot, downloader, CancellationToken.none()))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Failed to load turn detector ONNX model");
        Path revisionDirectory = cacheRoot.resolve(ModelType.EN.revision());
        assertThat(Files.isRegularFile(revisionDirectory.resolve("onnx/model_q8.onnx"))).isTrue();
        assertThat(Files.isRegularFile(revisionDirectory.resolve("tokenizer.json"))).isTrue();
        assertThat(Files.isRegularFile(revisionDirectory.resolve("languages.json"))).isTrue();
        assertThat(requests.keySet()).containsExactlyInAnyOrder(
                prefix + "onnx/model_q8.onnx",
                prefix + "tokenizer.json",
                prefix + "languages.json");
    }

    @Test
    void cancellationAbortsInFlightCallAndPreCancelledTokensSkipRequests() throws Exception {
        CountDownLatch requestStarted = new CountDownLatch(1);
        CountDownLatch releaseResponse = new CountDownLatch(1);
        AtomicInteger requestCount = new AtomicInteger();
        server = HttpServer.create(
                new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        serverExecutor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(serverExecutor);
        server.createContext("/", exchange -> {
            requestCount.incrementAndGet();
            requestStarted.countDown();
            try {
                releaseResponse.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
            try {
                byte[] payload = bytes("late");
                exchange.sendResponseHeaders(200, payload.length);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(payload);
                }
            } catch (IOException ignored) {
                // Client cancellation closes the socket before the handler responds.
            } finally {
                exchange.close();
            }
        });
        server.start();

        TurnDetectorModelDownloader downloader = TurnDetectorModelDownloader.builder()
                .baseUrl(baseUrl())
                .build();
        Path target = tempDir.resolve("cancelled");
        CancellationToken.Source source = CancellationToken.source();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch finished = new CountDownLatch(1);
        Thread worker = Thread.ofVirtual().name("downloader-cancel-test").start(() -> {
            try {
                downloader.download(ModelType.EN, target, source.token());
            } catch (Throwable thrown) {
                failure.set(thrown);
            } finally {
                finished.countDown();
            }
        });
        assertThat(requestStarted.await(5, TimeUnit.SECONDS)).isTrue();
        source.cancel();
        releaseResponse.countDown();
        assertThat(finished.await(5, TimeUnit.SECONDS)).isTrue();
        worker.join(2000);
        assertThat(worker.isAlive()).isFalse();
        assertThat(failure.get()).isInstanceOf(java.util.concurrent.CancellationException.class);
        assertNoTempFiles(target);

        CancellationToken.Source preCancelled = CancellationToken.source();
        preCancelled.cancel();
        int before = requestCount.get();
        assertThatThrownBy(() -> downloader.download(
                        ModelType.EN, tempDir.resolve("never"), preCancelled.token()))
                .isInstanceOf(java.util.concurrent.CancellationException.class);
        assertThat(requestCount.get()).isEqualTo(before);
        assertThat(Files.exists(tempDir.resolve("never"))).isFalse();
    }

    @Test
    void supportsCustomOkHttpClientAndValidatesBaseUrl() throws Exception {
        Map<String, byte[]> responses = new ConcurrentHashMap<>();
        Map<String, AtomicInteger> requests = new ConcurrentHashMap<>();
        String prefix = "/livekit/turn-detector/resolve/v1.2.2-en/";
        responses.put(prefix + "onnx/model_q8.onnx", bytes("ONNX"));
        responses.put(prefix + "tokenizer.json", bytes("TOK"));
        responses.put(prefix + "languages.json", bytes("LANG"));
        AtomicReference<String> headerValue = new AtomicReference<>();
        server = HttpServer.create(
                new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        serverExecutor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(serverExecutor);
        server.createContext("/", exchange -> {
            requests.computeIfAbsent(
                    exchange.getRequestURI().getPath(), ignored -> new AtomicInteger())
                    .incrementAndGet();
            String header = exchange.getRequestHeaders().getFirst("X-Test-Client");
            if (header != null) {
                headerValue.set(header);
            }
            byte[] payload = responses.get(exchange.getRequestURI().getPath());
            if (payload == null) {
                exchange.sendResponseHeaders(404, -1);
                exchange.close();
                return;
            }
            exchange.sendResponseHeaders(200, payload.length);
            try (OutputStream output = exchange.getResponseBody()) {
                output.write(payload);
            }
            exchange.close();
        });
        server.start();

        Interceptor interceptor = chain -> chain.proceed(chain.request()
                .newBuilder()
                .header("X-Test-Client", "custom")
                .build());
        OkHttpClient customClient = new OkHttpClient.Builder()
                .addInterceptor(interceptor)
                .build();
        TurnDetectorModelDownloader downloader = TurnDetectorModelDownloader.builder()
                .baseUrl(baseUrl())
                .httpClient(customClient)
                .build();
        Path target = tempDir.resolve("custom");
        downloader.download(ModelType.EN, target);
        assertThat(Files.readString(target.resolve("tokenizer.json"))).isEqualTo("TOK");
        assertThat(headerValue.get()).isEqualTo("custom");
        assertThat(requests.keySet()).containsAll(Set.of(
                prefix + "onnx/model_q8.onnx",
                prefix + "tokenizer.json",
                prefix + "languages.json"));

        assertThatThrownBy(() -> TurnDetectorModelDownloader.builder().baseUrl(null).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TurnDetectorModelDownloader.builder()
                        .baseUrl("not-a-url")
                        .build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(TurnDetectorModelDownloader.defaultCacheDirectory(ModelType.MULTILINGUAL)
                        .toString()
                        .replace('\\', '/'))
                .endsWith("livekit-agents/turn-detector/v0.4.1-intl");
    }

    private void serveResponses(
            Map<String, byte[]> responses,
            Map<String, AtomicInteger> requests) throws IOException {
        server = HttpServer.create(
                new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        serverExecutor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(serverExecutor);
        server.createContext("/", new HttpHandler() {
            @Override
            public void handle(HttpExchange exchange) throws IOException {
                String path = exchange.getRequestURI().getPath();
                requests.computeIfAbsent(path, ignored -> new AtomicInteger())
                        .incrementAndGet();
                byte[] payload = responses.get(path);
                if (payload == null) {
                    exchange.sendResponseHeaders(404, -1);
                    exchange.close();
                    return;
                }
                exchange.getResponseHeaders().add("Content-Type", "application/octet-stream");
                exchange.sendResponseHeaders(200, payload.length);
                try (OutputStream output = exchange.getResponseBody()) {
                    output.write(payload);
                }
                exchange.close();
            }
        });
        server.start();
    }

    private String baseUrl() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static void assertNoTempFiles(Path directory) throws IOException {
        if (!Files.exists(directory)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(directory)) {
            List<Path> tempFiles = paths
                    .filter(Files::isRegularFile)
                    .filter(path -> path.getFileName().toString().endsWith(".tmp"))
                    .toList();
            assertThat(tempFiles).isEmpty();
        }
    }
}
