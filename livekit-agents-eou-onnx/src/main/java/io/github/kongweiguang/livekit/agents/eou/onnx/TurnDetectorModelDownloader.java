/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eou.onnx;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import okhttp3.Call;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.ResponseBody;

/**
 * OkHttp downloader for LiveKit Turn Detector model files.
 *
 * <p>Downloads {@code onnx/model_q8.onnx}, {@code tokenizer.json}, and {@code languages.json} from
 * a HuggingFace-compatible host into a caller-supplied directory. Writes go to a sibling
 * {@code .tmp} file and are atomically renamed into place after a complete response, existing
 * files are skipped unless {@code force} is enabled, and cancellation aborts the active OkHttp
 * call. The base URL is configurable so mirrors such as {@code https://hf-mirror.com} work
 * identically to the default {@code https://huggingface.co}.
 */
public final class TurnDetectorModelDownloader {
    public static final String DEFAULT_BASE_URL = "https://huggingface.co";
    private static final int COPY_BUFFER_SIZE = 16 * 1024;
    private static final List<String> MODEL_FILES = List.of(
            ModelType.ONNX_RELATIVE_PATH,
            ModelType.TOKENIZER_FILENAME,
            ModelType.LANGUAGES_FILENAME);

    private final HttpUrl baseUrl;
    private final OkHttpClient httpClient;
    private final boolean force;

    private TurnDetectorModelDownloader(
            HttpUrl baseUrl, OkHttpClient httpClient, boolean force) {
        this.baseUrl = baseUrl;
        this.httpClient = httpClient;
        this.force = force;
    }

    /** Creates a downloader using the default HuggingFace host and skip-existing behavior. */
    public static TurnDetectorModelDownloader defaults() {
        return builder().build();
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Returns the conventional cache directory for one model revision. */
    public static Path defaultCacheDirectory(ModelType modelType) {
        Objects.requireNonNull(modelType, "modelType");
        String home = System.getProperty("user.home", ".");
        return Path.of(home, ".cache", "livekit-agents", "turn-detector", modelType.revision());
    }

    /** Downloads with no cancellation token; existing files are skipped unless forced. */
    public Path download(ModelType modelType, Path targetDirectory) throws IOException {
        return download(modelType, targetDirectory, CancellationToken.none());
    }

    /**
     * Downloads all model files into {@code targetDirectory} and returns that directory.
     *
     * <p>Each missing file is fetched independently; on any failure the partial {@code .tmp} file
     * is removed and no final destination file is created or overwritten.
     */
    public Path download(
            ModelType modelType, Path targetDirectory, CancellationToken cancellationToken)
            throws IOException {
        Objects.requireNonNull(modelType, "modelType");
        Objects.requireNonNull(targetDirectory, "targetDirectory");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        cancellationToken.throwIfCancelled();
        Files.createDirectories(targetDirectory);
        for (String relativePath : MODEL_FILES) {
            cancellationToken.throwIfCancelled();
            Path destination = targetDirectory.resolve(relativePath);
            if (!force && Files.isRegularFile(destination)) {
                continue;
            }
            Path parent = destination.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            HttpUrl url = baseUrl.newBuilder()
                    .addPathSegments(ModelType.REPO_ID)
                    .addPathSegment("resolve")
                    .addPathSegment(modelType.revision())
                    .addPathSegments(relativePath)
                    .build();
            downloadFile(url, destination, cancellationToken);
        }
        return targetDirectory;
    }

    /** Convenience for downloading one model revision into {@link #defaultCacheDirectory}. */
    public Path downloadToDefaultCache(ModelType modelType, CancellationToken cancellationToken)
            throws IOException {
        return download(modelType, defaultCacheDirectory(modelType), cancellationToken);
    }

    private void downloadFile(HttpUrl url, Path destination, CancellationToken cancellationToken)
            throws IOException {
        Request request = new Request.Builder().url(url).get().build();
        Call call = httpClient.newCall(request);
        CancellationToken.Registration registration = cancellationToken.onCancel(call::cancel);
        Path temp = destination.resolveSibling(
                destination.getFileName().toString() + ".tmp");
        boolean moved = false;
        try {
            cancellationToken.throwIfCancelled();
            try (Response response = call.execute()) {
                if (!response.isSuccessful()) {
                    throw new ModelDownloadException(
                            response.code(),
                            url.toString(),
                            "Failed to download " + url + ": HTTP " + response.code());
                }
                ResponseBody body = response.body();
                if (body == null) {
                    throw new IOException("Empty response body while downloading " + url);
                }
                try (InputStream input = body.byteStream();
                        OutputStream output = Files.newOutputStream(
                                temp,
                                StandardOpenOption.CREATE,
                                StandardOpenOption.TRUNCATE_EXISTING,
                                StandardOpenOption.WRITE)) {
                    byte[] buffer = new byte[COPY_BUFFER_SIZE];
                    int read;
                    while ((read = input.read(buffer)) != -1) {
                        cancellationToken.throwIfCancelled();
                        output.write(buffer, 0, read);
                    }
                    output.flush();
                }
            }
            cancellationToken.throwIfCancelled();
            moveIntoPlace(temp, destination);
            moved = true;
        } catch (CancellationException failure) {
            call.cancel();
            throw failure;
        } catch (IOException failure) {
            if (cancellationToken.isCancelled()) {
                call.cancel();
                CancellationException cancelled =
                        new CancellationException("Model download cancelled: " + url);
                cancelled.initCause(failure);
                throw cancelled;
            }
            throw failure;
        } finally {
            registration.close();
            if (!moved) {
                try {
                    Files.deleteIfExists(temp);
                } catch (IOException ignored) {
                    // Best-effort cleanup; the primary failure must win.
                }
            }
        }
    }

    /** Uses an atomic rename where supported, with a same-directory replace fallback. */
    private static void moveIntoPlace(Path temp, Path destination) throws IOException {
        try {
            Files.move(
                    temp,
                    destination,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException failure) {
            Files.move(temp, destination, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    /** Fluent configuration for mirrors, custom clients, and forced refreshes. */
    public static final class Builder {
        private String baseUrl = DEFAULT_BASE_URL;
        private OkHttpClient httpClient;
        private boolean force;

        public Builder baseUrl(String baseUrl) {
            this.baseUrl = baseUrl;
            return this;
        }

        public Builder httpClient(OkHttpClient httpClient) {
            this.httpClient = httpClient;
            return this;
        }

        /** When true, existing destination files are re-downloaded and replaced atomically. */
        public Builder force(boolean force) {
            this.force = force;
            return this;
        }

        public TurnDetectorModelDownloader build() {
            String raw = baseUrl == null ? "" : baseUrl.trim();
            while (raw.endsWith("/")) {
                raw = raw.substring(0, raw.length() - 1);
            }
            HttpUrl parsed = raw.isEmpty() ? null : HttpUrl.parse(raw);
            if (parsed == null
                    || (!"http".equalsIgnoreCase(parsed.scheme())
                            && !"https".equalsIgnoreCase(parsed.scheme()))) {
                throw new IllegalArgumentException(
                        "baseUrl must be a valid http(s) URL: " + baseUrl);
            }
            OkHttpClient client = httpClient != null ? httpClient : new OkHttpClient();
            return new TurnDetectorModelDownloader(parsed, client, force);
        }
    }

    /** Signals a non-2xx HTTP response with the URL and status code for diagnostics. */
    public static final class ModelDownloadException extends IOException {
        private static final long serialVersionUID = 1L;

        private final int statusCode;
        private final String url;

        public ModelDownloadException(int statusCode, String url, String message) {
            super(message);
            this.statusCode = statusCode;
            this.url = url;
        }

        public int statusCode() {
            return statusCode;
        }

        public String url() {
            return url;
        }
    }
}
