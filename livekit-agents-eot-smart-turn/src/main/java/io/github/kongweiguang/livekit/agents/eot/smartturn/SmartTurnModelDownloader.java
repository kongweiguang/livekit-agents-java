/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eot.smartturn;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import okhttp3.Call;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.ResponseBody;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Concurrency-safe, integrity-verifying OkHttp downloader for {@code pipecat-ai/smart-turn-v3}.
 *
 * <p>Addresses concurrent download races and corrupted cache persistence:
 * <ul>
 *   <li>Serializes concurrent writers targeting the same canonical model path with both an
 *       in-process {@link ReentrantLock} and a best-effort OS-level {@link FileLock}.
 *   <li>Streams payloads into a unique sibling temporary file ({@code .<name>.<uuid>.tmp}) and
 *       publishes via {@link StandardCopyOption#ATOMIC_MOVE} (with replace fallback).
 *   <li>Rejects zero-byte files and validates optional SHA-256 checksums for both cached and
 *       freshly downloaded artifacts, automatically re-downloading corrupted cached files.
 * </ul>
 */
public final class SmartTurnModelDownloader {
    private static final Logger LOGGER = LoggerFactory.getLogger(SmartTurnModelDownloader.class);

    public static final String DEFAULT_BASE_URL = "https://huggingface.co";
    public static final String DEFAULT_REPO_ID = "pipecat-ai/smart-turn-v3";
    public static final String DEFAULT_REVISION = "main";
    public static final String DEFAULT_MODEL_FILENAME = SmartTurnOptions.DEFAULT_MODEL_FILENAME;

    private static final int COPY_BUFFER_SIZE = 16 * 1024;
    private static final ConcurrentHashMap<Path, ReentrantLock> PATH_LOCKS =
            new ConcurrentHashMap<>();

    private final HttpUrl modelUrl;
    private final String modelFilename;
    private final OkHttpClient httpClient;
    private final boolean force;
    private final String expectedSha256;

    private SmartTurnModelDownloader(
            HttpUrl modelUrl,
            String modelFilename,
            OkHttpClient httpClient,
            boolean force,
            String expectedSha256) {
        this.modelUrl = modelUrl;
        this.modelFilename = modelFilename;
        this.httpClient = httpClient;
        this.force = force;
        this.expectedSha256 = expectedSha256;
    }

    /** Creates a downloader targeting the official HuggingFace Smart Turn v3.2 CPU ONNX artifact. */
    public static SmartTurnModelDownloader defaults() {
        return builder().build();
    }

    /** Returns a builder for mirrors, custom HTTP clients, forced refresh, and SHA-256 checks. */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns the default user-home cache directory for Smart Turn v3 models. */
    public static Path defaultCacheDirectory() {
        String home = System.getProperty("user.home", ".");
        return Path.of(home, ".cache", "livekit-agents", "smart-turn", DEFAULT_REVISION);
    }

    /** Returns the resolved download URL configured on this downloader. */
    public String modelUrl() {
        return modelUrl.toString();
    }

    /** Downloads into {@code targetDirectory} with no cancellation token and returns the ONNX file path. */
    public Path download(Path targetDirectory) throws IOException {
        return download(targetDirectory, CancellationToken.none());
    }

    /**
     * Ensures the model exists and is valid inside {@code targetDirectory}, returning the ONNX
     * file path.
     */
    public Path download(Path targetDirectory, CancellationToken cancellationToken)
            throws IOException {
        Objects.requireNonNull(targetDirectory, "targetDirectory");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        Path destination = targetDirectory.resolve(modelFilename);
        return downloadToFile(destination, cancellationToken);
    }

    /** Downloads into the default user cache directory and returns the ONNX file path. */
    public Path downloadToDefaultCache(CancellationToken cancellationToken) throws IOException {
        return download(defaultCacheDirectory(), cancellationToken);
    }

    /**
     * Downloads or validates the model at an explicit {@code destinationFile} path.
     *
     * <p>Concurrent calls targeting the same canonical path serialize on an in-process lock and a
     * sibling OS file lock, write to a unique temporary file, verify non-empty length and optional
     * SHA-256 digest, and atomically replace {@code destinationFile}.
     */
    public Path downloadToFile(Path destinationFile, CancellationToken cancellationToken)
            throws IOException {
        Objects.requireNonNull(destinationFile, "destinationFile");
        Objects.requireNonNull(cancellationToken, "cancellationToken");
        cancellationToken.throwIfCancelled();

        Path canonical = destinationFile.toAbsolutePath().normalize();
        Path parent = canonical.getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }

        ReentrantLock pathLock = PATH_LOCKS.computeIfAbsent(canonical, ignored -> new ReentrantLock());
        try {
            pathLock.lockInterruptibly();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            CancellationException cancelled =
                    new CancellationException("Interrupted while waiting for model download lock");
            cancelled.initCause(interrupted);
            throw cancelled;
        }

        try {
            cancellationToken.throwIfCancelled();
            return downloadWithFileLock(canonical, cancellationToken);
        } finally {
            pathLock.unlock();
        }
    }

    private Path downloadWithFileLock(Path destination, CancellationToken cancellationToken)
            throws IOException {
        Path lockFile = destination.resolveSibling(
                "." + destination.getFileName().toString() + ".lock");
        FileChannel lockChannel = null;
        FileLock fileLock = null;
        try {
            try {
                lockChannel = FileChannel.open(
                        lockFile,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.WRITE);
                fileLock = lockChannel.lock();
            } catch (OverlappingFileLockException | UnsupportedOperationException | IOException lockFailure) {
                // In-process serialization is already guaranteed by PATH_LOCKS; fall back safely
                // when the underlying filesystem or lock aliasing forbids OS file locks.
                LOGGER.debug("Proceeding without OS file lock for {}: {}", destination, lockFailure.toString());
                if (lockChannel != null) {
                    try {
                        lockChannel.close();
                    } catch (IOException ignored) {
                        // Best-effort cleanup.
                    }
                    lockChannel = null;
                }
            }

            cancellationToken.throwIfCancelled();
            if (!force && isValidCachedModel(destination)) {
                return destination;
            }
            fetchAndInstall(destination, cancellationToken);
            return destination;
        } finally {
            if (fileLock != null) {
                try {
                    fileLock.release();
                } catch (IOException ignored) {
                    // Best-effort release.
                }
            }
            if (lockChannel != null) {
                try {
                    lockChannel.close();
                } catch (IOException ignored) {
                    // Best-effort close.
                }
                try {
                    Files.deleteIfExists(lockFile);
                } catch (IOException ignored) {
                    // Another process may still hold the lock file.
                }
            }
        }
    }

    private boolean isValidCachedModel(Path destination) throws IOException {
        if (!Files.isRegularFile(destination)) {
            return false;
        }
        long size = Files.size(destination);
        if (size <= 0L) {
            LOGGER.warn("Cached Smart Turn model is empty ({}); re-downloading", destination);
            return false;
        }
        if (expectedSha256 != null) {
            String actual = computeSha256(destination);
            if (!expectedSha256.equals(actual)) {
                LOGGER.warn(
                        "Cached Smart Turn model checksum mismatch at {} (expected={}, actual={}); re-downloading",
                        destination,
                        expectedSha256,
                        actual);
                return false;
            }
        }
        return true;
    }

    private void fetchAndInstall(Path destination, CancellationToken cancellationToken)
            throws IOException {
        Request request = new Request.Builder().url(modelUrl).get().build();
        Call call = httpClient.newCall(request);
        CancellationToken.Registration registration = cancellationToken.onCancel(call::cancel);
        Path temp = destination.resolveSibling(
                "." + destination.getFileName().toString() + "." + UUID.randomUUID() + ".tmp");
        boolean moved = false;
        try {
            cancellationToken.throwIfCancelled();
            long bytesWritten = 0L;
            MessageDigest digest = newSha256Digest();
            try (Response response = call.execute()) {
                if (!response.isSuccessful()) {
                    throw new ModelDownloadException(
                            response.code(),
                            modelUrl.toString(),
                            "Failed to download " + modelUrl + ": HTTP " + response.code());
                }
                ResponseBody body = response.body();
                if (body == null) {
                    throw new IOException("Empty response body while downloading " + modelUrl);
                }
                try (InputStream input = body.byteStream();
                        OutputStream output = Files.newOutputStream(
                                temp,
                                StandardOpenOption.CREATE_NEW,
                                StandardOpenOption.WRITE)) {
                    byte[] buffer = new byte[COPY_BUFFER_SIZE];
                    int read;
                    while ((read = input.read(buffer)) != -1) {
                        cancellationToken.throwIfCancelled();
                        if (read > 0) {
                            output.write(buffer, 0, read);
                            digest.update(buffer, 0, read);
                            bytesWritten += read;
                        }
                    }
                    output.flush();
                }
            }
            cancellationToken.throwIfCancelled();
            if (bytesWritten <= 0L) {
                throw new IOException(
                        "Downloaded Smart Turn model is empty (0 bytes) from " + modelUrl);
            }
            String actualSha256 = HexFormat.of().formatHex(digest.digest());
            if (expectedSha256 != null && !expectedSha256.equals(actualSha256)) {
                throw new IOException(
                        "SHA-256 mismatch for Smart Turn model downloaded from "
                                + modelUrl
                                + ": expected="
                                + expectedSha256
                                + ", actual="
                                + actualSha256);
            }
            moveIntoPlace(temp, destination);
            moved = true;
        } catch (CancellationException failure) {
            call.cancel();
            throw failure;
        } catch (IOException failure) {
            if (cancellationToken.isCancelled()) {
                call.cancel();
                CancellationException cancelled =
                        new CancellationException("Model download cancelled: " + modelUrl);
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
                    // Best-effort cleanup so the primary exception propagates.
                }
            }
        }
    }

    /** Computes lowercase hex SHA-256 of an existing file. */
    static String computeSha256(Path file) throws IOException {
        MessageDigest digest = newSha256Digest();
        byte[] buffer = new byte[COPY_BUFFER_SIZE];
        try (InputStream input = Files.newInputStream(file)) {
            int read;
            while ((read = input.read(buffer)) != -1) {
                if (read > 0) {
                    digest.update(buffer, 0, read);
                }
            }
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static MessageDigest newSha256Digest() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException unreachable) {
            throw new IllegalStateException("JVM is missing SHA-256 MessageDigest", unreachable);
        }
    }

    private static void moveIntoPlace(Path temp, Path destination) throws IOException {
        try {
            Files.move(
                    temp,
                    destination,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException unsupported) {
            Files.move(temp, destination, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    /** Fluent configuration for mirrors, custom clients, forced refresh, and SHA-256 checks. */
    public static final class Builder {
        private String baseUrl = DEFAULT_BASE_URL;
        private String repoId = DEFAULT_REPO_ID;
        private String revision = DEFAULT_REVISION;
        private String modelFilename = DEFAULT_MODEL_FILENAME;
        private OkHttpClient httpClient;
        private boolean force;
        private String expectedSha256;

        private Builder() {
        }

        public Builder baseUrl(String baseUrl) {
            this.baseUrl = baseUrl;
            return this;
        }

        public Builder repoId(String repoId) {
            this.repoId = repoId;
            return this;
        }

        public Builder revision(String revision) {
            this.revision = revision;
            return this;
        }

        public Builder modelFilename(String modelFilename) {
            this.modelFilename = modelFilename;
            return this;
        }

        public Builder httpClient(OkHttpClient httpClient) {
            this.httpClient = httpClient;
            return this;
        }

        public Builder force(boolean force) {
            this.force = force;
            return this;
        }

        public Builder expectedSha256(String expectedSha256) {
            this.expectedSha256 = expectedSha256;
            return this;
        }

        public SmartTurnModelDownloader build() {
            String rawBase = baseUrl == null ? "" : baseUrl.trim();
            while (rawBase.endsWith("/")) {
                rawBase = rawBase.substring(0, rawBase.length() - 1);
            }
            HttpUrl parsedBase = rawBase.isEmpty() ? null : HttpUrl.parse(rawBase);
            if (parsedBase == null
                    || (!"http".equalsIgnoreCase(parsedBase.scheme())
                            && !"https".equalsIgnoreCase(parsedBase.scheme()))) {
                throw new IllegalArgumentException(
                        "baseUrl must be a valid http(s) URL: " + baseUrl);
            }
            String cleanRepo = requireNonBlank(repoId, "repoId");
            String cleanRevision = requireNonBlank(revision, "revision");
            String cleanFilename = requireNonBlank(modelFilename, "modelFilename");
            if (cleanFilename.contains("/") || cleanFilename.contains("\\")) {
                throw new IllegalArgumentException(
                        "modelFilename must be a single file name: " + modelFilename);
            }
            String normalizedSha = SmartTurnOptions.normalizeSha256(expectedSha256);

            HttpUrl resolvedUrl = parsedBase.newBuilder()
                    .addPathSegments(cleanRepo)
                    .addPathSegment("resolve")
                    .addPathSegment(cleanRevision)
                    .addPathSegment(cleanFilename)
                    .build();
            OkHttpClient client = httpClient != null ? httpClient : new OkHttpClient();
            return new SmartTurnModelDownloader(
                    resolvedUrl, cleanFilename, client, force, normalizedSha);
        }

        private static String requireNonBlank(String value, String name) {
            if (value == null || value.trim().isEmpty()) {
                throw new IllegalArgumentException(name + " must not be blank");
            }
            return value.trim();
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
