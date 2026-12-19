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
import java.nio.charset.StandardCharsets;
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
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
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
 *   <li>Serializes concurrent writers targeting the same canonical model path with a
 *       reference-counted in-process {@link ReentrantLock} and a best-effort OS-level
 *       {@link FileLock}. Both locks are acquired cooperatively with {@link CancellationToken}
 *       checks so cancelled callers stop waiting promptly.
 *   <li>Retains the sibling {@code .<name>.lock} file on disk after release so cross-process
 *       exclusion remains bound to a stable inode on POSIX and Windows filesystems.
 *   <li>Streams payloads into a unique sibling temporary file ({@code .<name>.<uuid>.tmp}) and
 *       publishes via {@link StandardCopyOption#ATOMIC_MOVE} (with replace fallback).
 *   <li>Pins the verified official artifact size ({@value #DEFAULT_EXPECTED_SIZE} bytes) and
 *       SHA-256 digest ({@value #DEFAULT_SHA256}) whenever targeting the official descriptor
 *       ({@value #DEFAULT_REPO_ID} / {@value #DEFAULT_REVISION} /
 *       {@value #DEFAULT_MODEL_FILENAME}) unless explicitly overridden. Both cached and freshly
 *       downloaded artifacts are verified; corrupted cached files are automatically re-downloaded.
 * </ul>
 */
public final class SmartTurnModelDownloader {
    private static final Logger LOGGER = LoggerFactory.getLogger(SmartTurnModelDownloader.class);

    public static final String DEFAULT_BASE_URL = "https://huggingface.co";
    public static final String DEFAULT_REPO_ID = "pipecat-ai/smart-turn-v3";
    public static final String DEFAULT_REVISION = "main";
    public static final String DEFAULT_MODEL_FILENAME = SmartTurnOptions.DEFAULT_MODEL_FILENAME;
    public static final long DEFAULT_EXPECTED_SIZE = 8_679_182L;
    public static final String DEFAULT_SHA256 =
            "2bb026316b14a660486a75b1733cd3fbab8c2fd0314dc9af7be49f8cca967e4f";

    private static final int COPY_BUFFER_SIZE = 16 * 1024;
    private static final long LOCK_POLL_MILLIS = 10L;
    private static final ConcurrentHashMap<Path, LockEntry> PATH_LOCKS =
            new ConcurrentHashMap<>();

    private final String baseUrl;
    private final String repoId;
    private final String revision;
    private final HttpUrl modelUrl;
    private final String modelFilename;
    private final OkHttpClient httpClient;
    private final boolean force;
    private final String expectedSha256;
    private final long expectedSize;
    private final boolean expectedSha256Explicit;
    private final boolean expectedSizeExplicit;

    private static final class LockEntry {
        final ReentrantLock lock = new ReentrantLock();
        int refs;
    }

    private SmartTurnModelDownloader(
            String baseUrl,
            String repoId,
            String revision,
            HttpUrl modelUrl,
            String modelFilename,
            OkHttpClient httpClient,
            boolean force,
            String expectedSha256,
            long expectedSize,
            boolean expectedSha256Explicit,
            boolean expectedSizeExplicit) {
        this.baseUrl = baseUrl;
        this.repoId = repoId;
        this.revision = revision;
        this.modelUrl = modelUrl;
        this.modelFilename = modelFilename;
        this.httpClient = httpClient;
        this.force = force;
        this.expectedSha256 = expectedSha256;
        this.expectedSize = expectedSize;
        this.expectedSha256Explicit = expectedSha256Explicit;
        this.expectedSizeExplicit = expectedSizeExplicit;
    }

    /** Creates a downloader targeting the official HuggingFace Smart Turn v3.2 CPU ONNX artifact. */
    public static SmartTurnModelDownloader defaults() {
        return builder().build();
    }

    /** Returns a builder for mirrors, custom HTTP clients, forced refresh, and integrity checks. */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns the default user-home cache directory for the official Smart Turn v3 model. */
    public static Path defaultCacheDirectory() {
        String home = System.getProperty("user.home", ".");
        return Path.of(home, ".cache", "livekit-agents", "smart-turn", DEFAULT_REVISION);
    }

    /**
     * Returns the default cache directory for the given {@code repoId} and {@code revision}.
     *
     * <p>Official defaults ({@value #DEFAULT_REPO_ID} at {@value #DEFAULT_REVISION}) reuse {@link
     * #defaultCacheDirectory()} to stay compatible with existing caches. Custom repositories or
     * revisions are isolated under sanitized path segments with a short SHA-256 suffix so distinct
     * inputs (such as {@code feature/a} vs {@code feature_a}) cannot collide or escape the cache
     * root.
     */
    public static Path cacheDirectoryFor(String repoId, String revision) {
        String cleanRepo = Builder.requireNonBlank(repoId, "repoId");
        String cleanRevision = Builder.requireNonBlank(revision, "revision");
        Path base = defaultCacheDirectory();
        if (DEFAULT_REPO_ID.equals(cleanRepo) && DEFAULT_REVISION.equals(cleanRevision)) {
            return base;
        }
        Path cacheRoot = base.getParent() != null ? base.getParent() : base;
        return cacheRoot
                .resolve("custom")
                .resolve(safePathSegment(cleanRepo))
                .resolve(safePathSegment(cleanRevision));
    }

    /** Returns the resolved download URL configured on this downloader. */
    public String modelUrl() {
        return modelUrl.toString();
    }

    /** Returns the enforced lowercase SHA-256 digest, or {@code null} if explicitly disabled or custom. */
    public String expectedSha256() {
        return expectedSha256;
    }

    /** Returns the enforced exact byte size, or {@code -1} when only non-empty size is required. */
    public long expectedSize() {
        return expectedSize;
    }

    /** Returns a builder pre-populated with this downloader's settings for controlled overrides. */
    public Builder toBuilder() {
        Builder copy = new Builder()
                .baseUrl(baseUrl)
                .repoId(repoId)
                .revision(revision)
                .modelFilename(modelFilename)
                .httpClient(httpClient)
                .force(force);
        if (expectedSha256Explicit) {
            copy.expectedSha256(expectedSha256);
        }
        if (expectedSizeExplicit) {
            copy.expectedSize(expectedSize);
        }
        return copy;
    }

    /** Package-private test seam asserting reference-counted lock entries are released cleanly. */
    static int activeLockEntryCount() {
        return PATH_LOCKS.size();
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

    /**
     * Downloads into the cache directory derived from this downloader's repository and revision
     * ({@link #cacheDirectoryFor(String, String)}) and returns the ONNX file path.
     */
    public Path downloadToDefaultCache(CancellationToken cancellationToken) throws IOException {
        return download(cacheDirectoryFor(repoId, revision), cancellationToken);
    }

    /**
     * Downloads or validates the model at an explicit {@code destinationFile} path.
     *
     * <p>Concurrent calls targeting the same canonical path serialize on a reference-counted
     * in-process lock and a persistent sibling OS file lock ({@code .<name>.lock}). Lock waits
     * poll cooperatively against {@code cancellationToken}, write to a unique temporary file,
     * verify exact size/SHA-256 when configured (defaulting to the official descriptor), and
     * atomically replace {@code destinationFile}.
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

        LockEntry entry = acquireLockEntry(canonical);
        boolean locked = false;
        try {
            lockCooperatively(entry.lock, cancellationToken);
            locked = true;
            cancellationToken.throwIfCancelled();
            return downloadWithFileLock(canonical, cancellationToken);
        } finally {
            if (locked) {
                entry.lock.unlock();
            }
            releaseLockEntry(canonical, entry);
        }
    }

    private static LockEntry acquireLockEntry(Path canonical) {
        return PATH_LOCKS.compute(canonical, (key, existing) -> {
            LockEntry entry = existing != null ? existing : new LockEntry();
            entry.refs++;
            return entry;
        });
    }

    private static void releaseLockEntry(Path canonical, LockEntry entry) {
        PATH_LOCKS.computeIfPresent(canonical, (key, existing) -> {
            if (existing != entry) {
                return existing;
            }
            entry.refs--;
            return entry.refs <= 0 ? null : existing;
        });
    }

    private static void lockCooperatively(
            ReentrantLock lock, CancellationToken cancellationToken) {
        while (true) {
            cancellationToken.throwIfCancelled();
            try {
                if (lock.tryLock(LOCK_POLL_MILLIS, TimeUnit.MILLISECONDS)) {
                    return;
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                CancellationException cancelled =
                        new CancellationException("Interrupted while waiting for model download lock");
                cancelled.initCause(interrupted);
                throw cancelled;
            }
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
                fileLock = tryLockFileCooperatively(lockChannel, cancellationToken);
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
                // Intentionally retain the .lock file so cross-process exclusion stays bound to a
                // stable inode across concurrent openers on POSIX and Windows filesystems.
            }
        }
    }

    private static FileLock tryLockFileCooperatively(
            FileChannel channel, CancellationToken cancellationToken) throws IOException {
        CountDownLatch cancelledLatch = new CountDownLatch(1);
        CancellationToken.Registration registration =
                cancellationToken.onCancel(cancelledLatch::countDown);
        try {
            while (true) {
                cancellationToken.throwIfCancelled();
                FileLock acquired = channel.tryLock();
                if (acquired != null) {
                    return acquired;
                }
                try {
                    cancelledLatch.await(LOCK_POLL_MILLIS, TimeUnit.MILLISECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    CancellationException cancelled = new CancellationException(
                            "Interrupted while waiting for OS model file lock");
                    cancelled.initCause(interrupted);
                    throw cancelled;
                }
            }
        } finally {
            registration.close();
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
        if (expectedSize > 0L && size != expectedSize) {
            LOGGER.warn(
                    "Cached Smart Turn model size mismatch at {} (expected={}, actual={}); re-downloading",
                    destination,
                    expectedSize,
                    size);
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
            if (expectedSize > 0L && bytesWritten != expectedSize) {
                throw new IOException(
                        "Size mismatch for Smart Turn model downloaded from "
                                + modelUrl
                                + ": expected="
                                + expectedSize
                                + ", actual="
                                + bytesWritten);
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

    private static String safePathSegment(String raw) {
        String sanitized = raw.replaceAll("[^A-Za-z0-9._-]", "_");
        while (sanitized.startsWith(".")) {
            sanitized = "_" + sanitized.substring(1);
        }
        if (sanitized.isEmpty()) {
            sanitized = "id";
        }
        if (sanitized.length() > 64) {
            sanitized = sanitized.substring(0, 64);
        }
        byte[] digest = newSha256Digest().digest(raw.getBytes(StandardCharsets.UTF_8));
        String hash = HexFormat.of().formatHex(digest).substring(0, 12);
        return sanitized + "-" + hash;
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

    /** Fluent configuration for mirrors, custom clients, forced refresh, and integrity checks. */
    public static final class Builder {
        private String baseUrl = DEFAULT_BASE_URL;
        private String repoId = DEFAULT_REPO_ID;
        private String revision = DEFAULT_REVISION;
        private String modelFilename = DEFAULT_MODEL_FILENAME;
        private OkHttpClient httpClient;
        private boolean force;
        private String expectedSha256;
        private boolean expectedSha256Explicit;
        private long expectedSize = -1L;
        private boolean expectedSizeExplicit;

        private Builder() {
        }

        /** Sets the mirror or HuggingFace origin base URL (must be http or https). */
        public Builder baseUrl(String baseUrl) {
            this.baseUrl = baseUrl;
            return this;
        }

        /**
         * Sets the repository identifier. Changing {@code repoId}, {@code revision}, or
         * {@code modelFilename} away from the official descriptor disables automatic pinning of
         * {@link #DEFAULT_SHA256} and {@link #DEFAULT_EXPECTED_SIZE}; callers should supply
         * explicit integrity metadata for custom artifacts.
         */
        public Builder repoId(String repoId) {
            this.repoId = repoId;
            return this;
        }

        /**
         * Sets the repository revision segment used in the download URL. {@link
         * #downloadToDefaultCache(CancellationToken)} isolates custom revisions via {@link
         * #cacheDirectoryFor(String, String)} so identical filenames never collide with {@value
         * #DEFAULT_REVISION}.
         */
        public Builder revision(String revision) {
            this.revision = revision;
            return this;
        }

        /** Sets the single-segment artifact filename placed inside the target cache directory. */
        public Builder modelFilename(String modelFilename) {
            this.modelFilename = modelFilename;
            return this;
        }

        /** Supplies a custom OkHttp client for proxies, timeouts, or test interceptors. */
        public Builder httpClient(OkHttpClient httpClient) {
            this.httpClient = httpClient;
            return this;
        }

        /** When {@code true}, bypasses valid cached files and re-downloads unconditionally. */
        public Builder force(boolean force) {
            this.force = force;
            return this;
        }

        /**
         * Overrides the expected SHA-256 hex digest. Passing {@code null} or blank explicitly opts
         * out of checksum pinning (for example, in custom mirror tests).
         */
        public Builder expectedSha256(String expectedSha256) {
            this.expectedSha256 = expectedSha256;
            this.expectedSha256Explicit = true;
            return this;
        }

        /**
         * Sets the exact expected artifact byte length; must be positive when provided.
         * Automatically pinned to {@value #DEFAULT_EXPECTED_SIZE} bytes for the official artifact.
         */
        public Builder expectedSize(long expectedSize) {
            if (expectedSize <= 0L) {
                throw new IllegalArgumentException(
                        "expectedSize must be positive: " + expectedSize);
            }
            this.expectedSize = expectedSize;
            this.expectedSizeExplicit = true;
            return this;
        }

        /** Builds an immutable, integrity-enforcing {@link SmartTurnModelDownloader}. */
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

            boolean isOfficialDescriptor =
                    DEFAULT_REPO_ID.equals(cleanRepo)
                            && DEFAULT_REVISION.equals(cleanRevision)
                            && DEFAULT_MODEL_FILENAME.equals(cleanFilename);
            String effectiveSha256;
            long effectiveSize;
            if (expectedSha256Explicit) {
                effectiveSha256 = SmartTurnOptions.normalizeSha256(expectedSha256);
                effectiveSize = expectedSizeExplicit
                        ? expectedSize
                        : (DEFAULT_SHA256.equals(effectiveSha256) ? DEFAULT_EXPECTED_SIZE : -1L);
            } else if (isOfficialDescriptor) {
                effectiveSha256 = DEFAULT_SHA256;
                effectiveSize = expectedSizeExplicit ? expectedSize : DEFAULT_EXPECTED_SIZE;
            } else {
                effectiveSha256 = null;
                effectiveSize = expectedSizeExplicit ? expectedSize : -1L;
            }

            HttpUrl resolvedUrl = parsedBase.newBuilder()
                    .addPathSegments(cleanRepo)
                    .addPathSegment("resolve")
                    .addPathSegment(cleanRevision)
                    .addPathSegment(cleanFilename)
                    .build();
            OkHttpClient client = httpClient != null ? httpClient : new OkHttpClient();
            return new SmartTurnModelDownloader(
                    rawBase,
                    cleanRepo,
                    cleanRevision,
                    resolvedUrl,
                    cleanFilename,
                    client,
                    force,
                    effectiveSha256,
                    effectiveSize,
                    expectedSha256Explicit,
                    expectedSizeExplicit);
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
