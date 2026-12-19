/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.examples;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.SentenceTokenizer;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Stt.SpeechData;
import io.github.kongweiguang.livekit.agents.model.Stt.SttOptions;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.Tts.SynthesizedAudio;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsEvent;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions;
import io.github.kongweiguang.livekit.agents.model.Tts.TtsStream;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.ReentrantLock;
import okhttp3.Call;
import okhttp3.Callback;
import okhttp3.MediaType;
import okhttp3.MultipartBody;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;
import okhttp3.Response;
import okhttp3.ResponseBody;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * OkHttp adapters targeting the local {@code xiaoya} speech service ({@code Paraformer} ASR and
 * {@code CosyVoice3} streaming 24 kHz PCM16 TTS).
 *
 * <p>Every in-flight HTTP call is bound directly to {@link CancellationToken} so barge-in and
 * session close abort upstream inference immediately.
 */
public final class XiaoyaSpeechProviders {
    private static final Logger LOGGER = LoggerFactory.getLogger(XiaoyaSpeechProviders.class);

    public static final String DEFAULT_BASE_URL = "http://127.0.0.1:8001/v1";
    public static final String DEFAULT_API_KEY = "not-required";
    public static final String DEFAULT_STT_MODEL = "paraformer-streaming";
    public static final String DEFAULT_TTS_MODEL = "cosyvoice3-0.5b";
    public static final String DEFAULT_TTS_VOICE = "default";
    public static final int TTS_SAMPLE_RATE = 24_000;
    public static final int TTS_CHANNELS = 1;

    private static final MediaType JSON_MEDIA = MediaType.get("application/json; charset=utf-8");
    private static final MediaType WAV_MEDIA = MediaType.get("audio/wav");
    private static final int STREAM_CHUNK_BYTES = 1920; // 40 ms @ 24 kHz mono PCM16
    private static final int EVENT_CHANNEL_CAPACITY = 64;

    private static final ObjectMapper JSON = new ObjectMapper();

    private XiaoyaSpeechProviders() {
    }

    /** Creates an HTTP client tuned for low-latency local speech streaming. */
    public static OkHttpClient defaultHttpClient() {
        return new OkHttpClient.Builder()
                .connectTimeout(Duration.ofSeconds(5))
                .readTimeout(Duration.ofSeconds(45))
                .writeTimeout(Duration.ofSeconds(15))
                .build();
    }

    static String normalizeBaseUrl(String baseUrl) {
        Objects.requireNonNull(baseUrl, "baseUrl");
        String trimmed = baseUrl.strip();
        while (trimmed.endsWith("/")) {
            trimmed = trimmed.substring(0, trimmed.length() - 1);
        }
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("baseUrl must not be blank");
        }
        return trimmed.endsWith("/v1") ? trimmed : trimmed + "/v1";
    }

    /**
     * Batch STT adapter calling {@code POST /v1/audio/transcriptions}. Intended to be wrapped with
     * {@link Stt#adaptWithVad(Stt.BatchStt, io.github.kongweiguang.livekit.agents.model.Vad)} so
     * {@code InputPump} runs one shared Silero VAD pass with exact utterance segmentation.
     */
    public static final class XiaoyaBatchStt implements Stt.BatchStt {
        private final OkHttpClient client;
        private final String transcriptionsUrl;
        private final String apiKey;
        private final String model;

        public XiaoyaBatchStt(OkHttpClient client, String baseUrl, String apiKey) {
            this(client, baseUrl, apiKey, DEFAULT_STT_MODEL);
        }

        public XiaoyaBatchStt(
                OkHttpClient client, String baseUrl, String apiKey, String model) {
            this.client = Objects.requireNonNull(client, "client");
            this.transcriptionsUrl = normalizeBaseUrl(baseUrl) + "/audio/transcriptions";
            this.apiKey = Objects.requireNonNull(apiKey, "apiKey");
            this.model = Objects.requireNonNull(model, "model");
        }

        @Override
        public CompletableFuture<SpeechData> transcribe(
                AudioFrame audio, SttOptions options, CancellationToken token) {
            Objects.requireNonNull(audio, "audio");
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(token, "token");
            CompletableFuture<SpeechData> future = new CompletableFuture<>();
            if (token.isCancelled()) {
                future.cancel(false);
                return future;
            }
            if (audio.samplesPerChannel() == 0) {
                return CompletableFuture.completedFuture(new SpeechData("", 1.0));
            }
            byte[] wav = audio.toWavBytes();
            MultipartBody.Builder body = new MultipartBody.Builder()
                    .setType(MultipartBody.FORM)
                    .addFormDataPart("file", "audio.wav", RequestBody.create(wav, WAV_MEDIA))
                    .addFormDataPart("model", model)
                    .addFormDataPart("response_format", "verbose_json");
            String language = options.language();
            if (language != null && !language.isBlank() && !"auto".equalsIgnoreCase(language)) {
                body.addFormDataPart("language", language.strip());
            }
            Request request = new Request.Builder()
                    .url(transcriptionsUrl)
                    .header("Authorization", "Bearer " + apiKey)
                    .post(body.build())
                    .build();
            Call call = client.newCall(request);
            CancellationToken.Registration reg = token.onCancel(() -> {
                call.cancel();
                future.cancel(false);
            });
            call.enqueue(new Callback() {
                @Override
                public void onFailure(Call failedCall, IOException failure) {
                    reg.close();
                    if (token.isCancelled() || failedCall.isCanceled()) {
                        future.cancel(false);
                    } else {
                        future.completeExceptionally(failure);
                    }
                }

                @Override
                public void onResponse(Call completedCall, Response response) {
                    try (Response res = response) {
                        if (!res.isSuccessful()) {
                            future.completeExceptionally(new IOException(
                                    "xiaoya STT HTTP " + res.code() + " from " + transcriptionsUrl));
                            return;
                        }
                        ResponseBody responseBody = res.body();
                        if (responseBody == null) {
                            future.complete(new SpeechData("", 1.0));
                            return;
                        }
                        JsonNode root = JSON.readTree(responseBody.bytes());
                        String text = root.path("text").asText("").strip();
                        String detected = root.path("language").asText(null);
                        if (detected != null && detected.isBlank()) {
                            detected = null;
                        }
                        LOGGER.info("STT recognized ({} ms audio): '{}'",
                                audio.duration().toMillis(), text);
                        future.complete(new SpeechData(text, 1.0, detected));
                    } catch (Throwable failure) {
                        if (token.isCancelled()) {
                            future.cancel(false);
                        } else {
                            future.completeExceptionally(failure);
                        }
                    } finally {
                        reg.close();
                    }
                }
            });
            return future;
        }
    }

    /**
     * Streaming TTS provider reading raw 24 kHz mono PCM16 chunks directly from
     * {@code POST /v1/audio/speech} so playback starts as soon as the first CosyVoice chunk arrives
     * instead of waiting for full-sentence buffering.
     */
    public static final class XiaoyaStreamingTts implements Tts {
        private final OkHttpClient client;
        private final String speechUrl;
        private final String apiKey;
        private final String model;
        private final String voice;
        private final SentenceTokenizer tokenizer;

        public XiaoyaStreamingTts(OkHttpClient client, String baseUrl, String apiKey) {
            this(client, baseUrl, apiKey, DEFAULT_TTS_MODEL, DEFAULT_TTS_VOICE,
                    SentenceTokenizer.defaultTokenizer());
        }

        public XiaoyaStreamingTts(
                OkHttpClient client,
                String baseUrl,
                String apiKey,
                String model,
                String voice,
                SentenceTokenizer tokenizer) {
            this.client = Objects.requireNonNull(client, "client");
            this.speechUrl = normalizeBaseUrl(baseUrl) + "/audio/speech";
            this.apiKey = Objects.requireNonNull(apiKey, "apiKey");
            this.model = Objects.requireNonNull(model, "model");
            this.voice = Objects.requireNonNull(voice, "voice");
            this.tokenizer = Objects.requireNonNull(tokenizer, "tokenizer");
        }

        @Override
        public TtsStream openStream(TtsOptions options, CancellationToken cancellationToken) {
            Objects.requireNonNull(options, "options");
            Objects.requireNonNull(cancellationToken, "cancellationToken");
            return new StreamImpl(options, cancellationToken);
        }

        @Override
        public int sampleRate() {
            return TTS_SAMPLE_RATE;
        }

        @Override
        public int numChannels() {
            return TTS_CHANNELS;
        }

        @Override
        public Capabilities capabilities() {
            return new Capabilities(true, false);
        }

        /** Splits raw byte chunks on 2-byte PCM16 sample boundaries while preserving carryovers. */
        static byte[] appendAndSliceAligned(byte[] previousCarry, byte[] buffer, int read,
                ByteHolder nextCarry) {
            int total = previousCarry.length + read;
            int aligned = total & ~1;
            int carryLen = total - aligned;
            byte[] out = new byte[aligned];
            int copied = 0;
            if (previousCarry.length > 0 && aligned > 0) {
                int fromPrev = Math.min(previousCarry.length, aligned);
                System.arraycopy(previousCarry, 0, out, 0, fromPrev);
                copied = fromPrev;
            }
            if (aligned > copied) {
                System.arraycopy(buffer, 0, out, copied, aligned - copied);
            }
            if (carryLen == 0) {
                nextCarry.bytes = new byte[0];
            } else {
                byte[] carry = new byte[carryLen];
                if (previousCarry.length > aligned) {
                    int remPrev = previousCarry.length - aligned;
                    System.arraycopy(previousCarry, aligned, carry, 0, remPrev);
                    System.arraycopy(buffer, 0, carry, remPrev, read);
                } else {
                    int startInBuf = aligned - previousCarry.length;
                    System.arraycopy(buffer, startInBuf, carry, 0, carryLen);
                }
                nextCarry.bytes = carry;
            }
            return out;
        }

        static final class ByteHolder {
            byte[] bytes = new byte[0];
        }

        private final class StreamImpl implements TtsStream {
            private final TtsOptions options;
            private final CancellationToken.Source owned = CancellationToken.source();
            private final CancellationToken.Registration parentReg;
            private final AsyncStream.Channel<TtsEvent> events =
                    AsyncStream.channel(EVENT_CHANNEL_CAPACITY);
            private final ReentrantLock lock = new ReentrantLock();
            private final SentenceTokenizer.Stream tokenStream;
            private final AtomicBoolean closed = new AtomicBoolean();
            private final AtomicInteger segmentCounter = new AtomicInteger();
            private volatile boolean inputEnded;
            private volatile Call activeCall;

            private StreamImpl(TtsOptions options, CancellationToken parent) {
                this.options = options;
                this.tokenStream = tokenizer.openStream();
                this.parentReg = parent.onCancel(this::close);
                Thread.ofVirtual().name("xiaoya-tts-stream").start(this::drainSentences);
            }

            @Override
            public void pushText(String text) {
                Objects.requireNonNull(text, "text");
                lock.lock();
                try {
                    ensureOpen();
                    tokenStream.pushText(text);
                } finally {
                    lock.unlock();
                }
            }

            @Override
            public void flush() {
                lock.lock();
                try {
                    ensureOpen();
                    tokenStream.flush();
                } finally {
                    lock.unlock();
                }
            }

            @Override
            public void endInput() {
                lock.lock();
                try {
                    if (closed.get() || inputEnded) {
                        return;
                    }
                    inputEnded = true;
                    tokenStream.endInput();
                } finally {
                    lock.unlock();
                }
            }

            @Override
            public AsyncStream<TtsEvent> events() {
                return events;
            }

            @Override
            public void close() {
                if (!closed.compareAndSet(false, true)) {
                    return;
                }
                owned.cancel();
                Call call = activeCall;
                if (call != null) {
                    call.cancel();
                }
                tokenStream.close();
                events.close();
                parentReg.close();
            }

            private void ensureOpen() {
                if (closed.get() || owned.isCancelled()) {
                    throw new CancellationException("xiaoya TTS stream closed");
                }
            }

            private void drainSentences() {
                try {
                    for (String sentence : tokenStream.sentences()) {
                        if (closed.get() || owned.isCancelled()) {
                            return;
                        }
                        String cleaned = sentence == null ? "" : sentence.strip();
                        if (!cleaned.isEmpty()) {
                            synthesizeSentence(cleaned, segmentCounter.getAndIncrement());
                        }
                    }
                    events.complete();
                } catch (CancellationException cancelled) {
                    events.close();
                } catch (Throwable failure) {
                    if (closed.get() || owned.isCancelled()) {
                        events.close();
                    } else {
                        events.fail(failure);
                    }
                } finally {
                    tokenStream.close();
                    parentReg.close();
                }
            }

            private void synthesizeSentence(String text, int segmentIndex) throws IOException {
                String effectiveVoice = (options.voice() == null
                        || options.voice().isBlank()
                        || "default".equals(options.voice()))
                        ? voice
                        : options.voice();
                byte[] payload = JSON.writeValueAsBytes(Map.of(
                        "model", model,
                        "input", text,
                        "voice", effectiveVoice,
                        "response_format", "pcm",
                        "speed", 1.0));
                Request request = new Request.Builder()
                        .url(speechUrl)
                        .header("Authorization", "Bearer " + apiKey)
                        .post(RequestBody.create(payload, JSON_MEDIA))
                        .build();
                Call call = client.newCall(request);
                activeCall = call;
                long startNanos = System.nanoTime();
                boolean firstChunk = true;
                try (Response response = call.execute()) {
                    if (closed.get() || owned.isCancelled()) {
                        throw new CancellationException("xiaoya TTS cancelled");
                    }
                    if (!response.isSuccessful()) {
                        throw new IOException(
                                "xiaoya TTS HTTP " + response.code() + " from " + speechUrl);
                    }
                    ResponseBody body = response.body();
                    if (body == null) {
                        return;
                    }
                    byte[] readBuf = new byte[STREAM_CHUNK_BYTES];
                    ByteHolder carry = new ByteHolder();
                    AudioFrame pending = null;
                    try (InputStream in = body.byteStream()) {
                        int read;
                        while ((read = in.read(readBuf)) != -1) {
                            if (closed.get() || owned.isCancelled()) {
                                throw new CancellationException("xiaoya TTS cancelled");
                            }
                            if (read == 0) {
                                continue;
                            }
                            byte[] aligned = appendAndSliceAligned(carry.bytes, readBuf, read, carry);
                            if (aligned.length == 0) {
                                continue;
                            }
                            AudioFrame next = AudioFrame.fromPcm16(
                                    aligned, TTS_SAMPLE_RATE, TTS_CHANNELS, aligned.length / 2);
                            if (pending != null) {
                                events.send(new SynthesizedAudio(pending, segmentIndex, false), owned);
                            }
                            if (firstChunk) {
                                firstChunk = false;
                                LOGGER.info("TTS first chunk in {} ms for seg={}: '{}'",
                                        (System.nanoTime() - startNanos) / 1_000_000L,
                                        segmentIndex,
                                        text);
                            }
                            pending = next;
                        }
                    }
                    if (pending != null) {
                        events.send(new SynthesizedAudio(pending, segmentIndex, true), owned);
                    }
                } catch (IOException io) {
                    if (closed.get() || owned.isCancelled() || call.isCanceled()) {
                        throw new CancellationException("xiaoya TTS cancelled");
                    }
                    throw io;
                } finally {
                    if (activeCall == call) {
                        activeCall = null;
                    }
                }
            }
        }
    }
}
