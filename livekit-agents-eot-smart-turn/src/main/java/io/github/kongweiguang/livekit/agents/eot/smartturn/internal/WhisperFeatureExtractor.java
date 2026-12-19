/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eot.smartturn.internal;

import io.github.kongweiguang.livekit.agents.eot.smartturn.SmartTurnOptions;
import java.util.Objects;

/**
 * Pure-Java Whisper Log-Mel spectrogram extractor matching {@code pipecat-ai/smart-turn} and
 * HuggingFace {@code WhisperFeatureExtractor(chunk_length=8, do_normalize=True)}.
 *
 * <p>Processing pipeline for 16 kHz mono audio:
 * <ol>
 *   <li>Convert PCM-16 {@code short[]} samples to {@code float / 32768.0f} (or accept normalized
 *       {@code float[]} directly).
 *   <li>Truncate to the last {@code maxWindowSeconds * 16000} samples (default 128,000), or
 *       left-pad with zeros at the beginning if shorter.
 *   <li>Apply global zero-mean unit-variance normalization:
 *       {@code (x - mean) / sqrt(var + 1e-7)} using population variance.
 *   <li>Apply center {@code reflect} padding of {@code n_fft / 2 = 200} samples on each side.
 *   <li>Compute 400-point exact STFT (via 16x25 mixed-radix FFT) with periodic Hann window and
 *       {@code hop_length = 160}, keeping the first {@code 800} of {@code 801} frames.
 *   <li>Project 201 power-spectrum bins through an 80-bin Slaney-normalized Mel filterbank
 *       ({@code 0.0..8000.0 Hz}), apply {@code log10(max(mel, 1e-10))}, clamp dynamic range to
 *       {@code [max - 8.0, max]}, and scale via {@code (v + 4.0) / 4.0}.
 * </ol>
 *
 * <p>Outputs a row-major {@code float[80 * frames]} array ready for ONNX tensor shape
 * {@code [1, 80, 800]}.
 */
public final class WhisperFeatureExtractor {
    public static final int SAMPLE_RATE = SmartTurnOptions.SUPPORTED_SAMPLE_RATE;
    public static final int N_FFT = 400;
    public static final int HOP_LENGTH = 160;
    public static final int N_MELS = 80;
    public static final int N_FREQ_BINS = N_FFT / 2 + 1;
    public static final int PAD_LENGTH = N_FFT / 2;

    private static final double NORM_EPSILON = 1e-7;
    private static final double MEL_FLOOR = 1e-10;
    private static final double DYNAMIC_RANGE_DB = 8.0;
    private static final float PCM16_SCALE = 32768.0f;

    // Precomputed periodic Hann window (N = 400)
    private static final double[] HANN_WINDOW = new double[N_FFT];

    // Precomputed 16x25 mixed-radix FFT tables (N = 400 = 16 * 25)
    private static final double[][] COS_25 = new double[13][25];
    private static final double[][] SIN_25 = new double[13][25];
    private static final double[][] TWIDDLE_400_RE = new double[13][16];
    private static final double[][] TWIDDLE_400_IM = new double[13][16];
    private static final double[] FFT16_TWIDDLE_RE = new double[8];
    private static final double[] FFT16_TWIDDLE_IM = new double[8];
    private static final int[] BIT_REV_16 = {
        0, 8, 4, 12, 2, 10, 6, 14, 1, 9, 5, 13, 3, 11, 7, 15
    };
    private static final int[] POWER_K1 = new int[N_FREQ_BINS];
    private static final int[] POWER_K2 = new int[N_FREQ_BINS];

    // Precomputed 80-bin Slaney Mel filterbank [mel][freqBin] and non-zero bin spans
    private static final double[][] MEL_FILTERS = new double[N_MELS][N_FREQ_BINS];
    private static final int[] MEL_BIN_START = new int[N_MELS];
    private static final int[] MEL_BIN_END = new int[N_MELS];

    static {
        initHannWindow();
        initFftTables();
        initMelFilterbank();
    }

    private final int maxWindowSeconds;
    private final int targetSamples;
    private final int outputFrames;

    /** Creates an extractor configured for the Smart Turn v3 standard 8-second (800-frame) window. */
    public WhisperFeatureExtractor() {
        this(SmartTurnOptions.DEFAULT_MAX_WINDOW_SECONDS);
    }

    /** Creates an extractor for {@code maxWindowSeconds} of 16 kHz mono audio. */
    public WhisperFeatureExtractor(int maxWindowSeconds) {
        if (maxWindowSeconds < SmartTurnOptions.MIN_MAX_WINDOW_SECONDS
                || maxWindowSeconds > SmartTurnOptions.MAX_MAX_WINDOW_SECONDS) {
            throw new IllegalArgumentException(
                    "maxWindowSeconds must be within ["
                            + SmartTurnOptions.MIN_MAX_WINDOW_SECONDS
                            + ", "
                            + SmartTurnOptions.MAX_MAX_WINDOW_SECONDS
                            + "]: "
                            + maxWindowSeconds);
        }
        this.maxWindowSeconds = maxWindowSeconds;
        this.targetSamples = Math.multiplyExact(maxWindowSeconds, SAMPLE_RATE);
        this.outputFrames = this.targetSamples / HOP_LENGTH;
    }

    public int maxWindowSeconds() {
        return maxWindowSeconds;
    }

    public int targetSamples() {
        return targetSamples;
    }

    public int outputFrames() {
        return outputFrames;
    }

    public int featureLength() {
        return Math.multiplyExact(N_MELS, outputFrames);
    }

    /** Extracts {@code float[80 * outputFrames]} Log-Mel features from 16 kHz PCM-16 samples. */
    public float[] extract(short[] pcm16) {
        Objects.requireNonNull(pcm16, "pcm16");
        float[] audio = new float[pcm16.length];
        for (int i = 0; i < pcm16.length; i++) {
            audio[i] = pcm16[i] / PCM16_SCALE;
        }
        return extract(audio, 0, audio.length);
    }

    /** Extracts {@code float[80 * outputFrames]} Log-Mel features from 16 kHz float samples. */
    public float[] extract(float[] audio) {
        Objects.requireNonNull(audio, "audio");
        return extract(audio, 0, audio.length);
    }

    /**
     * Extracts {@code float[80 * outputFrames]} Log-Mel features from a slice of 16 kHz float
     * samples.
     */
    public float[] extract(float[] audio, int offset, int length) {
        Objects.requireNonNull(audio, "audio");
        if (offset < 0 || length < 0 || offset + length > audio.length) {
            throw new IndexOutOfBoundsException(
                    "Invalid slice offset=" + offset + ", length=" + length
                            + " for array length=" + audio.length);
        }

        // 1. Truncate to last targetSamples or left-pad with zeros.
        float[] normalized = truncateOrPadLeft(audio, offset, length);

        // 2. Global zero-mean unit-variance normalization (do_normalize=True).
        normalizeZeroMeanUnitVar(normalized);

        // 3. Center reflect padding (pad = 200 on each side).
        float[] padded = reflectPad(normalized);

        // 4-6. Windowed 400-pt STFT -> Slaney Mel -> log10 -> clamp -> scale.
        double[] logMel = new double[N_MELS * outputFrames];
        double maxLogMel = Double.NEGATIVE_INFINITY;

        double[] frame = new double[N_FFT];
        double[][] x25Re = new double[13][16];
        double[][] x25Im = new double[13][16];
        double[] power = new double[N_FREQ_BINS];

        for (int t = 0; t < outputFrames; t++) {
            int frameStart = t * HOP_LENGTH;
            for (int n = 0; n < N_FFT; n++) {
                frame[n] = padded[frameStart + n] * HANN_WINDOW[n];
            }
            computePowerSpectrum400(frame, x25Re, x25Im, power);

            for (int m = 0; m < N_MELS; m++) {
                double melEnergy = 0.0;
                double[] filterRow = MEL_FILTERS[m];
                int start = MEL_BIN_START[m];
                int end = MEL_BIN_END[m];
                for (int k = start; k < end; k++) {
                    melEnergy += filterRow[k] * power[k];
                }
                double v = Math.log10(Math.max(melEnergy, MEL_FLOOR));
                if (v > maxLogMel) {
                    maxLogMel = v;
                }
                logMel[m * outputFrames + t] = v;
            }
        }

        double minFloor = maxLogMel - DYNAMIC_RANGE_DB;
        float[] output = new float[logMel.length];
        for (int i = 0; i < logMel.length; i++) {
            double clamped = Math.max(logMel[i], minFloor);
            output[i] = (float) ((clamped + 4.0) / 4.0);
        }
        return output;
    }

    private float[] truncateOrPadLeft(float[] audio, int offset, int length) {
        float[] result = new float[targetSamples];
        if (length >= targetSamples) {
            int srcStart = offset + (length - targetSamples);
            System.arraycopy(audio, srcStart, result, 0, targetSamples);
        } else if (length > 0) {
            int dstStart = targetSamples - length;
            System.arraycopy(audio, offset, result, dstStart, length);
        }
        return result;
    }

    private void normalizeZeroMeanUnitVar(float[] samples) {
        double sum = 0.0;
        for (float sample : samples) {
            sum += sample;
        }
        double mean = sum / targetSamples;
        double sqSum = 0.0;
        for (float sample : samples) {
            double diff = sample - mean;
            sqSum += diff * diff;
        }
        double invStd = 1.0 / Math.sqrt(sqSum / targetSamples + NORM_EPSILON);
        for (int i = 0; i < targetSamples; i++) {
            samples[i] = (float) ((samples[i] - mean) * invStd);
        }
    }

    private float[] reflectPad(float[] samples) {
        float[] padded = new float[targetSamples + N_FFT];
        System.arraycopy(samples, 0, padded, PAD_LENGTH, targetSamples);
        for (int i = 0; i < PAD_LENGTH; i++) {
            padded[i] = samples[PAD_LENGTH - i];
            padded[PAD_LENGTH + targetSamples + i] = samples[targetSamples - 2 - i];
        }
        return padded;
    }

    /**
     * Computes exact 400-point real-input DFT power spectrum {@code |X[k]|^2} for bins
     * {@code k = 0..200} using a 16x25 Cooley-Tukey decomposition and Hermitian symmetry.
     */
    static void computePowerSpectrum400(
            double[] frame, double[][] x25Re, double[][] x25Im, double[] power) {
        for (int n1 = 0; n1 < 16; n1++) {
            for (int k2 = 0; k2 <= 12; k2++) {
                double sumRe = 0.0;
                double sumIm = 0.0;
                double[] cosRow = COS_25[k2];
                double[] sinRow = SIN_25[k2];
                for (int n2 = 0; n2 < 25; n2++) {
                    double v = frame[16 * n2 + n1];
                    sumRe += v * cosRow[n2];
                    sumIm += v * sinRow[n2];
                }
                double twRe = TWIDDLE_400_RE[k2][n1];
                double twIm = TWIDDLE_400_IM[k2][n1];
                x25Re[k2][n1] = sumRe * twRe - sumIm * twIm;
                x25Im[k2][n1] = sumRe * twIm + sumIm * twRe;
            }
        }

        for (int k2 = 0; k2 <= 12; k2++) {
            fft16(x25Re[k2], x25Im[k2]);
        }

        for (int k = 0; k < N_FREQ_BINS; k++) {
            int k1 = POWER_K1[k];
            int k2 = POWER_K2[k];
            double re = x25Re[k2][k1];
            double im = x25Im[k2][k1];
            power[k] = re * re + im * im;
        }
    }

    /** In-place 16-point radix-2 Cooley-Tukey forward DFT. */
    private static void fft16(double[] re, double[] im) {
        // Bit-reversal permutation (swap only when i < j).
        for (int i = 0; i < 16; i++) {
            int j = BIT_REV_16[i];
            if (i < j) {
                double tmpR = re[i];
                double tmpI = im[i];
                re[i] = re[j];
                im[i] = im[j];
                re[j] = tmpR;
                im[j] = tmpI;
            }
        }

        for (int size = 2; size <= 16; size <<= 1) {
            int half = size >> 1;
            int step = 16 / size;
            for (int start = 0; start < 16; start += size) {
                for (int k = 0; k < half; k++) {
                    int twIdx = k * step;
                    double wRe = FFT16_TWIDDLE_RE[twIdx];
                    double wIm = FFT16_TWIDDLE_IM[twIdx];
                    int even = start + k;
                    int odd = even + half;
                    double oddRe = re[odd];
                    double oddIm = im[odd];
                    double tRe = oddRe * wRe - oddIm * wIm;
                    double tIm = oddRe * wIm + oddIm * wRe;
                    re[odd] = re[even] - tRe;
                    im[odd] = im[even] - tIm;
                    re[even] += tRe;
                    im[even] += tIm;
                }
            }
        }
    }

    private static void initHannWindow() {
        for (int n = 0; n < N_FFT; n++) {
            HANN_WINDOW[n] = 0.5 * (1.0 - Math.cos((2.0 * Math.PI * n) / N_FFT));
        }
    }

    private static void initFftTables() {
        for (int k2 = 0; k2 <= 12; k2++) {
            for (int n2 = 0; n2 < 25; n2++) {
                double angle = -2.0 * Math.PI * k2 * n2 / 25.0;
                COS_25[k2][n2] = Math.cos(angle);
                SIN_25[k2][n2] = Math.sin(angle);
            }
            for (int n1 = 0; n1 < 16; n1++) {
                double angle = -2.0 * Math.PI * n1 * k2 / N_FFT;
                TWIDDLE_400_RE[k2][n1] = Math.cos(angle);
                TWIDDLE_400_IM[k2][n1] = Math.sin(angle);
            }
        }
        for (int k = 0; k < 8; k++) {
            double angle = -2.0 * Math.PI * k / 16.0;
            FFT16_TWIDDLE_RE[k] = Math.cos(angle);
            FFT16_TWIDDLE_IM[k] = Math.sin(angle);
        }
        for (int k = 0; k < N_FREQ_BINS; k++) {
            int k1 = k / 25;
            int k2 = k % 25;
            if (k2 <= 12) {
                POWER_K1[k] = k1;
                POWER_K2[k] = k2;
            } else {
                // Real-input Hermitian conjugate symmetry: bin (400 - k) = 25 * (15 - k1) + (25 - k2)
                POWER_K1[k] = 15 - k1;
                POWER_K2[k] = 25 - k2;
            }
        }
    }

    /**
     * Builds the 80-bin Slaney-scale Mel filterbank matching HuggingFace
     * {@code audio_utils.mel_filter_bank(..., norm="slaney", mel_scale="slaney")}.
     */
    private static void initMelFilterbank() {
        double melMin = hertzToMelSlaney(0.0);
        double melMax = hertzToMelSlaney(SAMPLE_RATE / 2.0);

        int numFilterPoints = N_MELS + 2;
        double[] filterFreqs = new double[numFilterPoints];
        for (int i = 0; i < numFilterPoints; i++) {
            double mel = melMin + (melMax - melMin) * i / (numFilterPoints - 1);
            filterFreqs[i] = melToHertzSlaney(mel);
        }

        double[] fftFreqs = new double[N_FREQ_BINS];
        for (int k = 0; k < N_FREQ_BINS; k++) {
            fftFreqs[k] = (SAMPLE_RATE / 2.0) * k / (N_FREQ_BINS - 1);
        }

        for (int m = 0; m < N_MELS; m++) {
            double fLeft = filterFreqs[m];
            double fCenter = filterFreqs[m + 1];
            double fRight = filterFreqs[m + 2];
            double enorm = 2.0 / (fRight - fLeft);

            int firstNonZero = N_FREQ_BINS;
            int lastNonZero = -1;
            for (int k = 0; k < N_FREQ_BINS; k++) {
                double freq = fftFreqs[k];
                double downSlope = (freq - fLeft) / (fCenter - fLeft);
                double upSlope = (fRight - freq) / (fRight - fCenter);
                double weight = Math.max(0.0, Math.min(downSlope, upSlope)) * enorm;
                MEL_FILTERS[m][k] = weight;
                if (weight > 0.0) {
                    if (k < firstNonZero) {
                        firstNonZero = k;
                    }
                    lastNonZero = k;
                }
            }
            if (lastNonZero >= firstNonZero) {
                MEL_BIN_START[m] = firstNonZero;
                MEL_BIN_END[m] = lastNonZero + 1;
            } else {
                MEL_BIN_START[m] = 0;
                MEL_BIN_END[m] = 0;
            }
        }
    }

    private static double hertzToMelSlaney(double freq) {
        final double fSp = 200.0 / 3.0;
        final double minLogHz = 1000.0;
        if (freq < minLogHz) {
            return freq / fSp;
        }
        final double minLogMel = minLogHz / fSp; // 15.0
        final double logStep = Math.log(6.4) / 27.0;
        return minLogMel + Math.log(freq / minLogHz) / logStep;
    }

    private static double melToHertzSlaney(double mel) {
        final double fSp = 200.0 / 3.0;
        final double minLogHz = 1000.0;
        final double minLogMel = minLogHz / fSp; // 15.0
        if (mel < minLogMel) {
            return fSp * mel;
        }
        final double logStep = Math.log(6.4) / 27.0;
        return minLogHz * Math.exp(logStep * (mel - minLogMel));
    }
}
