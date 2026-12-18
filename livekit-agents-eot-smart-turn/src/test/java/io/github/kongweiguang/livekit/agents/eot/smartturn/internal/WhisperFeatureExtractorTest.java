/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.eot.smartturn.internal;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

import java.util.Arrays;
import org.junit.jupiter.api.Test;

class WhisperFeatureExtractorTest {

    private static final int TARGET_SAMPLES = 8 * 16_000;
    private static final int EXPECTED_FRAMES = 800;
    private static final int EXPECTED_LENGTH = 80 * EXPECTED_FRAMES;

    @Test
    void silenceProducesConstantFiniteMatrixWithoutNaN() {
        WhisperFeatureExtractor extractor = new WhisperFeatureExtractor();
        assertThat(extractor.targetSamples()).isEqualTo(TARGET_SAMPLES);
        assertThat(extractor.outputFrames()).isEqualTo(EXPECTED_FRAMES);
        assertThat(extractor.featureLength()).isEqualTo(EXPECTED_LENGTH);

        float[] fromZeros = extractor.extract(new float[TARGET_SAMPLES]);
        float[] fromEmpty = extractor.extract(new float[0]);
        float[] fromShortZeros = extractor.extract(new short[16_000]);

        assertThat(fromZeros).hasSize(EXPECTED_LENGTH);
        assertThat(fromEmpty).containsExactly(fromZeros);
        assertThat(fromShortZeros).containsExactly(fromZeros);

        // log10(1e-10) = -10.0, (-10.0 + 4.0) / 4.0 = -1.5
        for (float v : fromZeros) {
            assertThat(v).isFinite().isCloseTo(-1.5f, within(1e-6f));
        }
    }

    @Test
    void pcm16ScalingMatchesNormalizedFloatInput() {
        WhisperFeatureExtractor extractor = new WhisperFeatureExtractor();
        short[] pcm = new short[16_000];
        float[] floats = new float[16_000];
        for (int i = 0; i < pcm.length; i++) {
            short sample = (short) (Math.sin(2.0 * Math.PI * 440.0 * i / 16_000.0) * 16_000.0);
            pcm[i] = sample;
            floats[i] = sample / 32768.0f;
        }

        float[] fromPcm = extractor.extract(pcm);
        float[] fromFloat = extractor.extract(floats);
        assertThat(fromPcm).containsExactly(fromFloat);
    }

    @Test
    void padsShortAudioOnLeftAndTruncatesLongAudioToTrailingWindow() {
        WhisperFeatureExtractor extractor = new WhisperFeatureExtractor();

        // Short audio (2s) must match 6s leading zeros + 2s signal
        float[] shortAudio = sineWave(32_000, 520.0, 0.5);
        float[] explicitLeftPad = new float[TARGET_SAMPLES];
        System.arraycopy(shortAudio, 0, explicitLeftPad, TARGET_SAMPLES - shortAudio.length, shortAudio.length);

        assertThat(extractor.extract(shortAudio)).containsExactly(extractor.extract(explicitLeftPad));

        // Long audio (10s): first 2s at 200 Hz, last 8s at 1500 Hz -> must equal trailing 8s only
        float[] longAudio = new float[10 * 16_000];
        float[] head = sineWave(2 * 16_000, 200.0, 0.7);
        float[] tail = sineWave(TARGET_SAMPLES, 1500.0, 0.3);
        System.arraycopy(head, 0, longAudio, 0, head.length);
        System.arraycopy(tail, 0, longAudio, head.length, tail.length);

        assertThat(extractor.extract(longAudio)).containsExactly(extractor.extract(tail));

        // Slice overload matches explicit copy
        float[] sliceResult = extractor.extract(longAudio, 10_000, 40_000);
        float[] explicitSlice = Arrays.copyOfRange(longAudio, 10_000, 50_000);
        assertThat(extractor.extract(explicitSlice)).containsExactly(sliceResult);
    }

    @Test
    void normalizationMakesSpectrogramInvariantToAffinePositiveScalingAndDcOffset() {
        WhisperFeatureExtractor extractor = new WhisperFeatureExtractor();
        float[] base = new float[TARGET_SAMPLES];
        float[] affine = new float[TARGET_SAMPLES];
        for (int i = 0; i < TARGET_SAMPLES; i++) {
            double s = 0.4 * Math.sin(2.0 * Math.PI * 660.0 * i / 16_000.0)
                    + 0.2 * Math.cos(2.0 * Math.PI * 2100.0 * i / 16_000.0);
            base[i] = (float) s;
            affine[i] = (float) (s * 3.5 + 1.25);
        }

        float[] baseFeatures = extractor.extract(base);
        float[] affineFeatures = extractor.extract(affine);
        for (int i = 0; i < baseFeatures.length; i++) {
            assertThat(affineFeatures[i]).isCloseTo(baseFeatures[i], within(1e-4f));
        }
    }

    @Test
    void matchesBruteForceReferenceDftAndSlaneyMelOnMultiToneSignal() {
        WhisperFeatureExtractor extractor = new WhisperFeatureExtractor();
        float[] signal = new float[TARGET_SAMPLES];
        for (int i = 0; i < TARGET_SAMPLES; i++) {
            double t = i / 16_000.0;
            signal[i] = (float) (0.5 * Math.sin(2.0 * Math.PI * 440.0 * t)
                    + 0.3 * Math.sin(2.0 * Math.PI * 1800.0 * t)
                    + 0.2 * Math.cos(2.0 * Math.PI * 5200.0 * t));
        }

        float[] actual = extractor.extract(signal);
        float[] reference = referenceWhisperFeatures(signal);

        assertThat(actual).hasSize(reference.length);
        float maxDiff = 0.0f;
        for (int i = 0; i < actual.length; i++) {
            float diff = Math.abs(actual[i] - reference[i]);
            if (diff > maxDiff) {
                maxDiff = diff;
            }
        }
        assertThat(maxDiff).isLessThan(1e-5f);
    }

    @Test
    void pure1kHzTonePeaksAroundMelBinFor1kHz() {
        WhisperFeatureExtractor extractor = new WhisperFeatureExtractor();
        float[] tone = sineWave(TARGET_SAMPLES, 1000.0, 0.8);
        float[] features = extractor.extract(tone);

        // Average across middle frames [100..700] to avoid edge effects
        double[] binMeans = new double[80];
        for (int m = 0; m < 80; m++) {
            double sum = 0.0;
            for (int t = 100; t < 700; t++) {
                sum += features[m * EXPECTED_FRAMES + t];
            }
            binMeans[m] = sum / 600.0;
        }

        int peakBin = 0;
        for (int m = 1; m < 80; m++) {
            if (binMeans[m] > binMeans[peakBin]) {
                peakBin = m;
            }
        }
        // 1000 Hz corresponds to Slaney mel = 15.0 out of ~45.24 -> ~bin 26..29
        assertThat(peakBin).isBetween(24, 31);
        assertThat(binMeans[peakBin]).isGreaterThan(binMeans[70] + 0.5);
    }

    @Test
    void rejectsInvalidInputsAndConfigurations() {
        assertThatThrownBy(() -> new WhisperFeatureExtractor(0))
                .isInstanceOf(IllegalArgumentException.class);
        WhisperFeatureExtractor extractor = new WhisperFeatureExtractor();
        assertThatThrownBy(() -> extractor.extract((float[]) null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> extractor.extract((short[]) null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> extractor.extract(new float[10], 5, 6))
                .isInstanceOf(IndexOutOfBoundsException.class);
    }

    private static float[] sineWave(int samples, double freqHz, double amplitude) {
        float[] out = new float[samples];
        for (int i = 0; i < samples; i++) {
            out[i] = (float) (amplitude * Math.sin(2.0 * Math.PI * freqHz * i / 16_000.0));
        }
        return out;
    }

    /**
     * Independent brute-force DFT + Slaney Mel reference implementation used to verify the
     * 16x25 mixed-radix FFT and sparse Mel projection.
     */
    private static float[] referenceWhisperFeatures(float[] audio) {
        int n = TARGET_SAMPLES;
        double sum = 0.0;
        for (float v : audio) {
            sum += v;
        }
        double mean = sum / n;
        double varSum = 0.0;
        for (float v : audio) {
            double d = v - mean;
            varSum += d * d;
        }
        double invStd = 1.0 / Math.sqrt(varSum / n + 1e-7);
        double[] norm = new double[n];
        for (int i = 0; i < n; i++) {
            norm[i] = (float) ((audio[i] - mean) * invStd);
        }

        int pad = 200;
        double[] padded = new double[n + 400];
        System.arraycopy(norm, 0, padded, pad, n);
        for (int i = 0; i < pad; i++) {
            padded[i] = norm[pad - i];
            padded[pad + n + i] = norm[n - 2 - i];
        }

        double[] hann = new double[400];
        for (int i = 0; i < 400; i++) {
            hann[i] = 0.5 * (1.0 - Math.cos(2.0 * Math.PI * i / 400.0));
        }

        // Build Slaney Mel filterbank
        double minLogMel = 15.0;
        double logStep = Math.log(6.4) / 27.0;
        double melMax = minLogMel + Math.log(8000.0 / 1000.0) / logStep;
        double[] filterFreqs = new double[82];
        for (int i = 0; i < 82; i++) {
            double mel = melMax * i / 81.0;
            filterFreqs[i] = mel < minLogMel
                    ? (200.0 / 3.0) * mel
                    : 1000.0 * Math.exp(logStep * (mel - minLogMel));
        }
        double[][] filters = new double[80][201];
        for (int m = 0; m < 80; m++) {
            double enorm = 2.0 / (filterFreqs[m + 2] - filterFreqs[m]);
            for (int k = 0; k < 201; k++) {
                double f = 40.0 * k;
                double down = (f - filterFreqs[m]) / (filterFreqs[m + 1] - filterFreqs[m]);
                double up = (filterFreqs[m + 2] - f) / (filterFreqs[m + 2] - filterFreqs[m + 1]);
                filters[m][k] = Math.max(0.0, Math.min(down, up)) * enorm;
            }
        }

        // Compare on a representative subset of frames or full frames via direct DFT
        // (Evaluating direct DFT on sampled frames or full 800 frames: 800 * 201 * 400 is ~64M ops, <100ms in JIT)
        double[] logMel = new double[80 * EXPECTED_FRAMES];
        double maxVal = Double.NEGATIVE_INFINITY;
        double[] windowed = new double[400];
        double[] power = new double[201];
        for (int t = 0; t < EXPECTED_FRAMES; t++) {
            int start = t * 160;
            for (int i = 0; i < 400; i++) {
                windowed[i] = padded[start + i] * hann[i];
            }
            for (int k = 0; k < 201; k++) {
                double re = 0.0;
                double im = 0.0;
                double w = 2.0 * Math.PI * k / 400.0;
                for (int i = 0; i < 400; i++) {
                    re += windowed[i] * Math.cos(w * i);
                    im -= windowed[i] * Math.sin(w * i);
                }
                power[k] = re * re + im * im;
            }
            for (int m = 0; m < 80; m++) {
                double energy = 0.0;
                for (int k = 0; k < 201; k++) {
                    energy += filters[m][k] * power[k];
                }
                double v = Math.log10(Math.max(energy, 1e-10));
                if (v > maxVal) {
                    maxVal = v;
                }
                logMel[m * EXPECTED_FRAMES + t] = v;
            }
        }

        float[] out = new float[logMel.length];
        double floor = maxVal - 8.0;
        for (int i = 0; i < out.length; i++) {
            out[i] = (float) ((Math.max(logMel[i], floor) + 4.0) / 4.0);
        }
        return out;
    }
}
