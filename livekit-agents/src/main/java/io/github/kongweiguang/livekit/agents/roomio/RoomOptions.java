/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.roomio;

import io.github.kongweiguang.livekit.rtc.participant.ParticipantKind;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/** Immutable Direct Room audio, participant-filter, text, and disconnect configuration. */
public record RoomOptions(
        Optional<String> participantIdentity,
        Set<ParticipantKind> participantKinds,
        int inputSampleRate,
        int inputChannels,
        int inputFrameSizeMs,
        int outputSampleRate,
        int outputChannels,
        boolean noiseCancellation,
        boolean textInputEnabled,
        boolean transcriptionEnabled,
        boolean syncTranscription,
        boolean closeOnDisconnect,
        Duration outputSubscriberTimeout) {

    /** Backward-compatible constructor waiting indefinitely for the initial subscriber. */
    public RoomOptions(
            Optional<String> participantIdentity,
            Set<ParticipantKind> participantKinds,
            int inputSampleRate,
            int inputChannels,
            int inputFrameSizeMs,
            int outputSampleRate,
            int outputChannels,
            boolean noiseCancellation,
            boolean textInputEnabled,
            boolean transcriptionEnabled,
            boolean syncTranscription,
            boolean closeOnDisconnect) {
        this(
                participantIdentity,
                participantKinds,
                inputSampleRate,
                inputChannels,
                inputFrameSizeMs,
                outputSampleRate,
                outputChannels,
                noiseCancellation,
                textInputEnabled,
                transcriptionEnabled,
                syncTranscription,
                closeOnDisconnect,
                Duration.ZERO);
    }

    public RoomOptions {
        Objects.requireNonNull(participantIdentity, "participantIdentity");
        participantIdentity.ifPresent(identity -> {
            if (identity.isBlank()) {
                throw new IllegalArgumentException("participantIdentity must not be blank");
            }
        });
        Objects.requireNonNull(participantKinds, "participantKinds");
        if (participantKinds.isEmpty()) {
            throw new IllegalArgumentException("participantKinds must not be empty");
        }
        participantKinds = Collections.unmodifiableSet(EnumSet.copyOf(participantKinds));
        requirePositive(inputSampleRate, "inputSampleRate");
        requirePositive(inputChannels, "inputChannels");
        requirePositive(inputFrameSizeMs, "inputFrameSizeMs");
        requirePositive(outputSampleRate, "outputSampleRate");
        requirePositive(outputChannels, "outputChannels");
        Objects.requireNonNull(outputSubscriberTimeout, "outputSubscriberTimeout");
        if (outputSubscriberTimeout.isNegative()) {
            throw new IllegalArgumentException("outputSubscriberTimeout must not be negative");
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static RoomOptions defaults() {
        return builder().build();
    }

    public Builder toBuilder() {
        return new Builder()
                .participantIdentity(participantIdentity.orElse(null))
                .participantKinds(participantKinds)
                .inputSampleRate(inputSampleRate)
                .inputChannels(inputChannels)
                .inputFrameSizeMs(inputFrameSizeMs)
                .outputSampleRate(outputSampleRate)
                .outputChannels(outputChannels)
                .noiseCancellation(noiseCancellation)
                .textInputEnabled(textInputEnabled)
                .transcriptionEnabled(transcriptionEnabled)
                .syncTranscription(syncTranscription)
                .closeOnDisconnect(closeOnDisconnect)
                .outputSubscriberTimeout(outputSubscriberTimeout);
    }

    private static void requirePositive(int value, String name) {
        if (value <= 0) {
            throw new IllegalArgumentException(name + " must be positive");
        }
    }

    public static final class Builder {
        private String participantIdentity;
        private Set<ParticipantKind> participantKinds = EnumSet.of(
                ParticipantKind.STANDARD,
                ParticipantKind.SIP,
                ParticipantKind.INGRESS,
                ParticipantKind.CONNECTOR,
                ParticipantKind.BRIDGE);
        private int inputSampleRate = 48_000;
        private int inputChannels = 1;
        private int inputFrameSizeMs = 20;
        private int outputSampleRate = 48_000;
        private int outputChannels = 1;
        private boolean noiseCancellation;
        private boolean textInputEnabled = true;
        private boolean transcriptionEnabled = true;
        private boolean syncTranscription = true;
        private boolean closeOnDisconnect = true;
        private Duration outputSubscriberTimeout = Duration.ZERO;

        private Builder() {
        }

        /**
         * Sets an exact remote identity, or {@code null} to auto-link the first participant whose
         * kind is accepted. Blank identities are rejected rather than treated as automatic mode.
         */
        public Builder participantIdentity(String participantIdentity) {
            if (participantIdentity != null && participantIdentity.isBlank()) {
                throw new IllegalArgumentException("participantIdentity must not be blank");
            }
            this.participantIdentity = participantIdentity;
            return this;
        }

        public Builder participantKinds(Set<ParticipantKind> participantKinds) {
            this.participantKinds = Objects.requireNonNull(participantKinds, "participantKinds");
            return this;
        }

        public Builder participantKinds(ParticipantKind... participantKinds) {
            Objects.requireNonNull(participantKinds, "participantKinds");
            this.participantKinds = Set.copyOf(Arrays.asList(participantKinds));
            return this;
        }

        public Builder inputSampleRate(int inputSampleRate) {
            this.inputSampleRate = inputSampleRate;
            return this;
        }

        public Builder inputChannels(int inputChannels) {
            this.inputChannels = inputChannels;
            return this;
        }

        public Builder inputFrameSizeMs(int inputFrameSizeMs) {
            this.inputFrameSizeMs = inputFrameSizeMs;
            return this;
        }

        public Builder outputSampleRate(int outputSampleRate) {
            this.outputSampleRate = outputSampleRate;
            return this;
        }

        public Builder outputChannels(int outputChannels) {
            this.outputChannels = outputChannels;
            return this;
        }

        public Builder noiseCancellation(boolean noiseCancellation) {
            this.noiseCancellation = noiseCancellation;
            return this;
        }

        public Builder textInputEnabled(boolean textInputEnabled) {
            this.textInputEnabled = textInputEnabled;
            return this;
        }

        public Builder transcriptionEnabled(boolean transcriptionEnabled) {
            this.transcriptionEnabled = transcriptionEnabled;
            return this;
        }

        public Builder syncTranscription(boolean syncTranscription) {
            this.syncTranscription = syncTranscription;
            return this;
        }

        public Builder closeOnDisconnect(boolean closeOnDisconnect) {
            this.closeOnDisconnect = closeOnDisconnect;
            return this;
        }

        /**
         * Sets the timeout for waiting on the remote audio subscriber. {@link Duration#ZERO}
         * (default) waits indefinitely for the initial human participant to join; source recovery
         * still applies a bounded timeout when zero.
         */
        public Builder outputSubscriberTimeout(Duration outputSubscriberTimeout) {
            Objects.requireNonNull(outputSubscriberTimeout, "outputSubscriberTimeout");
            if (outputSubscriberTimeout.isNegative()) {
                throw new IllegalArgumentException("outputSubscriberTimeout must not be negative");
            }
            this.outputSubscriberTimeout = outputSubscriberTimeout;
            return this;
        }

        public RoomOptions build() {
            return new RoomOptions(
                    Optional.ofNullable(participantIdentity),
                    participantKinds,
                    inputSampleRate,
                    inputChannels,
                    inputFrameSizeMs,
                    outputSampleRate,
                    outputChannels,
                    noiseCancellation,
                    textInputEnabled,
                    transcriptionEnabled,
                    syncTranscription,
                    closeOnDisconnect,
                    outputSubscriberTimeout);
        }
    }
}
