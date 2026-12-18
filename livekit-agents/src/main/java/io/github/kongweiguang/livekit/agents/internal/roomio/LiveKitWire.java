/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.roomio;

/** LiveKit client-SDK wire names shared by Direct Room input and output. */
public final class LiveKitWire {
    public static final String ATTRIBUTE_AGENT_STATE = "lk.agent.state";
    public static final String ATTRIBUTE_TRANSCRIPTION_SEGMENT_ID = "lk.segment_id";
    public static final String ATTRIBUTE_TRANSCRIPTION_TRACK_ID = "lk.transcribed_track_id";
    public static final String ATTRIBUTE_TRANSCRIPTION_FINAL = "lk.transcription_final";
    public static final String TOPIC_CHAT = "lk.chat";
    public static final String TOPIC_TRANSCRIPTION = "lk.transcription";

    public static final String AGENT_STATE_INITIALIZING = "initializing";
    public static final String AGENT_STATE_LISTENING = "listening";
    public static final String AGENT_STATE_THINKING = "thinking";
    public static final String AGENT_STATE_SPEAKING = "speaking";
    public static final String AUDIO_TRACK_NAME = "roomio_audio";

    private LiveKitWire() {
    }
}
