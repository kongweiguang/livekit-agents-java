/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.tools.Tool;
import java.util.Map;

/** Hook context exposing immutable snapshots and the explicitly mutable session userdata map. */
public interface AgentContext {
    Agent agent();

    AgentSession session();

    ChatContext chatContext();

    Map<String, Tool> tools();

    Map<String, Object> userdata();
}
