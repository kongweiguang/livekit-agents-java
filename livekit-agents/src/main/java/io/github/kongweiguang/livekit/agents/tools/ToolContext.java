/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.tools;

import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import java.util.Map;

/** Invocation-scoped tool context; userdata is the session-owned concurrent map. */
public interface ToolContext {
    String callId();

    String toolName();

    AgentSession session();

    CancellationToken cancellationToken();

    Map<String, Object> userdata();
}
