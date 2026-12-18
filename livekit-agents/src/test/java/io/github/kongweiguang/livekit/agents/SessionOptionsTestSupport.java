/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import java.time.Clock;

/** Test-only bridge for the package-private session clock hook. */
public final class SessionOptionsTestSupport {
    private SessionOptionsTestSupport() {
    }

    /** Injects a deterministic clock without widening SessionOptions.Builder's public surface. */
    public static SessionOptions.Builder withClock(
            SessionOptions.Builder builder, Clock clock) {
        return builder.clock(clock);
    }
}
