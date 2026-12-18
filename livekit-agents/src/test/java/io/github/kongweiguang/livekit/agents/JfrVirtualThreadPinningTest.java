/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordedStackTrace;
import jdk.jfr.consumer.RecordingFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(90)
class JfrVirtualThreadPinningTest {
    private static final int SESSION_COUNT = 16;
    private static final String PINNED_EVENT = "jdk.VirtualThreadPinned";
    private static final String EXCLUDED_PREFIX = "io.github.kongweiguang.livekit.agents.";

    @TempDir
    Path tempDir;

    @Test
    void heavyConcurrentVoiceTrafficProducesZeroPinningEventsFromAgentsNamespace()
            throws Exception {
        List<PipelineLoadHarness> harnesses = new ArrayList<>();
        List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
        Path recordingPath = tempDir.resolve("virtual-thread-pinning.jfr");
        Recording recording = new Recording();
        try {
            recording.enable(PINNED_EVENT).withThreshold(Duration.ofMillis(1));
            recording.start();
            for (int index = 0; index < SESSION_COUNT; index++) {
                harnesses.add(new PipelineLoadHarness(index));
            }
            List<Thread> drivers = new ArrayList<>();
            for (PipelineLoadHarness harness : harnesses) {
                Thread driver = Thread.ofPlatform()
                        .name("jfr-driver-" + harness.index())
                        .unstarted(() -> {
                            try {
                                harness.start();
                                harness.runFullCycle();
                            } catch (Throwable failure) {
                                failures.add(failure);
                            } finally {
                                try {
                                    harness.close();
                                } catch (Throwable closeFailure) {
                                    failures.add(closeFailure);
                                }
                            }
                        });
                drivers.add(driver);
                driver.start();
            }
            for (Thread driver : drivers) {
                driver.join(TimeUnit.SECONDS.toMillis(60));
                assertThat(driver.isAlive())
                        .as("JFR workload driver %s must finish", driver.getName())
                        .isFalse();
            }
        } finally {
            recording.stop();
            try {
                recording.dump(recordingPath);
            } finally {
                recording.close();
            }
        }
        assertThat(failures).as("JFR workload failures").isEmpty();

        long totalHandles = 0;
        long interruptedHandles = 0;
        for (PipelineLoadHarness harness : harnesses) {
            assertThat(harness.session().state()).isEqualTo(AgentState.CLOSED);
            assertThat(harness.events())
                    .noneMatch(SessionEvent.ErrorOccurred.class::isInstance);
            List<SpeechHandle> handles = harness.handles();
            assertThat(handles).hasSize(6);
            totalHandles += handles.size();
            for (SpeechHandle handle : handles) {
                assertThat(handle.isDone()).isTrue();
                assertThat(handle.error()).isEmpty();
                if (handle.isInterrupted()) {
                    interruptedHandles++;
                }
            }
        }
        assertThat(totalHandles).isEqualTo(SESSION_COUNT * 6L);
        assertThat(interruptedHandles).isEqualTo(SESSION_COUNT * 2L);

        List<RecordedEvent> pinnedEvents = new ArrayList<>();
        try (RecordingFile recordingFile = new RecordingFile(recordingPath)) {
            while (recordingFile.hasMoreEvents()) {
                RecordedEvent event = recordingFile.readEvent();
                if (PINNED_EVENT.equals(event.getEventType().getName())) {
                    pinnedEvents.add(event);
                }
            }
        }
        List<String> offending = new ArrayList<>();
        for (RecordedEvent event : pinnedEvents) {
            RecordedStackTrace stackTrace = event.getStackTrace();
            if (stackTrace == null) {
                continue;
            }
            for (RecordedFrame frame : stackTrace.getFrames()) {
                String className = frame.getMethod().getType().getName();
                if (className.startsWith(EXCLUDED_PREFIX)) {
                    offending.add(className + "#" + frame.getMethod().getName()
                            + " duration=" + event.getDuration());
                    break;
                }
            }
        }
        assertThat(offending)
                .as("JFR recorded %d total %s events; offending frames from %s",
                        pinnedEvents.size(), PINNED_EVENT, EXCLUDED_PREFIX)
                .isEmpty();
    }
}
