/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.turn;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TimerScheduler;
import io.github.kongweiguang.livekit.agents.testing.FakeAudioInput;
import io.github.kongweiguang.livekit.agents.testing.FakeClock;
import io.github.kongweiguang.livekit.agents.testing.ScriptedStt;
import io.github.kongweiguang.livekit.agents.testing.ScriptedVad;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import io.github.kongweiguang.livekit.rtc.audio.AudioFrame;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Focused proof that the uninterruptible input filter drops frames before both providers. */
@Timeout(5)
class InputPumpBarrierTest {
    private FakeClock clock;
    private SessionLoop loop;
    private TaskGroup tasks;
    private InputPump pump;

    @BeforeEach
    void setUp() {
        clock = new FakeClock();
        loop = new SessionLoop("input-pump-barrier-test", fakeTimers(clock));
        tasks = new TaskGroup("input-pump-barrier-tasks");
    }

    @AfterEach
    void tearDown() {
        if (pump != null) {
            pump.close();
        }
        if (tasks != null) {
            tasks.closeAndAwait(Duration.ofSeconds(1));
        }
        if (loop != null) {
            loop.close();
            loop.awaitTermination(Duration.ofSeconds(1));
        }
    }

    @Test
    void discardedFrameNeverReachesVadOrSttAndLaterFrameResumes() throws Exception {
        ScriptedVad vad = new ScriptedVad(clock);
        ScriptedStt stt = new ScriptedStt(clock);
        FakeAudioInput input = new FakeAudioInput(clock, 16_000, 1);
        AtomicBoolean discard = new AtomicBoolean(true);
        AtomicInteger filterCalls = new AtomicInteger();
        pump = new InputPump(
                loop,
                tasks,
                input,
                event -> { },
                (event, language) -> { },
                failure -> { },
                () -> {
                    boolean result = discard.get();
                    filterCalls.incrementAndGet();
                    return result;
                });
        ProviderSet providers = new ProviderSet(
                vad,
                stt,
                null,
                null,
                TurnHandlingOptions.builder().turnMode(TurnMode.MANUAL).build(),
                TurnMode.MANUAL,
                EndpointingOptions.defaults(),
                InterruptionOptions.defaults(),
                io.github.kongweiguang.livekit.agents.model.Stt.SttOptions.defaults(),
                io.github.kongweiguang.livekit.agents.model.Tts.TtsOptions.defaults(),
                null);
        loop.submit(() -> {
            pump.start(Agent.builder().build(), providers);
            return null;
        }).join();
        awaitCondition(() -> !vad.streams().isEmpty() && !stt.streams().isEmpty());

        AudioFrame dropped = frame(160);
        AudioFrame accepted = frame(320);
        input.emit(dropped);
        awaitCondition(() -> filterCalls.get() == 1);
        discard.set(false);
        input.emit(accepted);

        awaitCondition(() -> vad.latestStream().frames().size() == 1
                && stt.latestStream().frames().size() == 1);
        assertThat(vad.latestStream().frames()).containsExactly(accepted);
        assertThat(stt.latestStream().frames()).containsExactly(accepted);
        assertThat(vad.latestStream().frames()).doesNotContain(dropped);
        assertThat(stt.latestStream().frames()).doesNotContain(dropped);
    }

    private static AudioFrame frame(int samples) {
        return AudioFrame.fromPcm16(new short[samples], 16_000, 1);
    }

    private static TimerScheduler fakeTimers(FakeClock clock) {
        return new TimerScheduler() {
            @Override
            public Cancellable schedule(Duration delay, Runnable action) {
                FakeClock.ScheduledTask task = clock.schedule(delay, action);
                return task::cancel;
            }

            @Override
            public void close() {
            }
        };
    }

    private static void awaitCondition(Condition condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.evaluate() && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(condition.evaluate()).isTrue();
    }

    @FunctionalInterface
    private interface Condition {
        boolean evaluate();
    }
}
