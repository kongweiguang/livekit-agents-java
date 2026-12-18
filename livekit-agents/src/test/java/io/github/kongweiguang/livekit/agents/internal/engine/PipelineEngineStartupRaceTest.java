/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.engine;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.internal.concurrent.EventDispatcher;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle.State;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Direct engine tests for startup interruption registration and unpublished completion fencing. */
@Timeout(10)
class PipelineEngineStartupRaceTest {

    @Test
    void interruptDuringStartupBeforeTransitionDoesNotLeakActiveRun() throws Exception {
        Fixture fixture = new Fixture();
        try {
            fixture.start();

            CountDownLatch blockerEntered = new CountDownLatch(1);
            CountDownLatch blockerRelease = new CountDownLatch(1);
            CompletableFuture<Void> blocker = fixture.loop.submit(() -> {
                blockerEntered.countDown();
                blockerRelease.await(3, TimeUnit.SECONDS);
                return null;
            });
            assertThat(blockerEntered.await(1, TimeUnit.SECONDS)).isTrue();

            DefaultSpeechHandle first = runningHandle("first", 1);
            SpeechRequest firstRequest = new SpeechRequest("first", 0, true, 1);
            CancellationToken.Source token = CancellationToken.source();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread worker = Thread.ofVirtual().start(() -> {
                try {
                    fixture.engine.executeSpeech(first, firstRequest, token.token());
                } catch (Throwable thrown) {
                    failure.set(thrown);
                }
            });
            awaitMapContains(fixture.speechRuns(), 1L);

            assertThat(first.interrupt()).isTrue();
            fixture.engine.interruptActiveSpeech(first, firstRequest, token.token());
            assertThat(fixture.speechRuns()).isEmpty();
            assertThat(fixture.activeSpeech()).isNull();
            assertThat(fixture.activePolicy()).isNull();

            blockerRelease.countDown();
            blocker.get(3, TimeUnit.SECONDS);
            worker.join(TimeUnit.SECONDS.toMillis(3));
            assertThat(worker.isAlive()).isFalse();
            assertThat(failure.get()).isNull();
            assertThat(first.state()).isEqualTo(State.INTERRUPTED);
            assertThat(fixture.context.messages).isEmpty();
            assertThat(fixture.speechRuns()).isEmpty();
            assertThat(fixture.activeSpeech()).isNull();

            DefaultSpeechHandle second = runningHandle("second", 2);
            SpeechRequest secondRequest = new SpeechRequest("second", 0, true, 1);
            fixture.engine.executeSpeech(second, secondRequest, CancellationToken.none());
            assertThat(second.state()).isEqualTo(State.COMPLETED);
            assertThat(second.isInterrupted()).isFalse();
            assertThat(second.awaitDone()).isCompleted();
            assertThat(fixture.context.messages)
                    .containsExactly(ChatMessage.assistant("second"));
            assertThat(fixture.speechRuns()).isEmpty();
            assertThat(fixture.activeSpeech()).isNull();
            assertThat(fixture.activePolicy()).isNull();
        } finally {
            fixture.close();
        }
    }

    @Test
    void fencedNonSynchronizedCommitNeverPublishesCompleted() throws Exception {
        Fixture fixture = new Fixture();
        try {
            fixture.start();
            fixture.context.rejectCommit.set(true);
            DefaultSpeechHandle handle = runningHandle("rejected", 1);
            SpeechRequest request = new SpeechRequest("rejected", 0, true, 1);

            fixture.engine.executeSpeech(handle, request, CancellationToken.none());

            assertThat(handle.state()).isEqualTo(State.INTERRUPTED);
            assertThat(handle.isDone()).isTrue();
            assertThat(handle.error()).isEmpty();
            assertThat(handle.awaitDone()).isCompleted();
            assertThat(handle.awaitPlayout()).isCompleted();
            assertThat(fixture.context.messages).isEmpty();
            assertThat(fixture.speechRuns()).isEmpty();
            assertThat(fixture.activeSpeech()).isNull();
            assertThat(fixture.activePolicy()).isNull();
        } finally {
            fixture.close();
        }
    }

    private static DefaultSpeechHandle runningHandle(String id, long generation) {
        DefaultSpeechHandle handle = new DefaultSpeechHandle(id, 0, true, generation, () -> { });
        assertThat(handle.accept()).isTrue();
        assertThat(handle.authorize()).isTrue();
        assertThat(handle.markRunning()).isTrue();
        return handle;
    }

    private static void awaitMapContains(Map<Long, ?> map, long key) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (System.nanoTime() < deadline) {
            if (map.containsKey(key)) {
                return;
            }
            Thread.onSpinWait();
        }
        throw new AssertionError("Timed out waiting for speech run registration");
    }

    private static final class Fixture implements AutoCloseable {
        private final SessionLoop loop = new SessionLoop("engine-startup-race-test");
        private final EventDispatcher events = new EventDispatcher("engine-startup-race-events");
        private final TaskGroup tasks = new TaskGroup("engine-startup-race-tasks");
        private final AgentSession session = new AgentSession(SessionOptions.builder()
                .turnMode(TurnMode.MANUAL).build());
        private final Agent agent = Agent.builder().build();
        private final FakeContext context = new FakeContext(loop, events, agent);
        private final PipelineEngine engine = new PipelineEngine(
                SessionOptions.builder().turnMode(TurnMode.MANUAL).build(),
                tasks,
                session,
                new ConcurrentHashMap<>(),
                turn -> { });
        private Fixture() {
        }

        private void start() {
            loop.submit(() -> {
                engine.start(context, agent, null, null, context.textOutput);
                return null;
            }).join();
        }

        @SuppressWarnings("unchecked")
        private Map<Long, Object> speechRuns() {
            try {
                Field field = PipelineEngine.class.getDeclaredField("speechRuns");
                field.setAccessible(true);
                return (ConcurrentHashMap<Long, Object>) field.get(engine);
            } catch (ReflectiveOperationException failure) {
                throw new AssertionError(failure);
            }
        }

        private Object activeSpeech() {
            try {
                Field field = PipelineEngine.class.getDeclaredField("activeSpeech");
                field.setAccessible(true);
                AtomicReference<?> reference = (AtomicReference<?>) field.get(engine);
                return reference.get();
            } catch (ReflectiveOperationException failure) {
                throw new AssertionError(failure);
            }
        }

        private Object activePolicy() {
            try {
                Field field = PipelineEngine.class.getDeclaredField("activePolicy");
                field.setAccessible(true);
                return field.get(engine);
            } catch (ReflectiveOperationException failure) {
                throw new AssertionError(failure);
            }
        }

        @Override
        public void close() throws Exception {
            try {
                loop.submit(() -> {
                    engine.close();
                    return null;
                }).join();
            } catch (IllegalStateException ignored) {
                engine.close();
            }
            tasks.closeAndAwait(Duration.ofSeconds(1));
            events.close();
            loop.close();
            loop.awaitTermination(Duration.ofSeconds(1));
            session.close();
            session.closed().get(1, TimeUnit.SECONDS);
        }
    }

    /** Minimal loop-backed engine context with observable state and commit rejection. */
    private static final class FakeContext implements TurnEngine.Context {
        private final SessionLoop loop;
        private final EventDispatcher events;
        private final Agent agent;
        private final AtomicBoolean current = new AtomicBoolean(true);
        private final AtomicBoolean rejectCommit = new AtomicBoolean();
        private final List<ChatMessage> messages = new CopyOnWriteArrayList<>();
        private final List<AgentState> states = new CopyOnWriteArrayList<>();
        private final ImmediateOutput textOutput = new ImmediateOutput();

        private FakeContext(SessionLoop loop, EventDispatcher events, Agent agent) {
            this.loop = loop;
            this.events = events;
            this.agent = agent;
        }

        @Override
        public SessionLoop loop() {
            return loop;
        }

        @Override
        public EventDispatcher events() {
            return events;
        }

        @Override
        public Agent agent() {
            return agent;
        }

        @Override
        public ChatContext chatContext() {
            return ChatContext.of(messages);
        }

        @Override
        public long activityGeneration() {
            return 1;
        }

        @Override
        public boolean isCurrent(long activityGeneration, long speechGeneration) {
            return current.get() && activityGeneration == 1;
        }

        @Override
        public void transitionAgentState(
                AgentState state, long activityGeneration, long speechGeneration) {
            if (isCurrent(activityGeneration, speechGeneration)) {
                states.add(state);
            }
        }

        @Override
        public void transitionUserState(UserState state) {
        }

        @Override
        public boolean commitUserMessage(ChatMessage message, long activityGeneration) {
            if (!isCurrent(activityGeneration, 0)) {
                return false;
            }
            messages.add(message);
            return true;
        }

        @Override
        public boolean commitAssistantMessage(
                DefaultSpeechHandle handle, SpeechRequest request, ChatMessage message) {
            if (rejectCommit.get()
                    || !isCurrent(request.activityGeneration(), handle.generation())) {
                return false;
            }
            messages.add(message);
            return true;
        }
    }

    /** Captures direct text without introducing any asynchronous output barrier. */
    private static final class ImmediateOutput implements TextOutput {
        private final List<String> texts = new CopyOnWriteArrayList<>();

        @Override
        public CompletableFuture<Void> sendText(String text) {
            texts.add(text);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> sendTranscription(String text, boolean finalTranscript) {
            return sendText(text);
        }

        @Override
        public void close() {
        }
    }
}
