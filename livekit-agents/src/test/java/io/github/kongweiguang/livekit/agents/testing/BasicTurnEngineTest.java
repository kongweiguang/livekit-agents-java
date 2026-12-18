/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.UserState;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.internal.concurrent.EventDispatcher;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.engine.BasicTurnEngine;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle.State;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class BasicTurnEngineTest {
    private SessionLoop loop;
    private EventDispatcher events;
    private BasicTurnEngine engine;
    private FakeContext context;
    private RecordingOutput output;

    @BeforeEach
    void setUp() {
        loop = new SessionLoop("basic-engine-test", SessionLoopTest.fakeTimers(new FakeClock()));
        events = new EventDispatcher("basic-engine-events");
        engine = new BasicTurnEngine();
        context = new FakeContext(loop, events);
        output = new RecordingOutput();
        Agent agent = Agent.builder().build();
        loop.submit(() -> {
            engine.start(context, agent, null, null, output);
            return null;
        }).join();
    }

    @AfterEach
    void tearDown() {
        engine.close();
        events.close();
        loop.close();
        loop.awaitTermination(Duration.ofSeconds(1));
    }

    @Test
    void successfulSpeechCommitsAndTransitionsBeforeHandleCompletion() {
        DefaultSpeechHandle handle = runningHandle();

        engine.executeSpeech(handle, request(), CancellationToken.none());
        assertThat(handle.complete()).isTrue();
        handle.awaitDone().join();

        assertThat(output.texts).containsExactly("hello");
        assertThat(context.messages).containsExactly(ChatMessage.assistant("hello"));
        assertThat(context.states).containsExactly(AgentState.SPEAKING, AgentState.LISTENING);
        assertThat(handle.state()).isEqualTo(State.COMPLETED);
    }

    @Test
    void staleSpeechBeforeSpeakingIsInterruptedNotCompleted() {
        context.current.set(false);
        DefaultSpeechHandle handle = runningHandle();

        engine.executeSpeech(handle, request(), CancellationToken.none());

        assertThat(handle.state()).isEqualTo(State.INTERRUPTED);
        assertThat(handle.awaitDone()).isCompleted();
        assertThat(output.texts).isEmpty();
        assertThat(context.messages).isEmpty();
        assertThat(context.states).isEmpty();
    }

    @Test
    void rejectedHistoryCommitIsInterruptedInsteadOfReportedAsSuccess() {
        context.rejectCommit.set(true);
        DefaultSpeechHandle handle = runningHandle();

        engine.executeSpeech(handle, request(), CancellationToken.none());

        assertThat(handle.state()).isEqualTo(State.INTERRUPTED);
        assertThat(output.texts).containsExactly("hello");
        assertThat(context.messages).isEmpty();
        assertThat(context.states).containsExactly(AgentState.SPEAKING, AgentState.LISTENING);
    }

    /** Creates a handle in the same accepted/running state used by the scheduler. */
    private static DefaultSpeechHandle runningHandle() {
        DefaultSpeechHandle handle = new DefaultSpeechHandle("test", 0, true);
        assertThat(handle.accept()).isTrue();
        assertThat(handle.authorize()).isTrue();
        assertThat(handle.markRunning()).isTrue();
        return handle;
    }

    /** Uses generation zero for the isolated handle and one for the current activity. */
    private static SpeechRequest request() {
        return new SpeechRequest("hello", 0, true, 1);
    }

    /** Loop-backed context with independently controllable currency and commit rejection. */
    private static final class FakeContext implements TurnEngine.Context {
        private final SessionLoop loop;
        private final EventDispatcher events;
        private final Agent agent = Agent.builder().build();
        private final AtomicBoolean current = new AtomicBoolean(true);
        private final AtomicBoolean rejectCommit = new AtomicBoolean();
        private final List<AgentState> states = new CopyOnWriteArrayList<>();
        private final List<ChatMessage> messages = new CopyOnWriteArrayList<>();

        private FakeContext(SessionLoop loop, EventDispatcher events) {
            this.loop = loop;
            this.events = events;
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
            return current.get() && activityGeneration == 1 && speechGeneration == 0;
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
            return false;
        }

        @Override
        public boolean commitAssistantMessage(
                DefaultSpeechHandle handle, SpeechRequest request, ChatMessage message) {
            if (rejectCommit.get() || !isCurrent(request.activityGeneration(), handle.generation())) {
                return false;
            }
            messages.add(message);
            return true;
        }
    }

    /** Immediate text output that records the exact engine-facing call sequence. */
    private static final class RecordingOutput implements TextOutput {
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
