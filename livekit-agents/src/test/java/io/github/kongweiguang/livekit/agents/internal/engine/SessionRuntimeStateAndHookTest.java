/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.internal.engine;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.internal.concurrent.EventDispatcher;
import io.github.kongweiguang.livekit.agents.internal.concurrent.SessionLoop;
import io.github.kongweiguang.livekit.agents.internal.concurrent.TaskGroup;
import io.github.kongweiguang.livekit.agents.internal.engine.AgentHookExecutor.HookOutcome;
import io.github.kongweiguang.livekit.agents.internal.engine.SessionRuntimeState.HandoffSnapshot;
import io.github.kongweiguang.livekit.agents.internal.engine.TurnEngine.CommittedTurn;
import io.github.kongweiguang.livekit.agents.internal.speech.DefaultSpeechHandle;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechRequest;
import io.github.kongweiguang.livekit.agents.internal.speech.SpeechScheduler;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.StopResponseException;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

/** Deterministic regression tests for B24, B25, and B26 in runtime state and hook execution. */
@Timeout(10)
class SessionRuntimeStateAndHookTest {
    private SessionLoop loop;
    private EventDispatcher events;
    private TaskGroup tasks;
    private StubEngine engine;
    private SpeechScheduler scheduler;
    private SessionRuntimeState runtimeState;

    @BeforeEach
    void setUp() {
        loop = new SessionLoop("runtime-state-hook-test");
        events = new EventDispatcher("runtime-state-hook-events");
        tasks = new TaskGroup("runtime-state-hook-tasks");
        engine = new StubEngine();
        scheduler = new SpeechScheduler(loop, tasks, engine);
        runtimeState = new SessionRuntimeState(loop, events, scheduler);
    }

    @AfterEach
    void tearDown() {
        engine.releaseSpeech();
        if (loop != null) {
            try {
                loop.submit(() -> {
                    scheduler.close();
                    return null;
                }).join();
            } catch (RuntimeException ignored) {
                // Loop may already be closed.
            }
        }
        if (tasks != null) {
            tasks.closeAndAwait(Duration.ofSeconds(1));
        }
        if (loop != null) {
            loop.close();
            loop.awaitTermination(Duration.ofSeconds(1));
        }
        if (events != null) {
            events.close();
            events.awaitTermination(Duration.ofSeconds(1));
        }
    }

    @Test
    void restoreHandoffSnapshotDoesNotRestoreStaleSpeakingWhenNoSpeechIsActive() throws Exception {
        Agent agentA = Agent.builder().id("agent-a").build();
        Agent agentB = Agent.builder().id("agent-b").build();
        CopyOnWriteArrayList<AgentState> emittedStates = new CopyOnWriteArrayList<>();
        CountDownLatch listeningAfterRollback = new CountDownLatch(1);
        events.onEvent(event -> {
            if (event instanceof SessionEvent.AgentStateChanged stateChanged) {
                emittedStates.add(stateChanged.state());
                if (emittedStates.size() >= 2 && stateChanged.state() == AgentState.LISTENING) {
                    listeningAfterRollback.countDown();
                }
            }
        });

        loop.submit(() -> {
            runtimeState.start(agentA);
            runtimeState.setAgentState(AgentState.SPEAKING);
            HandoffSnapshot snapshot = runtimeState.snapshotForHandoff();
            assertThat(snapshot.state()).isEqualTo(AgentState.SPEAKING);

            runtimeState.beginHandoff();
            long handoffGen = runtimeState.nextActivityGeneration();
            runtimeState.completeHandoff(agentB, "agent-a", "handoff", handoffGen);

            /*
             * Even when live state is still SPEAKING when rollback executes, no active speech exists
             * on the scheduler, so restoreHandoffSnapshot must transition to LISTENING instead of
             * keeping stale SPEAKING.
             */
            runtimeState.restoreHandoffSnapshot(snapshot);
            assertThat(runtimeState.agent()).isSameAs(agentA);
            assertThat(runtimeState.state()).isEqualTo(AgentState.LISTENING);
            return null;
        }).join();

        assertThat(listeningAfterRollback.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(emittedStates).containsExactly(AgentState.SPEAKING, AgentState.LISTENING);
        assertThat(runtimeState.state()).isEqualTo(AgentState.LISTENING);
    }

    @Test
    void restoreHandoffSnapshotPreservesSpeakingWhenActiveSpeechIsStillRunning() throws Exception {
        Agent agentA = Agent.builder().id("agent-a").build();
        Agent agentB = Agent.builder().id("agent-b").build();

        DefaultSpeechHandle activeHandle = loop.submit(() -> {
            runtimeState.start(agentA);
            runtimeState.setAgentState(AgentState.SPEAKING);
            return scheduler.schedule(new SpeechRequest("active", 0, true));
        }).join();
        assertThat(engine.speechStarted.await(1, TimeUnit.SECONDS)).isTrue();

        loop.submit(() -> {
            HandoffSnapshot snapshot = runtimeState.snapshotForHandoff();
            runtimeState.beginHandoff();
            runtimeState.completeHandoff(
                    agentB, "agent-a", "", runtimeState.nextActivityGeneration());
            runtimeState.setAgentState(AgentState.LISTENING);
            runtimeState.restoreHandoffSnapshot(snapshot);

            assertThat(runtimeState.agent()).isSameAs(agentA);
            assertThat(runtimeState.state()).isEqualTo(AgentState.SPEAKING);
            return null;
        }).join();

        engine.releaseSpeech();
        activeHandle.awaitDone().get(1, TimeUnit.SECONDS);
    }

    @Test
    void restoreHandoffSnapshotAdvancesActivityGenerationMonotonicallyNeverReusingOldGeneration() {
        Agent agentA = Agent.builder().id("agent-a").build();
        Agent agentB = Agent.builder().id("agent-b").build();
        Agent agentC = Agent.builder().id("agent-c").build();

        loop.submit(() -> {
            long gen1 = runtimeState.start(agentA);
            assertThat(gen1).isEqualTo(1L);
            HandoffSnapshot snapshot = runtimeState.snapshotForHandoff();

            runtimeState.beginHandoff();
            long gen2 = runtimeState.completeHandoff(
                    agentB, "agent-a", "to-b", runtimeState.nextActivityGeneration());
            assertThat(gen2).isEqualTo(2L);
            assertThat(runtimeState.matchesHandoff(agentB, gen2)).isTrue();

            runtimeState.restoreHandoffSnapshot(snapshot);
            long gen3 = runtimeState.activityGeneration();
            assertThat(gen3).isGreaterThan(gen2);
            assertThat(gen3).isEqualTo(3L);
            assertThat(runtimeState.agent()).isSameAs(agentA);
            assertThat(runtimeState.matchesHandoff(agentA, gen1)).isFalse();
            assertThat(runtimeState.matchesHandoff(agentB, gen2)).isFalse();
            assertThat(runtimeState.matchesHandoff(agentA, gen3)).isTrue();

            /* Stale generation callbacks cannot mutate history after rollback. */
            assertThat(runtimeState.commitUserMessage(ChatMessage.user("stale-1"), gen1)).isFalse();
            assertThat(runtimeState.commitUserMessage(ChatMessage.user("stale-2"), gen2)).isFalse();
            assertThat(runtimeState.commitUserMessage(ChatMessage.user("live-3"), gen3)).isTrue();

            /* Subsequent handoff advances beyond gen3 and never reuses gen2. */
            long gen4 = runtimeState.completeHandoff(
                    agentC, "agent-a", "to-c", runtimeState.nextActivityGeneration());
            assertThat(gen4).isGreaterThan(gen3);
            assertThat(gen4).isEqualTo(4L);
            return null;
        }).join();
    }

    @Test
    void invokeUserTurnSerializesAdjacentHooksByTurnIdAndOrder() throws Exception {
        AgentSession session = new AgentSession(SessionOptions.builder().build());
        Map<String, Object> userdata = new ConcurrentHashMap<>();
        AgentHookExecutor executor = new AgentHookExecutor(session, tasks, events, userdata);

        CountDownLatch turn1Entered = new CountDownLatch(1);
        CountDownLatch turn1Release = new CountDownLatch(1);
        CountDownLatch turn2Entered = new CountDownLatch(1);
        List<String> hookExecutionOrder = new CopyOnWriteArrayList<>();
        List<String> futureCompletionOrder = new CopyOnWriteArrayList<>();

        Agent hookAgent = Agent.builder()
                .id("hook-agent")
                .onUserTurnCompleted((context, chatContext, message) -> {
                    hookExecutionOrder.add(message.content());
                    if ("turn-1".equals(message.content())) {
                        turn1Entered.countDown();
                        try {
                            assertThat(turn1Release.await(3, TimeUnit.SECONDS)).isTrue();
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new RuntimeException(interrupted);
                        }
                    } else if ("turn-2".equals(message.content())) {
                        turn2Entered.countDown();
                    }
                })
                .build();
        Agent noHookAgent = Agent.builder().id("no-hook-agent").build();

        CommittedTurn turn1 = new CommittedTurn(
                hookAgent, ChatMessage.user("turn-1"), ChatContext.empty(), 1L, 1L);
        CommittedTurn turn2 = new CommittedTurn(
                hookAgent, ChatMessage.user("turn-2"), ChatContext.empty(), 1L, 2L);
        CommittedTurn turn3 = new CommittedTurn(
                noHookAgent, ChatMessage.user("turn-3"), ChatContext.empty(), 1L, 3L);

        CompletableFuture<HookOutcome> future1 = executor.invokeUserTurn(turn1);
        future1.whenComplete((outcome, failure) -> futureCompletionOrder.add("turn-1:" + outcome));
        assertThat(turn1Entered.await(1, TimeUnit.SECONDS)).isTrue();

        CompletableFuture<HookOutcome> future2 = executor.invokeUserTurn(turn2);
        future2.whenComplete((outcome, failure) -> futureCompletionOrder.add("turn-2:" + outcome));
        CompletableFuture<HookOutcome> future3 = executor.invokeUserTurn(turn3);
        future3.whenComplete((outcome, failure) -> futureCompletionOrder.add("turn-3:" + outcome));

        assertThat(turn2Entered.getCount()).isEqualTo(1);
        assertThat(future1).isNotDone();
        assertThat(future2).isNotDone();
        assertThat(future3).isNotDone();
        assertThat(hookExecutionOrder).containsExactly("turn-1");

        turn1Release.countDown();

        assertThat(future1.get(3, TimeUnit.SECONDS)).isEqualTo(HookOutcome.PROCEED);
        assertThat(future2.get(3, TimeUnit.SECONDS)).isEqualTo(HookOutcome.PROCEED);
        assertThat(future3.get(3, TimeUnit.SECONDS)).isEqualTo(HookOutcome.PROCEED);
        assertThat(turn2Entered.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(hookExecutionOrder).containsExactly("turn-1", "turn-2");
        assertThat(futureCompletionOrder).containsExactly(
                "turn-1:PROCEED", "turn-2:PROCEED", "turn-3:PROCEED");
        session.close();
    }

    @Test
    void invokeUserTurnContinuesSerialQueueWhenPreviousHookThrowsOrStops() throws Exception {
        AgentSession session = new AgentSession(SessionOptions.builder().build());
        Map<String, Object> userdata = new ConcurrentHashMap<>();
        AgentHookExecutor executor = new AgentHookExecutor(session, tasks, events, userdata);

        CountDownLatch turn1Entered = new CountDownLatch(1);
        CountDownLatch turn1Release = new CountDownLatch(1);
        List<String> executed = new CopyOnWriteArrayList<>();

        Agent agent = Agent.builder()
                .id("mixed-hook-agent")
                .onUserTurnCompleted((context, chatContext, message) -> {
                    executed.add(message.content());
                    switch (message.content()) {
                        case "stop" -> {
                            turn1Entered.countDown();
                            try {
                                assertThat(turn1Release.await(3, TimeUnit.SECONDS)).isTrue();
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                            }
                            throw new StopResponseException();
                        }
                        case "boom" -> throw new IllegalStateException("hook failed");
                        default -> { }
                    }
                })
                .build();

        CompletableFuture<HookOutcome> f1 = executor.invokeUserTurn(new CommittedTurn(
                agent, ChatMessage.user("stop"), ChatContext.empty(), 1L, 1L));
        assertThat(turn1Entered.await(1, TimeUnit.SECONDS)).isTrue();
        CompletableFuture<HookOutcome> f2 = executor.invokeUserTurn(new CommittedTurn(
                agent, ChatMessage.user("boom"), ChatContext.empty(), 1L, 2L));
        CompletableFuture<HookOutcome> f3 = executor.invokeUserTurn(new CommittedTurn(
                agent, ChatMessage.user("ok"), ChatContext.empty(), 1L, 3L));

        assertThat(executed).containsExactly("stop");
        turn1Release.countDown();

        assertThat(f1.get(3, TimeUnit.SECONDS)).isEqualTo(HookOutcome.STOP);
        assertThat(f2.get(3, TimeUnit.SECONDS)).isEqualTo(HookOutcome.STOP);
        assertThat(f3.get(3, TimeUnit.SECONDS)).isEqualTo(HookOutcome.PROCEED);
        assertThat(executed).containsExactly("stop", "boom", "ok");
        session.close();
    }

    private static final class StubEngine implements TurnEngine {
        private final CountDownLatch speechStarted = new CountDownLatch(1);
        private final CountDownLatch speechRelease = new CountDownLatch(1);

        private void releaseSpeech() {
            speechRelease.countDown();
        }

        @Override
        public void start(
                Context context,
                Agent agent,
                AudioInput audioInput,
                AudioOutput audioOutput,
                TextOutput textOutput) {
        }

        @Override
        public void executeSpeech(
                DefaultSpeechHandle handle,
                SpeechRequest request,
                CancellationToken cancellationToken) {
            speechStarted.countDown();
            boolean waiting = true;
            while (waiting) {
                try {
                    speechRelease.await();
                    waiting = false;
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }

        @Override
        public void interruptActiveSpeech(
                DefaultSpeechHandle handle,
                SpeechRequest request,
                CancellationToken cancellationToken) {
        }

        @Override
        public void onUserTextInput(String text) {
        }

        @Override
        public CommittedTurn commitUserTurn() {
            return null;
        }

        @Override
        public void clearUserTurn() {
        }

        @Override
        public void onAgentChanged(Agent agent, long activityGeneration) {
        }

        @Override
        public void close() {
        }
    }
}
