/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static io.github.kongweiguang.livekit.agents.testing.SessionTestSupport.*;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.AgentState;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.SpeechHandle;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class AgentSessionLifecycleTest {

    @Test
    void manualTextOnlySessionRunsHooksSpeechRepliesAndImmutableHistory() throws Exception {
        AgentSession session = new AgentSession(manualOptions());
        EventRecorder events = new EventRecorder();
        session.onEvent(events);
        ImmediateTextOutput output = new ImmediateTextOutput();
        AtomicReference<Thread> hookThread = new AtomicReference<>();
        Agent agent = Agent.builder()
                .chatContext(ChatContext.of(List.of(ChatMessage.system("system"))))
                .onEnter(context -> {
                    hookThread.set(Thread.currentThread());
                    context.userdata().put("entered", true);
                    context.session().say("welcome").awaitDone().join();
                })
                .build();

        session.start(agent, null, null, output).join();

        assertThat(hookThread.get().isVirtual()).isTrue();
        assertThat(hookThread.get()).isNotEqualTo(Thread.currentThread());
        assertThat(session.state()).isEqualTo(AgentState.LISTENING);
        assertThat(session.userdata()).containsEntry("entered", true);
        assertThat(output.texts()).containsExactly("welcome");
        assertThat(contents(session.chatContext())).containsExactly("system", "welcome");
        events.await(SessionEvent.SpeechCreated.class);

        SpeechHandle reply = session.generateReply("hello");
        reply.awaitDone().join();
        reply.awaitPlayout().join();

        assertThat(reply.isDone()).isTrue();
        assertThat(reply.isInterrupted()).isFalse();
        assertThat(output.texts()).containsExactly("welcome", "hello");
        assertThat(roles(session.chatContext())).containsExactly(
                ChatRole.SYSTEM, ChatRole.ASSISTANT, ChatRole.USER, ChatRole.ASSISTANT);
        assertThat(contents(session.chatContext())).containsExactly(
                "system", "welcome", "hello", "hello");
        assertThat(session.state()).isEqualTo(AgentState.LISTENING);

        session.close();
        session.close();
        events.await(SessionEvent.SessionClosed.class);
        assertThat(session.state()).isEqualTo(AgentState.CLOSED);
        assertThat(session.closed()).isCompleted();
        assertThat(output.closed()).isTrue();
    }

    @Test
    void onEnterFailureIsContainedAndEmittedWithoutCorruptingTheSession() throws Exception {
        AgentSession session = new AgentSession(manualOptions());
        EventRecorder events = new EventRecorder();
        session.onEvent(events);
        IllegalStateException failure = new IllegalStateException("expected onEnter failure");
        Agent agent = Agent.builder()
                .onEnter(context -> {
                    throw failure;
                })
                .build();

        session.start(agent, null, null, new ImmediateTextOutput()).join();
        SessionEvent.ErrorOccurred error = events.await(SessionEvent.ErrorOccurred.class);
        session.say("alive").awaitDone().join();

        assertThat(error.error()).isSameAs(failure);
        assertThat(session.state()).isEqualTo(AgentState.LISTENING);
        session.close();
    }

    @Test
    void concurrentStartHasExactlyOneWinner() throws Exception {
        AgentSession session = new AgentSession(manualOptions());
        int callers = 12;
        CountDownLatch ready = new CountDownLatch(callers);
        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(callers);
        Queue<Boolean> outcomes = new ConcurrentLinkedQueue<>();
        Agent agent = Agent.builder().build();
        for (int i = 0; i < callers; i++) {
            Thread.ofVirtual().start(() -> {
                ready.countDown();
                awaitUninterruptibly(gate);
                try {
                    session.start(agent, null, null, null).join();
                    outcomes.add(true);
                } catch (IllegalStateException expected) {
                    outcomes.add(false);
                } finally {
                    done.countDown();
                }
            });
        }
        assertThat(ready.await(1, TimeUnit.SECONDS)).isTrue();
        gate.countDown();
        assertThat(done.await(1, TimeUnit.SECONDS)).isTrue();

        assertThat(outcomes).containsOnlyOnce(true);
        assertThat(outcomes).hasSize(callers);
        assertThatThrownBy(() -> session.start(agent, null, null, null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("already started");
        session.close();
    }

    @Test
    void concurrentSayAndGenerateReplyPreserveSnapshotsAndTerminalHandles() throws Exception {
        AgentSession session = new AgentSession(manualOptions());
        ImmediateTextOutput output = new ImmediateTextOutput();
        session.start(Agent.builder().build(), null, null, output).join();
        ChatContext initial = session.chatContext();
        int operations = 8;
        int callers = operations * 2;
        CountDownLatch ready = new CountDownLatch(callers);
        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(callers);
        Queue<SpeechHandle> handles = new ConcurrentLinkedQueue<>();
        Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
        for (int i = 0; i < callers; i++) {
            int index = i;
            Thread.ofVirtual().start(() -> {
                ready.countDown();
                awaitUninterruptibly(gate);
                try {
                    SpeechHandle handle = index % 2 == 0
                            ? session.say("say-" + index)
                            : session.generateReply("user-" + index);
                    handles.add(handle);
                    session.userdata().put("key-" + index, index);
                } catch (Throwable failure) {
                    failures.add(failure);
                } finally {
                    done.countDown();
                }
            });
        }
        assertThat(ready.await(1, TimeUnit.SECONDS)).isTrue();
        gate.countDown();
        assertThat(done.await(1, TimeUnit.SECONDS)).isTrue();

        assertThat(failures).isEmpty();
        assertThat(handles).hasSize(callers);
        for (SpeechHandle handle : handles) {
            handle.awaitDone().join();
            assertThat(handle.isDone()).isTrue();
        }
        assertThat(initial.items()).isEmpty();
        assertThat(session.chatContext().items()).hasSize(operations * 3);
        assertThat(session.chatContext().items().stream()
                .filter(ChatMessage.class::isInstance)
                .map(ChatMessage.class::cast)
                .filter(message -> message.role() == ChatRole.USER))
                .hasSize(operations);
        assertThat(output.texts()).hasSize(callers);
        assertThat(session.userdata()).hasSize(callers);
        session.close();
    }

    @Test
    void handoffOrdersHooksAndRejectsStaleActivityCompletion() throws Exception {
        AgentSession session = new AgentSession(manualOptions());
        BlockingTextOutput output = new BlockingTextOutput("old");
        List<String> order = new CopyOnWriteArrayList<>();
        Agent oldAgent = Agent.builder()
                .onEnter(context -> order.add("old-enter"))
                .onExit(context -> order.add("old-exit"))
                .build();
        Agent newAgent = Agent.builder()
                .onEnter(context -> {
                    order.add("new-enter");
                    context.session().say("new").awaitDone().join();
                })
                .build();
        session.start(oldAgent, null, null, output).join();
        SpeechHandle oldSpeech = session.say("old");
        assertThat(output.sendStarted.await(1, TimeUnit.SECONDS)).isTrue();

        session.updateAgent(newAgent).join();
        oldSpeech.awaitDone().join();

        assertThat(oldSpeech.isInterrupted()).isTrue();
        assertThat(order).containsExactly("old-enter", "old-exit", "new-enter");
        assertThat(contents(session.chatContext())).contains("new").doesNotContain("old");
        output.unblock();
        session.say("marker").awaitDone().join();
        assertThat(contents(session.chatContext())).contains("new", "marker").doesNotContain("old");
        session.close();
    }

    @Test
    void staleSpeechCompletionCannotCommitAfterPreemption() throws Exception {
        AgentSession session = new AgentSession(manualOptions());
        BlockingTextOutput output = new BlockingTextOutput("old");
        session.start(Agent.builder().build(), null, null, output).join();
        SpeechHandle oldSpeech = session.say("old", 1, true);
        assertThat(output.sendStarted.await(1, TimeUnit.SECONDS)).isTrue();

        SpeechHandle high = session.say("high", 10, true);
        oldSpeech.awaitDone().join();
        high.awaitDone().join();
        output.unblock();
        session.say("marker").awaitDone().join();

        assertThat(oldSpeech.isInterrupted()).isTrue();
        assertThat(high.isInterrupted()).isFalse();
        assertThat(contents(session.chatContext())).contains("high", "marker").doesNotContain("old");
        session.close();
    }

    @Test
    void listenerFailuresAreIsolatedAndSlowListenersNeverBlockTheLoop() throws Exception {
        AgentSession session = new AgentSession(manualOptions());
        EventRecorder events = new EventRecorder();
        session.onEvent(event -> {
            throw new IllegalArgumentException("expected listener failure");
        });
        session.onEvent(events);
        CountDownLatch slowEntered = new CountDownLatch(1);
        CountDownLatch releaseSlow = new CountDownLatch(1);
        session.onEvent(event -> {
            if (event instanceof SessionEvent.SpeechCreated) {
                slowEntered.countDown();
                awaitUninterruptibly(releaseSlow);
            }
        });
        session.start(Agent.builder().build(), null, null, new ImmediateTextOutput()).join();
        events.await(SessionEvent.AgentStateChanged.class);

        session.say("first");
        assertThat(slowEntered.await(1, TimeUnit.SECONDS)).isTrue();
        SpeechHandle second = session.say("second");
        second.awaitDone().join();
        assertThat(second.isDone()).isTrue();
        releaseSlow.countDown();
        session.close();
    }

    @Test
    void concurrentInterruptHandoffRepliesAndClosePreserveTerminalInvariants() throws Exception {
        AgentSession session = new AgentSession(manualOptions());
        EventRecorder events = new EventRecorder();
        session.onEvent(events);
        BlockingTextOutput output = new BlockingTextOutput("old");
        session.start(Agent.builder().build(), null, null, output).join();
        ChatContext initial = session.chatContext();
        SpeechHandle oldSpeech = session.say("old", 0, true);
        assertThat(output.sendStarted.await(1, TimeUnit.SECONDS)).isTrue();
        SpeechHandle pending = session.say("pending", -1, true);
        Queue<SpeechHandle> handles = new ConcurrentLinkedQueue<>();
        Queue<Throwable> failures = new ConcurrentLinkedQueue<>();
        int callers = 12;
        CountDownLatch ready = new CountDownLatch(callers);
        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(callers);
        for (int i = 0; i < callers; i++) {
            int operation = i;
            Thread.ofVirtual().start(() -> {
                ready.countDown();
                awaitUninterruptibly(gate);
                try {
                    switch (operation) {
                        case 0, 1, 2 -> session.interrupt().join();
                        case 3 -> session.updateAgent(Agent.builder().build()).join();
                        case 4, 5, 6 -> handles.add(session.say("during-" + operation, 5, true));
                        case 7, 8 -> handles.add(session.generateReply("user-" + operation));
                        default -> session.close();
                    }
                } catch (Throwable failure) {
                    failures.add(failure);
                } finally {
                    done.countDown();
                }
            });
        }
        assertThat(ready.await(1, TimeUnit.SECONDS)).isTrue();
        gate.countDown();
        assertThat(done.await(1, TimeUnit.SECONDS)).isTrue();
        session.closed().join();
        output.unblock();

        for (SpeechHandle handle : handles) {
            handle.awaitDone().handle((ignored, failure) -> null).join();
            assertThat(handle.isDone()).isTrue();
        }
        oldSpeech.awaitDone().join();
        pending.awaitDone().handle((ignored, failure) -> null).join();
        events.await(SessionEvent.SessionClosed.class);

        assertThat(oldSpeech.isInterrupted()).isTrue();
        assertThat(pending.isDone()).isTrue();
        assertThat(failures).allMatch(failure -> failure instanceof IllegalStateException
                || failure instanceof CancellationException);
        assertThat(initial.items()).isEmpty();
        assertThat(contents(session.chatContext())).doesNotContain("old");
        assertThat(events.all().stream().filter(SessionEvent.SessionClosed.class::isInstance))
                .hasSize(1);
        assertThat(session.state()).isEqualTo(AgentState.CLOSED);
    }

    @Test
    void closeFromOwnedHookAndConcurrentCloseAreIdempotent() throws Exception {
        AgentSession hookClosed = new AgentSession(manualOptions());
        Agent closingAgent = Agent.builder()
                .onEnter(context -> context.session().close())
                .build();
        hookClosed.start(closingAgent, null, null, null).join();
        hookClosed.closed().join();
        hookClosed.close();
        assertThat(hookClosed.state()).isEqualTo(AgentState.CLOSED);

        AgentSession session = new AgentSession(manualOptions());
        EventRecorder events = new EventRecorder();
        session.onEvent(events);
        session.start(Agent.builder().build(), null, null, null).join();
        int callers = 12;
        CountDownLatch ready = new CountDownLatch(callers);
        CountDownLatch gate = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(callers);
        for (int i = 0; i < callers; i++) {
            Thread.ofVirtual().start(() -> {
                ready.countDown();
                awaitUninterruptibly(gate);
                session.close();
                done.countDown();
            });
        }
        assertThat(ready.await(1, TimeUnit.SECONDS)).isTrue();
        gate.countDown();
        assertThat(done.await(1, TimeUnit.SECONDS)).isTrue();
        session.closed().join();
        events.await(SessionEvent.SessionClosed.class);

        assertThat(events.all().stream().filter(SessionEvent.SessionClosed.class::isInstance))
                .hasSize(1);
        assertThatThrownBy(() -> session.start(Agent.builder().build(), null, null, null))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("closed");
    }

}
