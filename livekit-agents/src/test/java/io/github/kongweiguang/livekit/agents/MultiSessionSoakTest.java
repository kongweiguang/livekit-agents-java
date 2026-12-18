/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.AgentHandoffItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.ChatMessage;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallItem;
import io.github.kongweiguang.livekit.agents.chat.ChatItem.FunctionCallOutputItem;
import io.github.kongweiguang.livekit.agents.chat.ChatRole;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(60)
class MultiSessionSoakTest {
    private static final int SESSION_COUNT = 16;

    @Test
    void sixteenConcurrentSessionsIsolateTurnsToolsBargeInHandoffAndCloseCleanly()
            throws Exception {
        List<PipelineLoadHarness> harnesses = new ArrayList<>();
        for (int index = 0; index < SESSION_COUNT; index++) {
            harnesses.add(new PipelineLoadHarness(index));
        }
        List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());
        List<Thread> drivers = new ArrayList<>();
        for (PipelineLoadHarness harness : harnesses) {
            Thread driver = Thread.ofPlatform()
                    .name("soak-driver-" + harness.index())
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
            driver.join(TimeUnit.SECONDS.toMillis(40));
            assertThat(driver.isAlive())
                    .as("soak driver %s must finish", driver.getName())
                    .isFalse();
        }
        assertThat(failures).as("soak driver failures").isEmpty();

        List<String> allTags = harnesses.stream().map(PipelineLoadHarness::tag).toList();
        for (PipelineLoadHarness harness : harnesses) {
            verifySession(harness, allTags);
        }
    }

    private static void verifySession(PipelineLoadHarness harness, List<String> allTags) {
        String tag = harness.tag();
        AgentSession session = harness.session();
        assertThat(session.state()).as("state after close for %s", tag)
                .isEqualTo(AgentState.CLOSED);
        assertThat(session.closed().isDone()).as("closed future for %s", tag).isTrue();

        List<SessionEvent> events = harness.events();
        assertThat(events)
                .as("no session errors for %s", tag)
                .noneMatch(SessionEvent.ErrorOccurred.class::isInstance);
        assertThat(events.stream().filter(SessionEvent.SessionClosed.class::isInstance).count())
                .as("exactly one SessionClosed for %s", tag)
                .isEqualTo(1);
        assertThat(events.stream()
                        .filter(SessionEvent.AgentStateChanged.class::isInstance)
                        .map(SessionEvent.AgentStateChanged.class::cast)
                        .map(SessionEvent.AgentStateChanged::state)
                        .toList())
                .as("final state event for %s", tag)
                .endsWith(AgentState.CLOSED);

        List<SpeechHandle> handles = harness.handles();
        assertThat(handles).as("speech handles for %s", tag).hasSize(6);
        int interrupted = 0;
        for (SpeechHandle handle : handles) {
            assertThat(handle.isDone()).as("handle done for %s", tag).isTrue();
            assertThat(handle.awaitDone().isDone()).as("awaitDone for %s", tag).isTrue();
            assertThat(handle.error()).as("handle error for %s", tag).isEmpty();
            boolean normal = !handle.isInterrupted();
            int terminalStates = (handle.isInterrupted() ? 1 : 0)
                    + (handle.error().isPresent() ? 1 : 0)
                    + (normal ? 1 : 0);
            assertThat(terminalStates)
                    .as("speech handle reaches exactly one terminal state for %s", tag)
                    .isEqualTo(1);
            if (handle.isInterrupted()) {
                interrupted++;
            }
        }
        assertThat(interrupted)
                .as("barge-in and handoff interrupt exactly two speeches for %s", tag)
                .isEqualTo(2);

        ChatContextSnapshot history = ChatContextSnapshot.of(session.chatContext());
        assertThat(history.userContents()).as("user turns for %s", tag).containsExactly(
                "turn " + tag + " one",
                "TOOLS " + tag,
                "SLOW " + tag + " first",
                "AFTER " + tag + " second",
                "HANDOFF " + tag,
                "turn " + tag + " two");
        assertThat(history.assistantContents()).as("assistant replies for %s", tag)
                .containsExactly(
                        "echo: turn " + tag + " one",
                        "tools finished for TOOLS " + tag,
                        "echo: AFTER " + tag + " second",
                        "echo: turn " + tag + " two");
        assertThat(history.functionCallNames()).as("tool calls for %s", tag)
                .containsExactly("parallelA", "parallelB", "handoff");
        assertThat(history.functionCallOutputs()).as("tool outputs for %s", tag)
                .containsExactly(
                        "A:" + tag,
                        "B:" + tag,
                        "handoff-msg reason-" + tag);
        assertThat(history.handoffs()).as("handoff marker for %s", tag)
                .containsExactly(new AgentHandoffItem(
                        "main-" + tag, "specialist-" + tag));

        List<SessionEvent.FunctionToolsExecuted> toolEvents = events.stream()
                .filter(SessionEvent.FunctionToolsExecuted.class::isInstance)
                .map(SessionEvent.FunctionToolsExecuted.class::cast)
                .toList();
        assertThat(toolEvents)
                .extracting(event -> event.executions().size())
                .as("tool execution batches for %s", tag)
                .containsExactly(2, 1);

        List<SessionEvent.UserInputTranscribed> transcripts = events.stream()
                .filter(SessionEvent.UserInputTranscribed.class::isInstance)
                .map(SessionEvent.UserInputTranscribed.class::cast)
                .filter(SessionEvent.UserInputTranscribed::finalTranscript)
                .toList();
        assertThat(transcripts)
                .extracting(SessionEvent.UserInputTranscribed::text)
                .as("final transcripts for %s", tag)
                .containsExactlyElementsOf(history.userContents());

        List<String> otherTags = allTags.stream()
                .filter(other -> !other.equals(tag))
                .toList();
        List<String> historyStrings = history.allStrings();
        assertThat(historyStrings).anyMatch(value -> value.contains(tag));
        for (String value : historyStrings) {
            for (String otherTag : otherTags) {
                assertThat(value)
                        .as("history leakage from %s into %s", otherTag, tag)
                        .doesNotContain(otherTag);
            }
        }
        for (SessionEvent event : events) {
            String rendered = String.valueOf(event);
            for (String otherTag : otherTags) {
                assertThat(rendered)
                        .as("event leakage from %s into %s", otherTag, tag)
                        .doesNotContain(otherTag);
            }
        }
    }

    private record ChatContextSnapshot(
            List<ChatMessage> messages,
            List<FunctionCallItem> calls,
            List<FunctionCallOutputItem> outputs,
            List<AgentHandoffItem> handoffItems) {

        private static ChatContextSnapshot of(ChatContext context) {
            List<ChatMessage> messages = new ArrayList<>();
            List<FunctionCallItem> calls = new ArrayList<>();
            List<FunctionCallOutputItem> outputs = new ArrayList<>();
            List<AgentHandoffItem> handoffItems = new ArrayList<>();
            for (ChatItem item : context.items()) {
                if (item instanceof ChatMessage message) {
                    messages.add(message);
                } else if (item instanceof FunctionCallItem call) {
                    calls.add(call);
                } else if (item instanceof FunctionCallOutputItem output) {
                    outputs.add(output);
                } else if (item instanceof AgentHandoffItem handoff) {
                    handoffItems.add(handoff);
                }
            }
            return new ChatContextSnapshot(messages, calls, outputs, handoffItems);
        }

        private List<String> userContents() {
            return messages.stream()
                    .filter(message -> message.role() == ChatRole.USER)
                    .map(ChatMessage::content)
                    .toList();
        }

        private List<String> assistantContents() {
            return messages.stream()
                    .filter(message -> message.role() == ChatRole.ASSISTANT)
                    .map(ChatMessage::content)
                    .toList();
        }

        private List<String> functionCallNames() {
            return calls.stream().map(FunctionCallItem::name).toList();
        }

        private List<String> functionCallOutputs() {
            return outputs.stream().map(FunctionCallOutputItem::output).toList();
        }

        private List<AgentHandoffItem> handoffs() {
            return List.copyOf(handoffItems);
        }

        private List<String> allStrings() {
            List<String> values = new ArrayList<>();
            for (ChatMessage message : messages) {
                values.add(message.content());
            }
            for (FunctionCallItem call : calls) {
                values.add(call.callId());
                values.add(call.name());
                values.add(call.argumentsJson());
            }
            for (FunctionCallOutputItem output : outputs) {
                values.add(output.callId());
                values.add(output.output());
            }
            for (AgentHandoffItem handoff : handoffItems) {
                values.add(handoff.fromAgentId());
                values.add(handoff.toAgentId());
                values.add(handoff.message());
            }
            return values;
        }
    }
}
