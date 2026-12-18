/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.kongweiguang.livekit.agents.Agent;
import io.github.kongweiguang.livekit.agents.AgentContext;
import io.github.kongweiguang.livekit.agents.AgentSession;
import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.SessionEvent;
import io.github.kongweiguang.livekit.agents.SessionOptions;
import io.github.kongweiguang.livekit.agents.SpeechHandle;
import io.github.kongweiguang.livekit.agents.chat.ChatContext;
import io.github.kongweiguang.livekit.agents.chat.ChatItem;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import io.github.kongweiguang.livekit.agents.model.Llm;
import io.github.kongweiguang.livekit.agents.model.SentenceTokenizer;
import io.github.kongweiguang.livekit.agents.model.SpeculativeLlm;
import io.github.kongweiguang.livekit.agents.model.Stt;
import io.github.kongweiguang.livekit.agents.model.Tts;
import io.github.kongweiguang.livekit.agents.model.TurnDetector;
import io.github.kongweiguang.livekit.agents.model.Vad;
import io.github.kongweiguang.livekit.agents.roomio.RoomOptions;
import io.github.kongweiguang.livekit.agents.voice.AudioInput;
import io.github.kongweiguang.livekit.agents.voice.AudioOutput;
import io.github.kongweiguang.livekit.agents.voice.EndpointingOptions;
import io.github.kongweiguang.livekit.agents.voice.InterruptionOptions;
import io.github.kongweiguang.livekit.agents.voice.TextOutput;
import io.github.kongweiguang.livekit.agents.voice.TurnHandlingOptions;
import io.github.kongweiguang.livekit.agents.voice.TurnMode;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class PublicApiContainmentTest {

    @Test
    void publicSignaturesContainNoJacksonOrInternalTypes() {
        List<Class<?>> types = publicTypes(List.of(
                Agent.class,
                AgentContext.class,
                AgentSession.class,
                CancellationToken.class,
                SessionEvent.class,
                SessionOptions.class,
                SpeechHandle.class,
                AsyncStream.class,
                Vad.class,
                Stt.class,
                Llm.class,
                SpeculativeLlm.class,
                Tts.class,
                TurnDetector.class,
                SentenceTokenizer.class,
                ChatContext.class,
                ChatItem.class,
                RoomOptions.class,
                TurnHandlingOptions.class,
                EndpointingOptions.class,
                InterruptionOptions.class,
                TurnMode.class,
                AudioInput.class,
                AudioOutput.class,
                TextOutput.class));

        for (Class<?> type : types) {
            for (Method method : type.getMethods()) {
                assertClean(method.getGenericReturnType().getTypeName(), type, method);
                for (Class<?> parameter : method.getParameterTypes()) {
                    assertClean(parameter.getTypeName(), type, method);
                }
                for (java.lang.reflect.Type parameter : method.getGenericParameterTypes()) {
                    assertClean(parameter.getTypeName(), type, method);
                }
            }
            for (Constructor<?> constructor : type.getConstructors()) {
                for (java.lang.reflect.Type parameter : constructor.getGenericParameterTypes()) {
                    assertClean(parameter.getTypeName(), type, constructor);
                }
            }
            for (Field field : type.getFields()) {
                assertClean(field.getGenericType().getTypeName(), type, field);
            }
        }
    }

    @Test
    void modelSpisOnlyReferenceRtcAudioFrame() {
        List<Class<?>> types = publicTypes(List.of(
                AsyncStream.class,
                Vad.class,
                Stt.class,
                Llm.class,
                SpeculativeLlm.class,
                Tts.class,
                TurnDetector.class,
                SentenceTokenizer.class));

        for (Class<?> type : types) {
            for (Method method : type.getMethods()) {
                assertRtcBoundary(method.getGenericReturnType().getTypeName(), type, method);
                for (java.lang.reflect.Type parameter : method.getGenericParameterTypes()) {
                    assertRtcBoundary(parameter.getTypeName(), type, method);
                }
            }
            for (Constructor<?> constructor : type.getConstructors()) {
                for (java.lang.reflect.Type parameter : constructor.getGenericParameterTypes()) {
                    assertRtcBoundary(parameter.getTypeName(), type, constructor);
                }
            }
        }
    }

    private static List<Class<?>> publicTypes(List<Class<?>> roots) {
        List<Class<?>> result = new ArrayList<>();
        roots.forEach(root -> collectPublicType(root, result));
        return result;
    }

    private static void collectPublicType(Class<?> type, List<Class<?>> result) {
        if (result.contains(type)) {
            return;
        }
        result.add(type);
        for (Class<?> nested : type.getDeclaredClasses()) {
            if (Modifier.isPublic(nested.getModifiers())) {
                collectPublicType(nested, result);
            }
        }
    }

    private static void assertClean(String typeName, Class<?> owner, Object member) {
        assertThat(typeName)
                .as("%s on %s", member, owner.getName())
                .doesNotContain("com.fasterxml.jackson")
                .doesNotContain("io.github.kongweiguang.livekit.agents.internal");
    }

    private static void assertRtcBoundary(String typeName, Class<?> owner, Object member) {
        if (typeName.contains("io.github.kongweiguang.livekit.rtc.")) {
            assertThat(typeName)
                    .as("%s on %s", member, owner.getName())
                    .contains("io.github.kongweiguang.livekit.rtc.audio.AudioFrame")
                    .doesNotContain("io.github.kongweiguang.livekit.rtc.Room")
                    .doesNotContain("io.github.kongweiguang.livekit.rtc.participant");
        }
    }
}
