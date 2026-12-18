/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class CancellationTokenTest {

    @Test
    void noneNeverCancelsAndIgnoresRegistrations() {
        CancellationToken token = CancellationToken.none();
        AtomicInteger calls = new AtomicInteger();

        CancellationToken.Registration registration = token.onCancel(calls::incrementAndGet);
        registration.close();
        token.throwIfCancelled();

        assertThat(token.isCancelled()).isFalse();
        assertThat(calls).hasValue(0);
        assertThat(token).isSameAs(CancellationToken.none());
    }

    @Test
    void cancelIsIdempotentAndRunsClaimedListenersOnce() {
        CancellationToken.Source source = CancellationToken.source();
        AtomicInteger calls = new AtomicInteger();
        source.onCancel(calls::incrementAndGet);

        source.cancel();
        source.cancel();

        assertThat(source.token().isCancelled()).isTrue();
        assertThat(calls).hasValue(1);
        assertThatThrownBy(source.token()::throwIfCancelled)
                .isInstanceOf(CancellationException.class);
    }

    @Test
    void closingRegistrationSuppressesFutureCallback() {
        CancellationToken.Source source = new CancellationToken.Source();
        AtomicInteger calls = new AtomicInteger();
        CancellationToken.Registration registration = source.onCancel(calls::incrementAndGet);

        registration.close();
        registration.close();
        source.cancel();

        assertThat(calls).hasValue(0);
    }

    @Test
    void lateListenerRunsImmediatelyAndRegistrationCloseIsHarmless() {
        CancellationToken.Source source = CancellationToken.source();
        source.cancel();
        AtomicInteger calls = new AtomicInteger();

        CancellationToken.Registration registration = source.onCancel(calls::incrementAndGet);
        registration.close();

        assertThat(calls).hasValue(1);
    }

    @Test
    void listenerFailuresDoNotSkipRemainingListeners() {
        CancellationToken.Source source = CancellationToken.source();
        AtomicInteger calls = new AtomicInteger();
        source.onCancel(() -> {
            throw new IllegalStateException("expected");
        });
        source.onCancel(() -> {
            throw new AssertionError("expected");
        });
        source.onCancel(calls::incrementAndGet);

        assertThatCode(source::cancel).doesNotThrowAnyException();
        assertThat(calls).hasValue(1);
    }

    @Test
    void manyRegistrationsHaveOneTerminalNotification() {
        CancellationToken.Source source = CancellationToken.source();
        AtomicInteger calls = new AtomicInteger();
        for (int i = 0; i < 100; i++) {
            source.onCancel(calls::incrementAndGet);
        }

        source.cancel();
        source.cancel();

        assertThat(calls).hasValue(100);
    }
}
