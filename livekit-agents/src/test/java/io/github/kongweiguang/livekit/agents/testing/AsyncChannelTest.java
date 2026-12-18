/*
 * @author kongweiguang
 */
package io.github.kongweiguang.livekit.agents.testing;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.kongweiguang.livekit.agents.CancellationToken;
import io.github.kongweiguang.livekit.agents.internal.concurrent.AsyncChannel;
import io.github.kongweiguang.livekit.agents.model.AsyncStream;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(5)
class AsyncChannelTest {

    @Test
    void boundedChannelAppliesBackpressureAndPreservesFifo() throws Exception {
        AsyncChannel<Integer> channel = new AsyncChannel<>(1);
        CancellationToken.Source cancellation = CancellationToken.source();
        channel.send(1, CancellationToken.none());
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Void> blocked = CompletableFuture.runAsync(() -> {
            started.countDown();
            channel.send(2, cancellation);
        });

        assertThat(started.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(blocked).isNotDone();
        assertThat(channel.trySend(3)).isFalse();
        assertThat(channel.next()).contains(1);
        blocked.join();
        assertThat(channel.next()).contains(2);

        channel.complete();
        assertThat(channel.next()).isEmpty();
        assertThat(channel.isEnded()).isTrue();
    }

    @Test
    void cancellationWakesBlockedProducer() throws Exception {
        AsyncChannel<Integer> channel = new AsyncChannel<>(1);
        CancellationToken.Source cancellation = CancellationToken.source();
        channel.send(1, CancellationToken.none());
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Void> producer = CompletableFuture.runAsync(() -> {
            started.countDown();
            channel.send(2, cancellation);
        });
        assertThat(started.await(1, TimeUnit.SECONDS)).isTrue();

        cancellation.cancel();

        assertThatThrownBy(producer::join)
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(CancellationException.class);
        assertThat(channel.next()).contains(1);
        channel.abort();
    }

    @Test
    void abortWakesBlockedConsumerAndClearsBufferedItems() throws Exception {
        AsyncChannel<Integer> channel = new AsyncChannel<>(2);
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Optional<Integer>> consumer = CompletableFuture.supplyAsync(() -> {
            started.countDown();
            return channel.next();
        });
        assertThat(started.await(1, TimeUnit.SECONDS)).isTrue();

        channel.abort();

        assertThatThrownBy(consumer::join)
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(CancellationException.class);
        assertThat(channel.isEnded()).isTrue();
        assertThatThrownBy(channel::next).isInstanceOf(CancellationException.class);
        assertThat(channel.trySend(2)).isFalse();

        AsyncChannel<Integer> buffered = new AsyncChannel<>(1);
        buffered.trySend(1);
        buffered.abort();
        assertThat(buffered.isEnded()).isTrue();
        assertThatThrownBy(buffered::next).isInstanceOf(CancellationException.class);
    }

    @Test
    void completeDrainsBufferedItemsBeforeEosEvenWhenFull() {
        AsyncChannel<Integer> channel = new AsyncChannel<>(2);
        channel.trySend(1);
        channel.trySend(2);

        channel.complete();
        channel.complete();

        assertThat(channel.isEnded()).isFalse();
        assertThat(channel.next()).contains(1);
        assertThat(channel.next()).contains(2);
        assertThat(channel.next()).isEmpty();
        assertThat(channel.isEnded()).isTrue();
        assertThatThrownBy(() -> channel.send(3, CancellationToken.none()))
                .isInstanceOf(IllegalStateException.class);
    }

    @Test
    void failureDrainsBufferedItemsBeforeThrowingTerminalCause() {
        AsyncChannel<String> channel = new AsyncChannel<>(1);
        IllegalArgumentException failure = new IllegalArgumentException("expected");
        channel.trySend("buffered");

        channel.fail(failure);
        channel.complete();

        assertThat(channel.next()).contains("buffered");
        assertThat(channel.isEnded()).isTrue();
        assertThatThrownBy(channel::next)
                .isInstanceOf(CompletionException.class)
                .hasCause(failure);
    }

    @Test
    void terminalFailureWakesProducerWhenBufferIsFull() throws Exception {
        AsyncChannel<Integer> channel = new AsyncChannel<>(1);
        CancellationToken.Source cancellation = CancellationToken.source();
        channel.send(1, CancellationToken.none());
        CountDownLatch started = new CountDownLatch(1);
        CompletableFuture<Void> producer = CompletableFuture.runAsync(() -> {
            started.countDown();
            channel.send(2, cancellation);
        });
        assertThat(started.await(1, TimeUnit.SECONDS)).isTrue();

        channel.fail(new IllegalStateException("expected"));

        assertThatThrownBy(producer::join)
                .isInstanceOf(CompletionException.class)
                .hasRootCauseInstanceOf(IllegalStateException.class);
        assertThat(channel.next()).contains(1);
        assertThatThrownBy(channel::next).isInstanceOf(CompletionException.class);
    }

    @Test
    void pollHonorsZeroAndFinishedStreamsWithoutBlocking() {
        AsyncChannel<Integer> channel = new AsyncChannel<>(1);

        assertThat(channel.poll(Duration.ZERO)).isEmpty();
        channel.trySend(4);
        assertThat(channel.poll(Duration.ZERO)).contains(4);
        channel.complete();
        assertThat(channel.poll(Duration.ofDays(1))).isEmpty();
        assertThatThrownBy(() -> channel.poll(Duration.ofNanos(-1)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void hugePollTimeoutSaturatesInsteadOfOverflowing() {
        AsyncStream.Channel<String> channel = AsyncStream.channel(1);
        Duration huge = Duration.ofDays(1_000_000);

        assertThat(channel.trySend("item")).isTrue();
        assertThat(channel.poll(huge)).contains("item");
        channel.complete();
        assertThat(channel.poll(huge)).isEmpty();
    }

    @Test
    void cancelledWokenProducerDoesNotStrandPeerProducer() throws Exception {
        AsyncStream.Channel<Integer> channel = AsyncStream.channel(1);
        assertThat(channel.trySend(1)).isTrue();
        CancellationToken.Source firstToken = CancellationToken.source();
        CancellationToken.Source secondToken = CancellationToken.source();
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch secondStarted = new CountDownLatch(1);
        Thread first = Thread.ofVirtual().name("channel-first").start(() -> {
            firstStarted.countDown();
            try {
                channel.send(2, firstToken);
            } catch (Throwable failure) {
                firstFailure.set(failure);
            }
        });
        Thread second = Thread.ofVirtual().name("channel-second").start(() -> {
            secondStarted.countDown();
            channel.send(3, secondToken);
        });
        assertThat(firstStarted.await(1, TimeUnit.SECONDS)).isTrue();
        assertThat(secondStarted.await(1, TimeUnit.SECONDS)).isTrue();
        awaitWaiting(first);
        awaitWaiting(second);

        firstToken.cancel();
        first.join(TimeUnit.SECONDS.toMillis(3));
        assertThat(first.isAlive()).isFalse();
        assertThat(firstFailure.get()).isInstanceOf(CancellationException.class);
        assertThat(channel.next()).contains(1);
        second.join(TimeUnit.SECONDS.toMillis(3));
        assertThat(second.isAlive()).isFalse();
        assertThat(channel.next()).contains(3);
        channel.complete();
        assertThat(channel.next()).isEmpty();
    }

    private static void awaitWaiting(Thread thread) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (thread.getState() != Thread.State.WAITING && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertThat(thread.getState()).isEqualTo(Thread.State.WAITING);
    }
}
