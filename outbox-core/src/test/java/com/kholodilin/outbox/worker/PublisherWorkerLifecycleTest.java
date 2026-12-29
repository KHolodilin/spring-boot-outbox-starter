package com.kholodilin.outbox.worker;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.kholodilin.outbox.channel.DefaultOutboxChannel;
import com.kholodilin.outbox.channel.OutboxChannelProperties;
import com.kholodilin.outbox.metrics.OutboxMetrics;
import com.kholodilin.outbox.model.OutboxPublishResult;
import com.kholodilin.outbox.spi.OutboxDispatchQueue;
import com.kholodilin.outbox.spi.OutboxStore;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class PublisherWorkerLifecycleTest {

    @Test
    void startWithoutSinkFails() {
        DefaultOutboxChannel channel = new DefaultOutboxChannel(
                "default", mock(OutboxStore.class), mock(OutboxDispatchQueue.class), null, props(true));
        PublisherWorker worker = new PublisherWorker(channel, "i", OutboxMetrics.noop());
        assertThatThrownBy(worker::start).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void disabledPublisherDoesNotStart() throws Exception {
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(queue.poll(any())).thenReturn(null);
        DefaultOutboxChannel channel =
                new DefaultOutboxChannel("default", mock(OutboxStore.class), queue, batch -> null, props(false));
        PublisherWorker worker = new PublisherWorker(channel, "i", OutboxMetrics.noop());
        worker.start();
        worker.close();
    }

    @Test
    void reenqueuesWhenClaimEmpty() throws Exception {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(queue.poll(any())).thenReturn(9L);
        when(queue.drain(anyInt())).thenReturn(List.of());
        when(store.claimByIds(any(), any(), any())).thenReturn(List.of());
        when(store.findReenqueueableIds(any())).thenReturn(List.of(9L));

        DefaultOutboxChannel channel = new DefaultOutboxChannel(
                "default", store, queue, batch -> new OutboxPublishResult.AllSucceeded(), props(true));
        PublisherWorker worker = new PublisherWorker(channel, "i", OutboxMetrics.noop());
        worker.processOnce();
        verify(queue).offer(9L);
    }

    @Test
    void startRunsOneLoopAndCloseStopsIt() throws Exception {
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        AtomicInteger polls = new AtomicInteger();
        AtomicReference<Thread> publisherThread = new AtomicReference<>();
        CountDownLatch firstPoll = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        when(queue.poll(any())).thenAnswer(invocation -> {
            publisherThread.compareAndSet(null, Thread.currentThread());
            int n = polls.incrementAndGet();
            if (n == 1) {
                firstPoll.countDown();
                return null;
            }
            release.await();
            return null;
        });

        PublisherWorker worker = worker(queue);
        try {
            worker.start();
            assertThat(firstPoll.await(3, TimeUnit.SECONDS)).isTrue();
            worker.start();
            assertThat(publisherThread.get().getName()).isEqualTo("outbox-publisher-default");
            assertThat(publisherThread.get().isDaemon()).isTrue();
            worker.close();
        } finally {
            release.countDown();
            worker.close();
        }

        publisherThread.get().join(3000);
        assertThat(publisherThread.get().isAlive()).isFalse();
        assertThat(polls.get()).isGreaterThanOrEqualTo(1);
    }

    @Test
    void loopStopsWhenPollIsInterrupted() throws Exception {
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        AtomicInteger polls = new AtomicInteger();
        AtomicReference<Thread> publisherThread = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(1);
        when(queue.poll(any())).thenAnswer(invocation -> {
            publisherThread.set(Thread.currentThread());
            polls.incrementAndGet();
            started.countDown();
            throw new InterruptedException("stop");
        });

        PublisherWorker worker = worker(queue);
        try {
            worker.start();
            assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();
        } finally {
            worker.close();
        }

        publisherThread.get().join(3000);
        assertThat(publisherThread.get().isAlive()).isFalse();
        assertThat(polls.get()).isEqualTo(1);
    }

    @Test
    void loopRestoresInterruptAfterPollInterrupt() throws Exception {
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(queue.poll(any())).thenThrow(new InterruptedException("stop"));
        PublisherWorker worker = worker(queue);

        Field runningField = PublisherWorker.class.getDeclaredField("running");
        runningField.setAccessible(true);
        ((AtomicBoolean) runningField.get(worker)).set(true);

        Method loop = PublisherWorker.class.getDeclaredMethod("loop");
        loop.setAccessible(true);
        Thread.interrupted();
        try {
            loop.invoke(worker);
            assertThat(Thread.currentThread().isInterrupted()).isTrue();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void closeClearsRunningSoStartCanResume() throws Exception {
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        AtomicReference<Thread> publisherThread = new AtomicReference<>();
        CountDownLatch firstPoll = new CountDownLatch(1);
        CountDownLatch resumed = new CountDownLatch(1);
        when(queue.poll(any())).thenAnswer(invocation -> {
            Thread current = Thread.currentThread();
            if (publisherThread.compareAndSet(null, current)) {
                firstPoll.countDown();
            } else if (publisherThread.get() != current) {
                resumed.countDown();
            }
            return null;
        });

        PublisherWorker worker = worker(queue);
        try {
            worker.start();
            assertThat(firstPoll.await(3, TimeUnit.SECONDS)).isTrue();
            Thread firstThread = publisherThread.get();
            worker.close();
            firstThread.join(3000);
            // close() must clear running; otherwise the loop keeps polling after shutdownNow
            // because this mock poll does not throw on interrupt.
            assertThat(firstThread.isAlive()).isFalse();
            worker.start();
            assertThat(resumed.await(3, TimeUnit.SECONDS)).isTrue();
        } finally {
            worker.close();
        }
    }

    @Test
    void loopContinuesAfterTickException() throws Exception {
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        AtomicInteger polls = new AtomicInteger();
        AtomicReference<Thread> publisherThread = new AtomicReference<>();
        CountDownLatch secondPoll = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        when(queue.poll(any())).thenAnswer(invocation -> {
            publisherThread.compareAndSet(null, Thread.currentThread());
            int n = polls.incrementAndGet();
            if (n == 1) {
                throw new RuntimeException("tick failed");
            }
            secondPoll.countDown();
            release.await();
            return null;
        });

        PublisherWorker worker = worker(queue);
        try {
            worker.start();
            assertThat(secondPoll.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(polls.get()).isGreaterThanOrEqualTo(2);
        } finally {
            worker.close();
            release.countDown();
        }

        publisherThread.get().join(3000);
        assertThat(publisherThread.get().isAlive()).isFalse();
    }

    private static PublisherWorker worker(OutboxDispatchQueue queue) {
        DefaultOutboxChannel channel = new DefaultOutboxChannel(
                "default",
                mock(OutboxStore.class),
                queue,
                batch -> new OutboxPublishResult.AllSucceeded(),
                props(true));
        return new PublisherWorker(channel, "i", OutboxMetrics.noop());
    }

    private static OutboxChannelProperties props(boolean publisherEnabled) {
        return new OutboxChannelProperties(
                "default",
                "outbox_events",
                OutboxChannelProperties.SchemaMode.NONE,
                OutboxChannelProperties.QueueType.MEMORY,
                10,
                5,
                Duration.ofMillis(5),
                0.8,
                "outbox:",
                publisherEnabled,
                Duration.ofSeconds(1),
                3,
                false,
                Duration.ofSeconds(10),
                10);
    }
}
