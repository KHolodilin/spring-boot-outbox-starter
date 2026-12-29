package com.kholodilin.outbox.worker;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.kholodilin.outbox.channel.DefaultOutboxChannel;
import com.kholodilin.outbox.channel.OutboxChannelProperties;
import com.kholodilin.outbox.metrics.OutboxMetrics;
import com.kholodilin.outbox.model.OutboxRecord;
import com.kholodilin.outbox.spi.OutboxDispatchQueue;
import com.kholodilin.outbox.spi.OutboxSink;
import com.kholodilin.outbox.spi.OutboxStore;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class RecoveryWorkerTest {

    @Test
    void disabledRecoveryIsNoOp() {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, null, props(false));
        RecoveryWorker worker = new RecoveryWorker(channel, "inst", OutboxMetrics.noop());

        assertThat(worker.recover()).isZero();
        verify(store, never()).claimRecoverableIds(anyInt(), anyString(), any());
    }

    @Test
    void claimsClearsLeaseAndOffers() {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        OutboxSink sink = mock(OutboxSink.class);

        when(store.claimRecoverableIds(anyInt(), anyString(), any())).thenReturn(List.of(1L, 2L));
        when(store.findByIds(anyList())).thenReturn(List.of(record(1L, "A"), record(2L, "B")));
        when(queue.offer(1L)).thenReturn(true);
        when(queue.offer(2L)).thenReturn(true);

        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, sink, props(true));
        RecoveryWorker worker = new RecoveryWorker(channel, "inst", OutboxMetrics.noop());

        assertThat(worker.recover()).isEqualTo(2);
        verify(store).clearLease(List.of(1L, 2L));
        verify(queue).offer(1L);
        verify(queue).offer(2L);
        verify(sink, never()).publish(anyList());
    }

    @Test
    void providedMetricsCountSuccessfulOffers() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(store.claimRecoverableIds(anyInt(), anyString(), any())).thenReturn(List.of(1L, 2L));
        when(store.findByIds(anyList())).thenReturn(List.of(record(1L, "A"), record(2L, "B")));
        when(queue.offer(1L)).thenReturn(true);
        when(queue.offer(2L)).thenReturn(true);

        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, null, props(true));
        RecoveryWorker worker = new RecoveryWorker(channel, "inst", new OutboxMetrics(registry));

        assertThat(worker.recover()).isEqualTo(2);
        assertThat(registry.find("outbox.recovery")
                        .tag("eventType", "A")
                        .counter()
                        .count())
                .isEqualTo(1.0);
        assertThat(registry.find("outbox.recovery")
                        .tag("eventType", "B")
                        .counter()
                        .count())
                .isEqualTo(1.0);
    }

    @Test
    void nullMetricsStillRecovers() {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(store.claimRecoverableIds(anyInt(), anyString(), any())).thenReturn(List.of(1L));
        when(store.findByIds(anyList())).thenReturn(List.of(record(1L, "A")));
        when(queue.offer(1L)).thenReturn(true);

        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, null, props(true));
        RecoveryWorker worker = new RecoveryWorker(channel, "inst", null);

        assertThat(worker.recover()).isEqualTo(1);
    }

    @Test
    void emptyClaimReturnsZero() {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(store.claimRecoverableIds(anyInt(), anyString(), any())).thenReturn(List.of());

        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, null, props(true));
        RecoveryWorker worker = new RecoveryWorker(channel, "inst", null);

        assertThat(worker.recover()).isZero();
        verify(store, never()).clearLease(anyList());
    }

    @Test
    void countsOnlySuccessfulOffers() {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(store.claimRecoverableIds(anyInt(), anyString(), any())).thenReturn(List.of(1L, 2L));
        when(store.findByIds(anyList())).thenReturn(List.of(record(1L, "A"), record(2L, "B")));
        when(queue.offer(1L)).thenReturn(true);
        when(queue.offer(2L)).thenReturn(false);

        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, null, props(true));
        RecoveryWorker worker = new RecoveryWorker(channel, "inst", OutboxMetrics.noop());

        assertThat(worker.recover()).isEqualTo(1);
    }

    @Test
    void startAndCloseAreIdempotent() {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(store.claimRecoverableIds(anyInt(), anyString(), any())).thenReturn(List.of());

        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, null, props(true));
        RecoveryWorker worker = new RecoveryWorker(channel, "inst", OutboxMetrics.noop());
        worker.start();
        worker.start();
        worker.close();
        worker.close();
    }

    @Test
    void startIsNoOpWhenRecoveryDisabled() {
        DefaultOutboxChannel channel = new DefaultOutboxChannel(
                "default", mock(OutboxStore.class), mock(OutboxDispatchQueue.class), null, props(false));
        RecoveryWorker worker = new RecoveryWorker(channel, "inst", OutboxMetrics.noop());
        worker.start();
        worker.close();
    }

    @Test
    void schedulerSwallowsRecoverFailures() throws Exception {
        OutboxStore store = mock(OutboxStore.class);
        CountDownLatch called = new CountDownLatch(1);
        when(store.claimRecoverableIds(anyInt(), anyString(), any())).thenAnswer(invocation -> {
            called.countDown();
            throw new RuntimeException("db down");
        });

        DefaultOutboxChannel channel = new DefaultOutboxChannel(
                "default", store, mock(OutboxDispatchQueue.class), null, props(true, Duration.ofMillis(1)));
        RecoveryWorker worker = new RecoveryWorker(channel, "inst", OutboxMetrics.noop());
        try {
            assertThatCode(worker::start).doesNotThrowAnyException();
            assertThat(called.await(3, TimeUnit.SECONDS)).isTrue();
        } finally {
            assertThatCode(worker::close).doesNotThrowAnyException();
        }
    }

    @Test
    void startRunsDaemonThreadAndCloseAllowsRestart() throws Exception {
        OutboxStore store = mock(OutboxStore.class);
        AtomicInteger claims = new AtomicInteger();
        AtomicReference<Thread> recoveryThread = new AtomicReference<>();
        CountDownLatch firstClaim = new CountDownLatch(1);
        CountDownLatch resumed = new CountDownLatch(1);
        when(store.claimRecoverableIds(anyInt(), anyString(), any())).thenAnswer(invocation -> {
            recoveryThread.compareAndSet(null, Thread.currentThread());
            int n = claims.incrementAndGet();
            if (n == 1) {
                firstClaim.countDown();
            } else {
                resumed.countDown();
            }
            return List.of();
        });

        DefaultOutboxChannel channel = new DefaultOutboxChannel(
                "default", store, mock(OutboxDispatchQueue.class), null, props(true, Duration.ofMillis(1)));
        RecoveryWorker worker = new RecoveryWorker(channel, "inst", OutboxMetrics.noop());
        try {
            worker.start();
            assertThat(firstClaim.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(recoveryThread.get().getName()).isEqualTo("outbox-recovery-default");
            assertThat(recoveryThread.get().isDaemon()).isTrue();
            worker.close();
            worker.start();
            assertThat(resumed.await(3, TimeUnit.SECONDS)).isTrue();
        } finally {
            worker.close();
        }
    }

    private static OutboxRecord record(long id, String type) {
        return new OutboxRecord("default", id, type, "a", "p", "{}", Map.of(), null, 0, Instant.now());
    }

    private static OutboxChannelProperties props(boolean recoveryEnabled) {
        return props(recoveryEnabled, Duration.ofSeconds(10));
    }

    private static OutboxChannelProperties props(boolean recoveryEnabled, Duration recoveryInterval) {
        return new OutboxChannelProperties(
                "default",
                "outbox_events",
                OutboxChannelProperties.SchemaMode.NONE,
                OutboxChannelProperties.QueueType.MEMORY,
                100,
                10,
                Duration.ofMillis(10),
                0.8,
                "outbox:",
                true,
                Duration.ofSeconds(30),
                5,
                recoveryEnabled,
                recoveryInterval,
                500);
    }
}
