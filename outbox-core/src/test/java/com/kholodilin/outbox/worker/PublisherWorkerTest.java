package com.kholodilin.outbox.worker;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import com.kholodilin.outbox.channel.DefaultOutboxChannel;
import com.kholodilin.outbox.channel.OutboxChannelProperties;
import com.kholodilin.outbox.metrics.OutboxMetrics;
import com.kholodilin.outbox.model.OutboxPublishResult;
import com.kholodilin.outbox.model.OutboxRecord;
import com.kholodilin.outbox.model.OutboxStatus;
import com.kholodilin.outbox.spi.OutboxDispatchQueue;
import com.kholodilin.outbox.spi.OutboxSink;
import com.kholodilin.outbox.spi.OutboxStore;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class PublisherWorkerTest {

    @Test
    void publishesAndMarksSent() throws Exception {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        OutboxSink sink = mock(OutboxSink.class);

        OutboxRecord record =
                new OutboxRecord("default", 1L, "ORDER_CREATED", "a1", "p1", "{}", Map.of(), null, 0, Instant.now());

        when(queue.poll(any())).thenReturn(1L);
        when(queue.drain(anyInt())).thenReturn(List.of());
        when(store.claimByIds(anyList(), anyString(), any())).thenReturn(List.of(record));
        when(sink.publish(anyList())).thenReturn(new OutboxPublishResult.AllSucceeded());

        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, sink, props(5));
        PublisherWorker worker = new PublisherWorker(channel, "inst-1", OutboxMetrics.noop());
        worker.processOnce();

        verify(store).markSent(eq(List.of(1L)), any(Instant.class));
        verify(queue).acknowledge(List.of(1L));
    }

    @Test
    void marksDeadAfterMaxRetries() throws Exception {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        OutboxSink sink = mock(OutboxSink.class);

        OutboxRecord record =
                new OutboxRecord("default", 7L, "ORDER_CREATED", "a1", "p1", "{}", Map.of(), null, 4, Instant.now());

        when(queue.poll(any())).thenReturn(7L);
        when(queue.drain(anyInt())).thenReturn(List.of());
        when(store.claimByIds(anyList(), anyString(), any())).thenReturn(List.of(record));
        when(sink.publish(anyList())).thenReturn(new OutboxPublishResult.AllFailed(new RuntimeException("boom")));

        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, sink, props(5));
        PublisherWorker worker = new PublisherWorker(channel, "inst-1", OutboxMetrics.noop());
        worker.processOnce();

        verify(store).markFailed(7L, 5, OutboxStatus.DEAD);
    }

    @Test
    void emptyPollIsNoOp() throws Exception {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        OutboxSink sink = mock(OutboxSink.class);
        when(queue.poll(any())).thenReturn(null);

        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, sink, props(5));
        PublisherWorker worker = new PublisherWorker(channel, "inst-1", null);
        worker.processOnce();

        verify(store, never()).claimByIds(anyList(), anyString(), any());
    }

    @Test
    void sinkExceptionMarksFailed() throws Exception {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        OutboxSink sink = mock(OutboxSink.class);

        OutboxRecord record =
                new OutboxRecord("default", 3L, "ORDER_CREATED", "a1", "p1", "{}", Map.of(), null, 0, Instant.now());

        when(queue.poll(any())).thenReturn(3L);
        when(queue.drain(anyInt())).thenReturn(List.of());
        when(store.claimByIds(anyList(), anyString(), any())).thenReturn(List.of(record));
        when(sink.publish(anyList())).thenThrow(new RuntimeException("sink down"));

        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, sink, props(5));
        PublisherWorker worker = new PublisherWorker(channel, "inst-1", OutboxMetrics.noop());
        worker.processOnce();

        verify(store).markFailed(3L, 1, OutboxStatus.FAILED);
        verify(queue).acknowledge(List.of(3L));
    }

    @Test
    void drainsBatchSizeMinusOne() throws Exception {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        OutboxSink sink = mock(OutboxSink.class);
        OutboxRecord first =
                new OutboxRecord("default", 1L, "ORDER_CREATED", "a1", "p1", "{}", Map.of(), null, 0, Instant.now());
        OutboxRecord second =
                new OutboxRecord("default", 2L, "ORDER_CREATED", "a2", "p2", "{}", Map.of(), null, 0, Instant.now());

        when(queue.poll(any())).thenReturn(1L);
        when(queue.drain(9)).thenReturn(List.of(2L));
        when(store.claimByIds(eq(List.of(1L, 2L)), anyString(), any())).thenReturn(List.of(first, second));
        when(sink.publish(anyList())).thenReturn(new OutboxPublishResult.AllSucceeded());

        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, sink, props(5));
        new PublisherWorker(channel, "inst-1", OutboxMetrics.noop()).processOnce();

        verify(queue).drain(9);
        verify(store).markSent(eq(List.of(1L, 2L)), any(Instant.class));
    }

    @Test
    void providedMetricsRecordSuccessPath() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        publishBatch(new OutboxMetrics(registry), new OutboxPublishResult.AllSucceeded(), 50);

        assertThat(counter(registry, "outbox.dequeue")).isEqualTo(2.0);
        assertThat(registry.find("outbox.publish")
                        .tag("result", "success")
                        .counter()
                        .count())
                .isEqualTo(2.0);
        assertPublishDuration(registry);
    }

    @Test
    void providedMetricsRecordFailurePath() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        publishBatch(new OutboxMetrics(registry), new OutboxPublishResult.AllFailed(new RuntimeException("boom")), 50);

        assertThat(counter(registry, "outbox.dequeue")).isEqualTo(2.0);
        assertThat(registry.find("outbox.publish")
                        .tag("result", "failure")
                        .counter()
                        .count())
                .isEqualTo(2.0);
        assertPublishDuration(registry);
    }

    @Test
    void nullMetricsStillPublishes() throws Exception {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        OutboxSink sink = mock(OutboxSink.class);
        OutboxRecord record =
                new OutboxRecord("default", 1L, "ORDER_CREATED", "a1", "p1", "{}", Map.of(), null, 0, Instant.now());

        when(queue.poll(any())).thenReturn(1L);
        when(queue.drain(anyInt())).thenReturn(List.of());
        when(store.claimByIds(anyList(), anyString(), any())).thenReturn(List.of(record));
        when(sink.publish(anyList())).thenReturn(new OutboxPublishResult.AllSucceeded());

        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, sink, props(5));
        new PublisherWorker(channel, "inst-1", null).processOnce();

        verify(store).markSent(eq(List.of(1L)), any(Instant.class));
    }

    private static void publishBatch(OutboxMetrics metrics, OutboxPublishResult result, long sleepMs) throws Exception {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        OutboxSink sink = mock(OutboxSink.class);
        OutboxRecord first =
                new OutboxRecord("default", 1L, "ORDER_CREATED", "a1", "p1", "{}", Map.of(), null, 0, Instant.now());
        OutboxRecord second =
                new OutboxRecord("default", 2L, "ORDER_CREATED", "a2", "p2", "{}", Map.of(), null, 0, Instant.now());

        when(queue.poll(any())).thenReturn(1L);
        when(queue.drain(anyInt())).thenReturn(List.of(2L));
        when(store.claimByIds(anyList(), anyString(), any())).thenReturn(List.of(first, second));
        when(sink.publish(anyList())).thenAnswer(invocation -> {
            Thread.sleep(sleepMs);
            return result;
        });

        DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, sink, props(5));
        new PublisherWorker(channel, "inst-1", metrics).processOnce();
    }

    private static double counter(SimpleMeterRegistry registry, String name) {
        return registry.find(name).counter().count();
    }

    private static void assertPublishDuration(SimpleMeterRegistry registry) {
        Timer timer = registry.find("outbox.publish")
                .tag("channel", "default")
                .tag("eventType", "ORDER_CREATED")
                .timer();
        assertThat(timer).isNotNull();
        assertThat(timer.count()).isEqualTo(2L);
        double totalMs = timer.totalTime(TimeUnit.MILLISECONDS);
        // Two records each record duration/size, so the timer total is the batch duration.
        // Replacing '-' with '+' or '/' with '*' inflates that total far above this bound.
        assertThat(totalMs).isGreaterThan(25.0);
        assertThat(totalMs).isLessThan(150.0);
    }

    private static OutboxChannelProperties props(int maxRetries) {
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
                maxRetries,
                true,
                Duration.ofSeconds(10),
                500);
    }
}
