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
        Fixture fixture = Fixture.single(1L, 0);
        when(fixture.sink.publish(anyList())).thenReturn(new OutboxPublishResult.AllSucceeded());

        fixture.worker(null).processOnce();

        verify(fixture.store).markSent(eq(List.of(1L)), any(Instant.class));
        verify(fixture.queue).acknowledge(List.of(1L));
    }

    @Test
    void marksDeadAfterMaxRetries() throws Exception {
        Fixture fixture = Fixture.single(7L, 4);
        when(fixture.sink.publish(anyList()))
                .thenReturn(new OutboxPublishResult.AllFailed(new RuntimeException("boom")));

        fixture.worker(OutboxMetrics.noop()).processOnce();

        verify(fixture.store).markFailed(7L, 5, OutboxStatus.DEAD);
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
        Fixture fixture = Fixture.single(3L, 0);
        when(fixture.sink.publish(anyList())).thenThrow(new RuntimeException("sink down"));

        fixture.worker(OutboxMetrics.noop()).processOnce();

        verify(fixture.store).markFailed(3L, 1, OutboxStatus.FAILED);
        verify(fixture.queue).acknowledge(List.of(3L));
    }

    @Test
    void providedMetricsRecordSuccessPath() throws Exception {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        publishBatch(new OutboxMetrics(registry), new OutboxPublishResult.AllSucceeded());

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
        publishBatch(new OutboxMetrics(registry), new OutboxPublishResult.AllFailed(new RuntimeException("boom")));

        assertThat(counter(registry, "outbox.dequeue")).isEqualTo(2.0);
        assertThat(registry.find("outbox.publish")
                        .tag("result", "failure")
                        .counter()
                        .count())
                .isEqualTo(2.0);
        assertPublishDuration(registry);
    }

    private static void publishBatch(OutboxMetrics metrics, OutboxPublishResult result) throws Exception {
        Fixture fixture = Fixture.batch();
        when(fixture.sink.publish(anyList())).thenAnswer(invocation -> {
            Thread.sleep(50);
            return result;
        });

        fixture.worker(metrics).processOnce();

        verify(fixture.queue).drain(9);
        verify(fixture.store).claimByIds(eq(List.of(1L, 2L)), eq("inst-1"), any(Instant.class));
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

    private record Fixture(OutboxStore store, OutboxDispatchQueue queue, OutboxSink sink) {

        static Fixture single(long id, int retryCount) throws Exception {
            Fixture fixture = mocks();
            OutboxRecord record = record(id, "ORDER_CREATED", "a1", "p1", retryCount);
            when(fixture.queue.poll(any())).thenReturn(id);
            when(fixture.queue.drain(anyInt())).thenReturn(List.of());
            when(fixture.store.claimByIds(anyList(), anyString(), any())).thenReturn(List.of(record));
            return fixture;
        }

        static Fixture batch() throws Exception {
            Fixture fixture = mocks();
            when(fixture.queue.poll(any())).thenReturn(1L);
            when(fixture.queue.drain(9)).thenReturn(List.of(2L));
            when(fixture.store.claimByIds(eq(List.of(1L, 2L)), anyString(), any()))
                    .thenReturn(List.of(
                            record(1L, "ORDER_CREATED", "a1", "p1", 0), record(2L, "ORDER_CREATED", "a2", "p2", 0)));
            return fixture;
        }

        PublisherWorker worker(OutboxMetrics metrics) {
            DefaultOutboxChannel channel = new DefaultOutboxChannel("default", store, queue, sink, props(5));
            return new PublisherWorker(channel, "inst-1", metrics);
        }

        private static Fixture mocks() {
            return new Fixture(mock(OutboxStore.class), mock(OutboxDispatchQueue.class), mock(OutboxSink.class));
        }

        private static OutboxRecord record(
                long id, String type, String aggregateId, String partitionKey, int retryCount) {
            return new OutboxRecord(
                    "default", id, type, aggregateId, partitionKey, "{}", Map.of(), null, retryCount, Instant.now());
        }
    }
}
