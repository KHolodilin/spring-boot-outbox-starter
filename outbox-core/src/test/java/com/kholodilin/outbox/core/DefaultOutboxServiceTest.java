package com.kholodilin.outbox.core;

import java.time.Duration;
import java.util.Map;

import com.kholodilin.outbox.SimpleOutboxJson;
import com.kholodilin.outbox.channel.DefaultOutboxChannel;
import com.kholodilin.outbox.channel.MapOutboxChannelRegistry;
import com.kholodilin.outbox.channel.OutboxChannelProperties;
import com.kholodilin.outbox.exception.MissingOutboxTransactionException;
import com.kholodilin.outbox.exception.UnknownOutboxChannelException;
import com.kholodilin.outbox.metrics.OutboxMetrics;
import com.kholodilin.outbox.model.OutboxInsert;
import com.kholodilin.outbox.spi.OutboxDispatchQueue;
import com.kholodilin.outbox.spi.OutboxJson;
import com.kholodilin.outbox.spi.OutboxStore;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

class DefaultOutboxServiceTest {

    @AfterEach
    void cleanupTx() {
        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.clear();
        }
    }

    @Test
    void constructorFallsBackToNoopMetricsWhenMetricsIsNull() {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(store.insert(any(OutboxInsert.class))).thenReturn(11L);
        when(queue.offer(11L)).thenReturn(true);

        DefaultOutboxChannel channel =
                new DefaultOutboxChannel("default", store, queue, null, props("default", "outbox_events"));
        DefaultOutboxService service = new DefaultOutboxService(
                new MapOutboxChannelRegistry(Map.of("default", channel)), new SimpleOutboxJson(), null);

        appendAndCommit(service, "ORDER_CREATED");

        verify(queue).offer(11L);
    }

    @Test
    void constructorUsesProvidedMetrics() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(store.insert(any(OutboxInsert.class))).thenReturn(12L);
        when(queue.offer(12L)).thenReturn(true);

        DefaultOutboxChannel channel =
                new DefaultOutboxChannel("default", store, queue, null, props("default", "outbox_events"));
        DefaultOutboxService service = new DefaultOutboxService(
                new MapOutboxChannelRegistry(Map.of("default", channel)),
                new SimpleOutboxJson(),
                new OutboxMetrics(registry));

        appendAndCommit(service, "ORDER_CREATED");

        assertThat(enqueueCount(registry, "default", "ORDER_CREATED")).isEqualTo(1.0);
    }

    @Test
    void appendRequiresTransaction() {
        DefaultOutboxService service = serviceWithDefault();
        assertThatThrownBy(() -> service.eventType("X")
                        .aggregateId("1")
                        .partitionKey("k")
                        .payload("{}")
                        .append())
                .isInstanceOf(MissingOutboxTransactionException.class);
    }

    @Test
    void unknownChannelFailsFast() {
        DefaultOutboxService service = serviceWithDefault();
        assertThatThrownBy(() -> service.channel("nope").eventType("X"))
                .isInstanceOf(UnknownOutboxChannelException.class);
    }

    @Test
    void appendInsertsAndEnqueuesAfterCommit() {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(store.insert(any(OutboxInsert.class))).thenReturn(42L);
        when(queue.offer(42L)).thenReturn(true);

        DefaultOutboxChannel channel =
                new DefaultOutboxChannel("default", store, queue, null, props("default", "outbox_events"));
        DefaultOutboxService service = new DefaultOutboxService(
                new MapOutboxChannelRegistry(Map.of("default", channel)), new SimpleOutboxJson(), OutboxMetrics.noop());

        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);

        long id = service.eventType("ORDER_CREATED")
                .aggregateId("1")
                .partitionKey("c1")
                .payload(Map.of("ok", true))
                .header("correlationId", "corr")
                .append();

        assertThat(id).isEqualTo(42L);
        verify(store).insert(any(OutboxInsert.class));

        TransactionSynchronizationManager.getSynchronizations().forEach(sync -> sync.afterCommit());
        verify(queue).offer(42L);
    }

    @Test
    void appendAcceptsStringPayloadHeadersAndTraceParent() {
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(store.insert(any(OutboxInsert.class))).thenReturn(7L);
        when(queue.offer(7L)).thenReturn(false);

        DefaultOutboxChannel channel =
                new DefaultOutboxChannel("orders", store, queue, null, props("orders", "outbox_events_orders"));
        OutboxJson outboxJson = mock(OutboxJson.class);
        DefaultOutboxService service =
                new DefaultOutboxService(new MapOutboxChannelRegistry(Map.of("orders", channel)), outboxJson, null);

        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);

        long id = service.channel("orders")
                .eventType("PAID")
                .aggregateId("a")
                .partitionKey("k")
                .payload("{\"x\":1}")
                .headers(Map.of("h1", "v1"))
                .headers(null)
                .traceParent("00-trace-01")
                .append();

        assertThat(id).isEqualTo(7L);
        verify(outboxJson, never()).toJson(any());
        ArgumentCaptor<OutboxInsert> insert = ArgumentCaptor.forClass(OutboxInsert.class);
        verify(store).insert(insert.capture());
        assertThat(insert.getValue().headers()).containsEntry("h1", "v1");
        TransactionSynchronizationManager.getSynchronizations().forEach(sync -> sync.afterCommit());
        verify(queue).offer(7L);
    }

    @Test
    void afterCommitIncrementsEnqueueWhenOfferSucceeds() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(store.insert(any(OutboxInsert.class))).thenReturn(21L);
        when(queue.offer(21L)).thenReturn(true);

        DefaultOutboxChannel channel =
                new DefaultOutboxChannel("default", store, queue, null, props("default", "outbox_events"));
        DefaultOutboxService service = new DefaultOutboxService(
                new MapOutboxChannelRegistry(Map.of("default", channel)),
                new SimpleOutboxJson(),
                new OutboxMetrics(registry));

        appendAndCommit(service, "ORDER_CREATED");

        verify(queue).offer(21L);
        assertThat(enqueueCount(registry, "default", "ORDER_CREATED")).isEqualTo(1.0);
    }

    @Test
    void afterCommitSkipsEnqueueWhenOfferFails() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(store.insert(any(OutboxInsert.class))).thenReturn(22L);
        when(queue.offer(22L)).thenReturn(false);

        DefaultOutboxChannel channel =
                new DefaultOutboxChannel("default", store, queue, null, props("default", "outbox_events"));
        DefaultOutboxService service = new DefaultOutboxService(
                new MapOutboxChannelRegistry(Map.of("default", channel)),
                new SimpleOutboxJson(),
                new OutboxMetrics(registry));

        appendAndCommit(service, "ORDER_CREATED");

        verify(queue).offer(22L);
        assertThat(enqueueCount(registry, "default", "ORDER_CREATED")).isEqualTo(0.0);
    }

    @Test
    void successfulOfferIncrementsEnqueueForChannelAndEventType() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxStore store = mock(OutboxStore.class);
        OutboxDispatchQueue queue = mock(OutboxDispatchQueue.class);
        when(store.insert(any(OutboxInsert.class))).thenReturn(31L);
        when(queue.offer(31L)).thenReturn(true);

        DefaultOutboxChannel channel =
                new DefaultOutboxChannel("orders", store, queue, null, props("orders", "outbox_events_orders"));
        DefaultOutboxService service = new DefaultOutboxService(
                new MapOutboxChannelRegistry(Map.of("orders", channel)),
                new SimpleOutboxJson(),
                new OutboxMetrics(registry));

        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        service.channel("orders")
                .eventType("PAID")
                .aggregateId("a")
                .partitionKey("k")
                .payload("{}")
                .append();
        TransactionSynchronizationManager.getSynchronizations().forEach(sync -> sync.afterCommit());

        assertThat(enqueueCount(registry, "orders", "PAID")).isEqualTo(1.0);
        assertThat(enqueueCount(registry, "default", "PAID")).isEqualTo(0.0);
    }

    @Test
    void appendRejectsBlankRequiredFields() {
        DefaultOutboxService service = serviceWithDefault();
        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);

        assertThatThrownBy(() -> service.eventType(" ")
                        .aggregateId("1")
                        .partitionKey("k")
                        .payload("{}")
                        .append())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("eventType");
    }

    @Test
    void appendRequiresActualTransactionWhenSynchronizationIsActive() {
        DefaultOutboxService service = serviceWithDefault();
        TransactionSynchronizationManager.initSynchronization();

        assertThatThrownBy(() -> service.eventType("X")
                        .aggregateId("1")
                        .partitionKey("k")
                        .payload("{}")
                        .append())
                .isInstanceOf(MissingOutboxTransactionException.class);
    }

    @Test
    void appendRejectsNullRequiredFields() {
        DefaultOutboxService service = serviceWithDefault();
        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);

        assertThatThrownBy(() -> service.eventType("X")
                        .aggregateId(null)
                        .partitionKey("k")
                        .payload("{}")
                        .append())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("aggregateId");
        assertThatThrownBy(() -> service.eventType("X")
                        .aggregateId("1")
                        .partitionKey(null)
                        .payload("{}")
                        .append())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("partitionKey");
        assertThatThrownBy(() -> service.eventType("X")
                        .aggregateId("1")
                        .partitionKey("k")
                        .payload((String) null)
                        .append())
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("payload");
    }

    @Test
    void payloadObjectWrapsJsonFailures() {
        DefaultOutboxService service = serviceWithDefault();
        assertThatThrownBy(() -> service.eventType("X")
                        .aggregateId("1")
                        .partitionKey("k")
                        .payload(new Object()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Failed to serialize outbox payload");
    }

    private static void appendAndCommit(DefaultOutboxService service, String eventType) {
        TransactionSynchronizationManager.initSynchronization();
        TransactionSynchronizationManager.setActualTransactionActive(true);
        service.eventType(eventType)
                .aggregateId("1")
                .partitionKey("k")
                .payload("{}")
                .append();
        TransactionSynchronizationManager.getSynchronizations().forEach(sync -> sync.afterCommit());
    }

    private static double enqueueCount(SimpleMeterRegistry registry, String channel, String eventType) {
        Counter counter = registry.find("outbox.enqueue")
                .tag("channel", channel)
                .tag("eventType", eventType)
                .counter();
        return counter == null ? 0.0 : counter.count();
    }

    private static DefaultOutboxService serviceWithDefault() {
        DefaultOutboxChannel channel = new DefaultOutboxChannel(
                "default",
                mock(OutboxStore.class),
                mock(OutboxDispatchQueue.class),
                null,
                props("default", "outbox_events"));
        return new DefaultOutboxService(
                new MapOutboxChannelRegistry(Map.of("default", channel)), new SimpleOutboxJson(), OutboxMetrics.noop());
    }

    private static OutboxChannelProperties props(String name, String table) {
        return new OutboxChannelProperties(
                name,
                table,
                OutboxChannelProperties.SchemaMode.VALIDATE,
                OutboxChannelProperties.QueueType.MEMORY,
                100,
                10,
                Duration.ofMillis(50),
                0.8,
                "outbox:",
                true,
                Duration.ofSeconds(30),
                5,
                true,
                Duration.ofSeconds(10),
                500);
    }
}
