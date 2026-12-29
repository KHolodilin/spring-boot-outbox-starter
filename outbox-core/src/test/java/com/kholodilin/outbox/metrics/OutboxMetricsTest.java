package com.kholodilin.outbox.metrics;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxMetricsTest {

    @Test
    void recordsCountersTimersAndGauges() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxMetrics metrics = new OutboxMetrics(registry);
        AtomicInteger size = new AtomicInteger(3);
        metrics.registerQueueGauges("default", size, AtomicInteger::get, s -> s.get() / 10.0);

        metrics.incrementEnqueue("default", "ORDER_CREATED");
        metrics.incrementDequeue("default", "ORDER_CREATED");
        metrics.incrementPublish("default", "ORDER_CREATED", "success");
        metrics.recordPublishSeconds("default", "ORDER_CREATED", 1_000_000L);
        metrics.incrementRecovery("default", "ORDER_CREATED");

        assertThat(registry.find("outbox.enqueue").counter().count()).isEqualTo(1.0);
        assertThat(registry.find("outbox.recovery").counter().count()).isEqualTo(1.0);
        assertThat(registry.find("outbox.queue.size").gauge().value()).isEqualTo(3.0);

        Timer publishTimer = registry.find("outbox.publish")
                .tag("channel", "default")
                .tag("eventType", "ORDER_CREATED")
                .timer();
        assertThat(publishTimer).isNotNull();
        assertThat(publishTimer.count()).isEqualTo(1L);
        assertThat(publishTimer.totalTime(TimeUnit.NANOSECONDS)).isEqualTo(1_000_000.0);
    }

    @Test
    void noopDoesNotThrow() {
        OutboxMetrics.noop().incrementEnqueue("c", "t");
        OutboxMetrics.noop().incrementPublish("c", "t", "failure");
        OutboxMetrics.noop().registerQueueGauges("c", new AtomicInteger(), AtomicInteger::get, value -> 0.0);
    }

    @Test
    void nullOrBlankEventTypeIsUnknown() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxMetrics metrics = new OutboxMetrics(registry);

        metrics.incrementEnqueue("default", null);
        metrics.incrementEnqueue("default", " ");
        metrics.incrementDequeue("default", null);
        metrics.incrementPublish("default", " ", "failure");
        metrics.recordPublishSeconds("default", null, 1_000L);
        metrics.incrementRecovery("default", null);

        assertThat(registry.find("outbox.enqueue")
                        .tag("eventType", "unknown")
                        .counter()
                        .count())
                .isEqualTo(2.0);
        assertThat(registry.find("outbox.dequeue")
                        .tag("eventType", "unknown")
                        .counter()
                        .count())
                .isEqualTo(1.0);
        assertThat(registry.find("outbox.publish")
                        .tag("eventType", "unknown")
                        .counter()
                        .count())
                .isEqualTo(1.0);
        assertThat(registry.find("outbox.recovery")
                        .tag("eventType", "unknown")
                        .counter()
                        .count())
                .isEqualTo(1.0);
    }
}
