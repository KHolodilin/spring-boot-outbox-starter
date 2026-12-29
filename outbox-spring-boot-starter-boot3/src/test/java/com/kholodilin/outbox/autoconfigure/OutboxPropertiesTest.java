package com.kholodilin.outbox.autoconfigure;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxPropertiesTest {

    @Test
    void rootDefaultsAndOverrides() {
        OutboxProperties properties = new OutboxProperties();
        assertThat(properties.isEnabled()).isTrue();
        assertThat(properties.getInstanceId()).isEqualTo("local");

        properties.setEnabled(false);
        properties.setInstanceId("pod-7");
        assertThat(properties.isEnabled()).isFalse();
        assertThat(properties.getInstanceId()).isEqualTo("pod-7");
    }

    @Test
    void defaultsSeedPersistenceQueuePublisherAndRecovery() {
        OutboxProperties.Defaults defaults = new OutboxProperties().getDefaults();

        assertThat(defaults.getPersistence().getSchema().getMode()).isEqualTo("validate");
        assertThat(defaults.getQueue().getType()).isEqualTo("memory");
        assertThat(defaults.getQueue().getCapacity()).isEqualTo(10000);
        assertThat(defaults.getQueue().getBatchSize()).isEqualTo(250);
        assertThat(defaults.getQueue().getBatchWait()).isEqualTo(Duration.ofMillis(50));
        assertThat(defaults.getQueue().getUsageThreshold()).isEqualTo(0.8d);
        assertThat(defaults.getPublisher().getEnabled()).isTrue();
        assertThat(defaults.getPublisher().getLeaseDuration()).isEqualTo(Duration.ofSeconds(30));
        assertThat(defaults.getPublisher().getMaxRetries()).isEqualTo(5);
        assertThat(defaults.getRecovery().getEnabled()).isTrue();
        assertThat(defaults.getRecovery().getInterval()).isEqualTo(Duration.ofSeconds(10));
        assertThat(defaults.getRecovery().getBatchSize()).isEqualTo(500);
    }

    @Test
    void nestedGettersReturnAssignedValues() {
        OutboxProperties.Channel channel = new OutboxProperties.Channel();
        assertThat(channel.getRecovery()).isNotNull();
        assertThat(channel.getRecovery()).isSameAs(channel.getRecovery());

        OutboxProperties.Persistence persistence = new OutboxProperties.Persistence();
        persistence.setTableName("custom_outbox_orders");
        assertThat(persistence.getTableName()).isEqualTo("custom_outbox_orders");

        OutboxProperties.Queue queue = new OutboxProperties.Queue();
        queue.setCapacity(42);
        queue.setBatchSize(7);
        queue.setBatchWait(Duration.ofMillis(15));
        queue.setUsageThreshold(0.55d);
        assertThat(queue.getCapacity()).isEqualTo(42);
        assertThat(queue.getBatchSize()).isEqualTo(7);
        assertThat(queue.getBatchWait()).isEqualTo(Duration.ofMillis(15));
        assertThat(queue.getUsageThreshold()).isEqualTo(0.55d);

        OutboxProperties.Publisher publisher = new OutboxProperties.Publisher();
        publisher.setEnabled(false);
        assertThat(publisher.getEnabled()).isFalse();
        publisher.setEnabled(true);
        assertThat(publisher.getEnabled()).isTrue();

        OutboxProperties.Recovery recovery = new OutboxProperties.Recovery();
        recovery.setEnabled(false);
        recovery.setInterval(Duration.ofSeconds(3));
        recovery.setBatchSize(11);
        assertThat(recovery.getEnabled()).isFalse();
        recovery.setEnabled(true);
        assertThat(recovery.getEnabled()).isTrue();
        assertThat(recovery.getInterval()).isEqualTo(Duration.ofSeconds(3));
        assertThat(recovery.getBatchSize()).isEqualTo(11);
    }
}
