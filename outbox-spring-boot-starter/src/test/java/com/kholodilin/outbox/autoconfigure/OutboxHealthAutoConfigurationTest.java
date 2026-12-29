package com.kholodilin.outbox.autoconfigure;

import java.util.Map;

import com.kholodilin.outbox.channel.MapOutboxChannelRegistry;
import com.kholodilin.outbox.channel.OutboxChannelRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxHealthAutoConfigurationTest {

    @Test
    void registersOutboxHealthIndicator() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(OutboxHealthAutoConfiguration.class))
                .withBean(OutboxChannelRegistry.class, () -> new MapOutboxChannelRegistry(Map.of()))
                .run(context -> {
                    assertThat(context).hasSingleBean(HealthIndicator.class);
                    assertThat(context.getBean("outboxHealthIndicator")).isInstanceOf(OutboxHealthIndicator.class);
                    assertThat(new OutboxHealthAutoConfiguration()
                                    .outboxHealthIndicator(context.getBean(OutboxChannelRegistry.class)))
                            .isInstanceOf(OutboxHealthIndicator.class);
                });
    }
}
