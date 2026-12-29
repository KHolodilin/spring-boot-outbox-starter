package com.kholodilin.outbox.autoconfigure;

import java.time.Duration;
import java.util.Map;

import com.kholodilin.outbox.channel.OutboxChannelProperties;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxChannelConfigurerTest {

    @Test
    void emptyChannelsYieldsDefault() {
        OutboxProperties properties = new OutboxProperties();
        Map<String, OutboxChannelProperties> channels = OutboxChannelConfigurer.resolveChannels(properties);
        assertThat(channels).containsOnlyKeys("default");
        assertThat(channels.get("default").tableName()).isEqualTo("outbox_events");
        assertThat(channels.get("default").schemaMode()).isEqualTo(OutboxChannelProperties.SchemaMode.VALIDATE);
        assertThat(channels.get("default").queueType()).isEqualTo(OutboxChannelProperties.QueueType.MEMORY);
    }

    @Test
    void mergesDefaultsIntoNamedChannels() {
        OutboxProperties properties = new OutboxProperties();
        properties.getDefaults().getPersistence().getSchema().setMode("create");
        properties.getDefaults().getPublisher().setMaxRetries(9);
        OutboxProperties.Channel orders = new OutboxProperties.Channel();
        orders.getPersistence().setTableName("outbox_events_orders");
        orders.getPublisher().setLeaseDuration(Duration.ofSeconds(60));
        properties.getChannels().put("orders", orders);

        Map<String, OutboxChannelProperties> channels = OutboxChannelConfigurer.resolveChannels(properties);
        assertThat(channels).containsOnlyKeys("orders");
        OutboxChannelProperties ordersProps = channels.get("orders");
        assertThat(ordersProps.tableName()).isEqualTo("outbox_events_orders");
        assertThat(ordersProps.schemaMode()).isEqualTo(OutboxChannelProperties.SchemaMode.CREATE);
        assertThat(ordersProps.maxRetries()).isEqualTo(9);
        assertThat(ordersProps.leaseDuration()).isEqualTo(Duration.ofSeconds(60));
        assertThat(ordersProps.redisKeyPrefix()).isEqualTo("outbox:orders:");
    }

    @Test
    void nullChannelsYieldsImplicitDefault() {
        OutboxProperties properties = new OutboxProperties();
        properties.setChannels(null);

        Map<String, OutboxChannelProperties> channels = OutboxChannelConfigurer.resolveChannels(properties);

        assertThat(channels).containsOnlyKeys("default");
        assertThat(channels.get("default").tableName()).isEqualTo("outbox_events");
        assertThat(channels.get("default").schemaMode()).isEqualTo(OutboxChannelProperties.SchemaMode.VALIDATE);
        assertThat(channels.get("default").queueType()).isEqualTo(OutboxChannelProperties.QueueType.MEMORY);
    }

    @Test
    void nullChannelSectionsUseDefaultsAndHyphenatedTable() {
        OutboxProperties properties = new OutboxProperties();
        properties.getDefaults().getPersistence().getSchema().setMode("create");
        properties.getDefaults().getPublisher().setMaxRetries(9);
        properties.getDefaults().getPublisher().setLeaseDuration(Duration.ofSeconds(45));
        properties.getDefaults().getQueue().setType("redis");

        OutboxProperties.Channel hooks = new OutboxProperties.Channel();
        hooks.setPersistence(null);
        hooks.setQueue(null);
        hooks.setPublisher(null);
        hooks.setRecovery(null);
        properties.getChannels().put("web-hooks", hooks);

        OutboxChannelProperties resolved =
                OutboxChannelConfigurer.resolveChannels(properties).get("web-hooks");

        assertThat(resolved.tableName()).isEqualTo("outbox_events_web_hooks");
        assertThat(resolved.redisKeyPrefix()).isEqualTo("outbox:web-hooks:");
        assertThat(resolved.schemaMode()).isEqualTo(OutboxChannelProperties.SchemaMode.CREATE);
        assertThat(resolved.queueType()).isEqualTo(OutboxChannelProperties.QueueType.REDIS);
        assertThat(resolved.maxRetries()).isEqualTo(9);
        assertThat(resolved.leaseDuration()).isEqualTo(Duration.ofSeconds(45));
    }

    @Test
    void blankSchemaModeAndMissingRedisPrefixFallBack() {
        OutboxProperties properties = new OutboxProperties();
        properties.getDefaults().getPersistence().getSchema().setMode("none");
        properties.getDefaults().getQueue().getRedis().setKeyPrefix("outbox:shared:");
        OutboxProperties.Channel orders = new OutboxProperties.Channel();
        orders.getPersistence().getSchema().setMode("  ");
        orders.getQueue().setRedis(null);
        properties.getChannels().put("orders", orders);

        OutboxChannelProperties resolved =
                OutboxChannelConfigurer.resolveChannels(properties).get("orders");
        assertThat(resolved.schemaMode()).isEqualTo(OutboxChannelProperties.SchemaMode.NONE);
        assertThat(resolved.redisKeyPrefix()).isEqualTo("outbox:shared:");
    }

    @Test
    void channelSchemaModeOverridesDefaults() {
        OutboxProperties properties = new OutboxProperties();
        properties.getDefaults().getPersistence().getSchema().setMode("create");
        OutboxProperties.Channel orders = new OutboxProperties.Channel();
        orders.getPersistence().getSchema().setMode("none");
        orders.getPersistence().setTableName("custom_outbox_orders");
        properties.getChannels().put("orders", orders);

        OutboxChannelProperties resolved =
                OutboxChannelConfigurer.resolveChannels(properties).get("orders");
        assertThat(resolved.schemaMode()).isEqualTo(OutboxChannelProperties.SchemaMode.NONE);
        assertThat(resolved.tableName()).isEqualTo("custom_outbox_orders");
    }

    @Test
    void nullChannelSchemaFallsBackToDefaults() {
        OutboxProperties properties = new OutboxProperties();
        properties.getDefaults().getPersistence().getSchema().setMode("create");
        OutboxProperties.Channel orders = new OutboxProperties.Channel();
        orders.getPersistence().setSchema(null);
        properties.getChannels().put("orders", orders);

        OutboxChannelProperties resolved =
                OutboxChannelConfigurer.resolveChannels(properties).get("orders");
        assertThat(resolved.schemaMode()).isEqualTo(OutboxChannelProperties.SchemaMode.CREATE);
    }

    @Test
    void firstNonBlankReturnsNullWhenEveryCandidateIsBlank() throws Exception {
        var method = OutboxChannelConfigurer.class.getDeclaredMethod("firstNonBlank", String[].class);
        method.setAccessible(true);
        assertThat(method.invoke(null, (Object) new String[] {null, "  ", ""})).isNull();
        assertThat(method.invoke(null, (Object) new String[] {"", "kept"})).isEqualTo("kept");
    }
}
