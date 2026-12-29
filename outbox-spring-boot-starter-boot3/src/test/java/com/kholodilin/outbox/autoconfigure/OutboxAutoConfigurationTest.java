package com.kholodilin.outbox.autoconfigure;

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.kholodilin.outbox.OutboxService;
import com.kholodilin.outbox.autoconfigure.OutboxAutoConfiguration.OutboxRuntime;
import com.kholodilin.outbox.autoconfigure.json.Jackson2OutboxJson;
import com.kholodilin.outbox.channel.OutboxChannel;
import com.kholodilin.outbox.channel.OutboxChannelRegistry;
import com.kholodilin.outbox.jdbc.OutboxSchemaManager;
import com.kholodilin.outbox.metrics.OutboxMetrics;
import com.kholodilin.outbox.model.OutboxPublishResult;
import com.kholodilin.outbox.model.OutboxRecord;
import com.kholodilin.outbox.queue.memory.InMemoryOutboxDispatchQueue;
import com.kholodilin.outbox.queue.redis.RedisOutboxDispatchQueue;
import com.kholodilin.outbox.spi.OutboxJson;
import com.kholodilin.outbox.spi.OutboxSink;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

class OutboxAutoConfigurationTest {

    private final OutboxAutoConfiguration configuration = new OutboxAutoConfiguration();

    @Test
    void outboxJsonUsesProvidedMapper() {
        ObjectMapper mapper = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

        OutboxJson json = configuration.outboxJson(provider(mapper));

        assertThat(json).isInstanceOf(Jackson2OutboxJson.class);
        assertThat(json.toJson(Map.of("ok", true))).contains("\n");
    }

    @Test
    void outboxJsonCreatesMapperWhenMissing() {
        OutboxJson json = configuration.outboxJson(provider(null));

        assertThat(json).isInstanceOf(Jackson2OutboxJson.class);
        assertThat(json.toJson(Map.of("ok", true))).isEqualTo("{\"ok\":true}");
    }

    @Test
    void outboxJdbcTemplateWrapsDataSource() {
        DataSource dataSource = Mockito.mock(DataSource.class);

        JdbcTemplate jdbcTemplate = configuration.outboxJdbcTemplate(dataSource);

        assertThat(jdbcTemplate).isNotNull();
        assertThat(jdbcTemplate.getDataSource()).isSameAs(dataSource);
    }

    @Test
    void outboxSchemaManagerIsCreated() {
        OutboxSchemaManager schemaManager = configuration.outboxSchemaManager(Mockito.mock(DataSource.class));

        assertThat(schemaManager).isNotNull();
    }

    @Test
    void outboxMetricsUsesRegistryWhenPresent() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();

        OutboxMetrics metrics = configuration.outboxMetrics(provider(registry));
        metrics.incrementEnqueue("default", "CREATED");

        assertThat(metrics).isNotNull();
        assertThat(registry.find("outbox.enqueue").counter()).isNotNull();
        assertThat(registry.find("outbox.enqueue").counter().count()).isEqualTo(1.0d);
    }

    @Test
    void outboxMetricsFallsBackToNoop() {
        OutboxMetrics metrics = configuration.outboxMetrics(provider(null));

        assertThat(metrics).isNotNull();
        metrics.incrementEnqueue("default", "CREATED");
    }

    @Test
    void outboxRuntimeReturnsWiredRuntime() {
        try (AnnotationConfigApplicationContext context = context(DefaultSinkConfig.class);
                OutboxRuntime runtime = runtime(writeOnlyProperties(), context, provider(null))) {
            assertThat(runtime).isNotNull();
            assertThat(runtime.registry()).isNotNull();
            assertThat(runtime.service()).isNotNull();
        }
    }

    @Test
    void outboxRuntimeAppliesSchema() throws SQLException {
        OutboxProperties properties = writeOnlyProperties();
        properties.getDefaults().getPersistence().getSchema().setMode("validate");
        DataSource dataSource = missingTableDataSource();

        try (AnnotationConfigApplicationContext context = context(DefaultSinkConfig.class)) {
            assertThatThrownBy(() -> configuration.outboxRuntime(
                            properties,
                            configuration.outboxJdbcTemplate(dataSource),
                            configuration.outboxSchemaManager(dataSource),
                            configuration.outboxJson(provider(null)),
                            OutboxMetrics.noop(),
                            context,
                            provider(null)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("outbox_events");
        }
    }

    @Test
    void outboxRuntimeRegistersQueueGauges() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxMetrics metrics = new OutboxMetrics(registry);

        try (AnnotationConfigApplicationContext context = context(DefaultSinkConfig.class);
                OutboxRuntime runtime = runtime(writeOnlyProperties(), context, provider(null), metrics)) {
            assertThat(runtime.registry().getRequired("default").queue()).isNotNull();
            assertThat(registry.find("outbox.queue.size").gauge()).isNotNull();
            assertThat(registry.find("outbox.queue.pressure").gauge()).isNotNull();
        }
    }

    @Test
    void outboxRuntimeStartsPublisherWhenEnabled() {
        OutboxProperties properties = writeOnlyProperties();
        properties.getDefaults().getPublisher().setEnabled(true);
        properties.getDefaults().getRecovery().setEnabled(false);

        try (AnnotationConfigApplicationContext context = context(DefaultSinkConfig.class);
                OutboxRuntime runtime = runtime(properties, context, provider(null))) {
            await().atMost(Duration.ofSeconds(2)).until(() -> threadRunning("outbox-publisher-default"));
            assertThat(threadRunning("outbox-recovery-default")).isFalse();
            assertThat(runtime.registry().getRequired("default").sink()).isNotNull();
        }
    }

    @Test
    void outboxRuntimeStartsRecoveryWhenEnabled() {
        OutboxProperties properties = writeOnlyProperties();
        properties.getDefaults().getPublisher().setEnabled(false);
        properties.getDefaults().getRecovery().setEnabled(true);

        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.refresh();
            try (OutboxRuntime runtime = runtime(properties, context, provider(null))) {
                await().atMost(Duration.ofSeconds(2)).until(() -> threadRunning("outbox-recovery-default"));
                assertThat(threadRunning("outbox-publisher-default")).isFalse();
                assertThat(runtime.registry().getRequired("default")).isNotNull();
            }
        }
    }

    @Test
    void outboxRuntimeSkipsWorkersWhenDisabled() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.refresh();
            try (OutboxRuntime runtime = runtime(writeOnlyProperties(), context, provider(null))) {
                assertThat(threadRunning("outbox-publisher-default")).isFalse();
                assertThat(threadRunning("outbox-recovery-default")).isFalse();
                assertThat(runtime.registry().getRequired("default").sink()).isNull();
            }
        }
    }

    @Test
    void outboxRuntimeFailsWhenPublisherHasNoSink() {
        OutboxProperties properties = writeOnlyProperties();
        properties.getDefaults().getPublisher().setEnabled(true);

        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.refresh();
            assertThatThrownBy(() -> runtime(properties, context, provider(null)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("No OutboxSink bound");
        }
    }

    @Test
    void outboxChannelRegistryReturnsRuntimeRegistry() {
        try (AnnotationConfigApplicationContext context = context(DefaultSinkConfig.class);
                OutboxRuntime runtime = runtime(writeOnlyProperties(), context, provider(null))) {
            OutboxChannelRegistry registry = configuration.outboxChannelRegistry(runtime);

            assertThat(registry).isSameAs(runtime.registry());
            assertThat(registry.getRequired("default")).isNotNull();
        }
    }

    @Test
    void outboxServiceReturnsRuntimeService() {
        try (AnnotationConfigApplicationContext context = context(DefaultSinkConfig.class);
                OutboxRuntime runtime = runtime(writeOnlyProperties(), context, provider(null))) {
            OutboxService service = configuration.outboxService(runtime);

            assertThat(service).isSameAs(runtime.service());
        }
    }

    @Test
    void createQueueUsesMemoryWhenTypeIsMemory() {
        OutboxProperties properties = writeOnlyProperties();
        properties.getDefaults().getQueue().setType("memory");

        try (AnnotationConfigApplicationContext context = context(DefaultSinkConfig.class);
                OutboxRuntime runtime = runtime(properties, context, provider(null))) {
            assertThat(channel(runtime).queue()).isInstanceOf(InMemoryOutboxDispatchQueue.class);
        }
    }

    @Test
    void createQueueUsesRedisWhenTypeIsRedis() {
        OutboxProperties properties = writeOnlyProperties();
        properties.getDefaults().getQueue().setType("redis");

        try (AnnotationConfigApplicationContext context = context(DefaultSinkConfig.class);
                OutboxRuntime runtime =
                        runtime(properties, context, provider(Mockito.mock(StringRedisTemplate.class)))) {
            assertThat(channel(runtime).queue()).isInstanceOf(RedisOutboxDispatchQueue.class);
        }
    }

    @Test
    void createQueueFailsWhenRedisRequestedWithoutTemplate() {
        OutboxProperties properties = writeOnlyProperties();
        properties.getDefaults().getQueue().setType("redis");

        try (AnnotationConfigApplicationContext context = context(DefaultSinkConfig.class)) {
            assertThatThrownBy(() -> runtime(properties, context, provider(null)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("StringRedisTemplate is missing");
        }
    }

    @Test
    void createQueueAutoSelectsMemoryWithoutRedis() {
        OutboxProperties properties = writeOnlyProperties();
        properties.getDefaults().getQueue().setType("auto");

        try (AnnotationConfigApplicationContext context = context(DefaultSinkConfig.class);
                OutboxRuntime runtime = runtime(properties, context, provider(null))) {
            assertThat(channel(runtime).queue()).isInstanceOf(InMemoryOutboxDispatchQueue.class);
        }
    }

    @Test
    void createQueueAutoSelectsRedisWhenTemplatePresent() {
        OutboxProperties properties = writeOnlyProperties();
        properties.getDefaults().getQueue().setType("auto");

        try (AnnotationConfigApplicationContext context = context(DefaultSinkConfig.class);
                OutboxRuntime runtime =
                        runtime(properties, context, provider(Mockito.mock(StringRedisTemplate.class)))) {
            assertThat(channel(runtime).queue()).isInstanceOf(RedisOutboxDispatchQueue.class);
        }
    }

    @Test
    void annotatedSinkBindsToNamedChannel() {
        OutboxProperties properties = writeOnlyProperties();
        properties.getChannels().put("payments", new OutboxProperties.Channel());

        try (AnnotationConfigApplicationContext context = context(PaymentsSink.class);
                OutboxRuntime runtime = runtime(properties, context, provider(null))) {
            OutboxChannel channel = runtime.registry().getRequired("payments");
            assertThat(channel.sink()).isInstanceOf(PaymentsSink.class);
        }
    }

    @Test
    void annotatedSinkRejectsNonSinkBean() {
        try (AnnotationConfigApplicationContext context = context(NotASink.class)) {
            assertThatThrownBy(() -> runtime(writeOnlyProperties(), context, provider(null)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("must implement OutboxSink");
        }
    }

    @Test
    void annotatedSinkRejectsMissingClassAnnotation() {
        OutboxSink unannotated = batch -> new OutboxPublishResult.AllSucceeded();
        ApplicationContext context = Mockito.mock(ApplicationContext.class);
        Mockito.when(context.getBeansWithAnnotation(OutboxChannelSink.class)).thenReturn(Map.of("sink", unannotated));

        assertThatThrownBy(() -> runtime(writeOnlyProperties(), context, provider(null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Missing @OutboxChannelSink");
    }

    @Test
    void annotatedSinkRejectsDuplicateChannel() {
        ApplicationContext context = Mockito.mock(ApplicationContext.class);
        Mockito.when(context.getBeansWithAnnotation(OutboxChannelSink.class))
                .thenReturn(Map.of("first", new FirstDupSink(), "second", new SecondDupSink()));

        assertThatThrownBy(() -> runtime(writeOnlyProperties(), context, provider(null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Duplicate OutboxSink");
    }

    @Test
    void defaultSinkBindsSinglePlainBean() {
        try (AnnotationConfigApplicationContext context = context(DefaultSinkConfig.class);
                OutboxRuntime runtime = runtime(writeOnlyProperties(), context, provider(null))) {
            assertThat(channel(runtime).sink()).isNotNull();
        }
    }

    @Test
    void defaultSinkAllowsZeroPlainBeansWhenPublisherDisabled() {
        try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {
            context.refresh();
            try (OutboxRuntime runtime = runtime(writeOnlyProperties(), context, provider(null))) {
                assertThat(channel(runtime).sink()).isNull();
            }
        }
    }

    @Test
    void defaultSinkRejectsMultiplePlainBeans() {
        try (AnnotationConfigApplicationContext context = context(TwoPlainSinksConfig.class)) {
            assertThatThrownBy(() -> runtime(writeOnlyProperties(), context, provider(null)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Multiple OutboxSink beans");
        }
    }

    @Test
    void resolveSinksFallsBackToDefaultWhenNoAnnotatedSinks() {
        try (AnnotationConfigApplicationContext context = context(DefaultSinkConfig.class);
                OutboxRuntime runtime = runtime(writeOnlyProperties(), context, provider(null))) {
            assertThat(channel(runtime).sink()).isSameAs(context.getBean(OutboxSink.class));
        }
    }

    @Test
    void resolveSinksKeepsAnnotatedSinksWithoutDefaultFallback() {
        OutboxProperties properties = writeOnlyProperties();
        properties.getChannels().put("payments", new OutboxProperties.Channel());
        properties.getChannels().put("webhooks", new OutboxProperties.Channel());

        try (AnnotationConfigApplicationContext context = context(PaymentsSink.class, WebhooksSink.class);
                OutboxRuntime runtime = runtime(properties, context, provider(null))) {
            assertThat(runtime.registry().getRequired("payments").sink()).isInstanceOf(PaymentsSink.class);
            assertThat(runtime.registry().getRequired("webhooks").sink()).isInstanceOf(WebhooksSink.class);
        }
    }

    private OutboxRuntime runtime(
            OutboxProperties properties,
            ApplicationContext context,
            ObjectProvider<StringRedisTemplate> redisTemplate) {
        return runtime(properties, context, redisTemplate, OutboxMetrics.noop());
    }

    private OutboxRuntime runtime(
            OutboxProperties properties,
            ApplicationContext context,
            ObjectProvider<StringRedisTemplate> redisTemplate,
            OutboxMetrics metrics) {
        DataSource dataSource = Mockito.mock(DataSource.class);
        return configuration.outboxRuntime(
                properties,
                configuration.outboxJdbcTemplate(dataSource),
                configuration.outboxSchemaManager(dataSource),
                configuration.outboxJson(provider(null)),
                metrics,
                context,
                redisTemplate);
    }

    private static OutboxChannel channel(OutboxRuntime runtime) {
        return runtime.registry().getRequired("default");
    }

    private static OutboxProperties writeOnlyProperties() {
        OutboxProperties properties = new OutboxProperties();
        properties.getDefaults().getPersistence().getSchema().setMode("none");
        properties.getDefaults().getPublisher().setEnabled(false);
        properties.getDefaults().getRecovery().setEnabled(false);
        return properties;
    }

    private static AnnotationConfigApplicationContext context(Class<?>... configs) {
        return new AnnotationConfigApplicationContext(configs);
    }

    private static boolean threadRunning(String name) {
        return Thread.getAllStackTraces().keySet().stream()
                .anyMatch(thread -> name.equals(thread.getName()) && thread.isAlive());
    }

    private static DataSource missingTableDataSource() throws SQLException {
        DataSource dataSource = Mockito.mock(DataSource.class);
        Mockito.when(dataSource.getConnection()).thenThrow(new SQLException("outbox table is missing"));
        return dataSource;
    }

    @SuppressWarnings("unchecked")
    private static <T> ObjectProvider<T> provider(T value) {
        ObjectProvider<T> provider = Mockito.mock(ObjectProvider.class);
        Mockito.when(provider.getIfAvailable()).thenReturn(value);
        return provider;
    }

    @Configuration
    static class DefaultSinkConfig {
        @Bean
        OutboxSink outboxSink() {
            return batch -> new OutboxPublishResult.AllSucceeded();
        }
    }

    @Configuration
    static class TwoPlainSinksConfig {
        @Bean
        OutboxSink firstSink() {
            return batch -> new OutboxPublishResult.AllSucceeded();
        }

        @Bean
        OutboxSink secondSink() {
            return batch -> new OutboxPublishResult.AllSucceeded();
        }
    }

    @OutboxChannelSink("payments")
    static class PaymentsSink implements OutboxSink {
        @Override
        public OutboxPublishResult publish(List<OutboxRecord> batch) {
            return new OutboxPublishResult.AllSucceeded();
        }
    }

    @OutboxChannelSink("webhooks")
    static class WebhooksSink implements OutboxSink {
        @Override
        public OutboxPublishResult publish(List<OutboxRecord> batch) {
            return new OutboxPublishResult.AllSucceeded();
        }
    }

    @OutboxChannelSink("dup")
    static class FirstDupSink implements OutboxSink {
        @Override
        public OutboxPublishResult publish(List<OutboxRecord> batch) {
            return new OutboxPublishResult.AllSucceeded();
        }
    }

    @OutboxChannelSink("dup")
    static class SecondDupSink implements OutboxSink {
        @Override
        public OutboxPublishResult publish(List<OutboxRecord> batch) {
            return new OutboxPublishResult.AllSucceeded();
        }
    }

    @OutboxChannelSink("oops")
    static class NotASink {}
}
