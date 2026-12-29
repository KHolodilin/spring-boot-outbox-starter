package com.kholodilin.outbox.autoconfigure;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.sql.DataSource;

import com.kholodilin.outbox.OutboxService;
import com.kholodilin.outbox.autoconfigure.json.Jackson3OutboxJson;
import com.kholodilin.outbox.channel.OutboxChannelProperties;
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
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.ApplicationContext;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;

class OutboxAutoConfigurationTest {

    private final OutboxAutoConfiguration configuration = new OutboxAutoConfiguration();
    private final List<OutboxAutoConfiguration.OutboxRuntime> runtimes = new ArrayList<>();
    private final List<GenericApplicationContext> contexts = new ArrayList<>();

    @AfterEach
    void closeResources() {
        runtimes.forEach(OutboxAutoConfiguration.OutboxRuntime::close);
        runtimes.clear();
        contexts.forEach(GenericApplicationContext::close);
        contexts.clear();
    }

    @Test
    void outboxJsonUsesProvidedOrBuiltMapper() {
        JsonMapper custom = mock(JsonMapper.class);
        org.mockito.Mockito.when(custom.writeValueAsString(any())).thenReturn("{\"from\":\"custom\"}");

        OutboxJson withMapper = configuration.outboxJson(provider(custom));
        OutboxJson built = configuration.outboxJson(provider(null));

        assertThat(withMapper).isInstanceOf(Jackson3OutboxJson.class);
        assertThat(withMapper.toJson(Map.of("k", "v"))).isEqualTo("{\"from\":\"custom\"}");
        assertThat(built).isInstanceOf(Jackson3OutboxJson.class);
        assertThat(built.toJson(Map.of("ok", true))).isEqualTo("{\"ok\":true}");
    }

    @Test
    void jdbcAndSchemaBeansAreCreated() {
        DataSource dataSource = mock(DataSource.class);
        assertThat(configuration.outboxJdbcTemplate(dataSource)).isInstanceOf(JdbcTemplate.class);
        assertThat(configuration.outboxSchemaManager(dataSource)).isInstanceOf(OutboxSchemaManager.class);
    }

    @Test
    void outboxMetricsUsesRegistryOrNoop() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        OutboxMetrics metrics = configuration.outboxMetrics(provider(registry));
        metrics.incrementEnqueue("default", "ORDER_CREATED");
        assertThat(registry.find("outbox.enqueue").counter().count()).isEqualTo(1.0);

        OutboxMetrics noop = configuration.outboxMetrics(provider(null));
        assertThat(noop).isNotNull();
        noop.incrementEnqueue("default", "ORDER_CREATED");
    }

    @Test
    void runtimeWiresDefaultChannelAndStartsWorkers() {
        OutboxSchemaManager schemaManager = mock(OutboxSchemaManager.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        OutboxProperties properties = defaultChannelProperties();
        GenericApplicationContext context = contextWith(new DefaultSink());

        OutboxAutoConfiguration.OutboxRuntime runtime = runtime(
                properties,
                schemaManager,
                configuration.outboxMetrics(provider(meterRegistry)),
                context,
                provider(null));

        org.mockito.Mockito.verify(schemaManager).apply("outbox_events", OutboxChannelProperties.SchemaMode.VALIDATE);
        assertThat(meterRegistry.find("outbox.queue.size").gauge()).isNotNull();
        assertThat(runtime.registry().getRequired("default").queue()).isInstanceOf(InMemoryOutboxDispatchQueue.class);
        assertThat(runtime.registry().getRequired("default").queue().capacity()).isEqualTo(10000);
        assertThat(runtime.service()).isInstanceOf(OutboxService.class);
        assertThat(configuration.outboxChannelRegistry(runtime)).isSameAs(runtime.registry());
        assertThat(configuration.outboxService(runtime)).isSameAs(runtime.service());
        awaitWorker("outbox-publisher-default");
        awaitWorker("outbox-recovery-default");

        runtime.close();
        awaitWorkerStopped("outbox-publisher-default");
        awaitWorkerStopped("outbox-recovery-default");
    }

    @Test
    void writeOnlyChannelSkipsPublisherAndRecovery() {
        OutboxProperties properties = defaultChannelProperties();
        properties.getDefaults().getPublisher().setEnabled(false);
        properties.getDefaults().getRecovery().setEnabled(false);

        OutboxAutoConfiguration.OutboxRuntime runtime = runtime(
                properties, mock(OutboxSchemaManager.class), OutboxMetrics.noop(), contextWith(), provider(null));

        OutboxChannelRegistry registry = runtime.registry();
        assertThat(registry.getRequired("default").sink()).isNull();
        assertThat(workerAlive("outbox-publisher-default")).isFalse();
        assertThat(workerAlive("outbox-recovery-default")).isFalse();
    }

    @Test
    void missingSinkFailsWhenPublisherEnabled() {
        OutboxProperties properties = defaultChannelProperties();
        properties.getDefaults().getRecovery().setEnabled(false);

        assertThatThrownBy(() -> runtime(
                        properties,
                        mock(OutboxSchemaManager.class),
                        OutboxMetrics.noop(),
                        contextWith(),
                        provider(null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("default");
    }

    @Test
    void annotatedSinksBindByChannel() {
        OutboxProperties properties = namedChannelProperties("orders");
        properties.getDefaults().getRecovery().setEnabled(false);
        GenericApplicationContext context = contextWith(new OrdersSink());

        OutboxAutoConfiguration.OutboxRuntime runtime =
                runtime(properties, mock(OutboxSchemaManager.class), OutboxMetrics.noop(), context, provider(null));

        assertThat(runtime.registry().getRequired("orders").sink()).isInstanceOf(OrdersSink.class);
    }

    @Test
    void annotatedNonSinkFails() {
        OutboxProperties properties = namedChannelProperties("orders");
        GenericApplicationContext context = contextWith(new NotASink());

        assertThatThrownBy(() -> runtime(
                        properties, mock(OutboxSchemaManager.class), OutboxMetrics.noop(), context, provider(null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("must implement OutboxSink");
    }

    @Test
    void duplicateAnnotatedSinksFail() {
        OutboxProperties properties = namedChannelProperties("orders");
        GenericApplicationContext context = contextWith(new OrdersSink(), new OrdersSink());

        assertThatThrownBy(() -> runtime(
                        properties, mock(OutboxSchemaManager.class), OutboxMetrics.noop(), context, provider(null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Duplicate OutboxSink");
    }

    @Test
    void annotatedBeanWithoutAnnotationFails() {
        ApplicationContext context = mock(ApplicationContext.class);
        org.mockito.Mockito.when(context.getBeansWithAnnotation(OutboxChannelSink.class))
                .thenReturn(Map.of("orphan", new DefaultSink()));
        OutboxProperties properties = namedChannelProperties("orphan");

        assertThatThrownBy(() -> runtime(
                        properties, mock(OutboxSchemaManager.class), OutboxMetrics.noop(), context, provider(null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Missing @OutboxChannelSink");
    }

    @Test
    void multiplePlainSinksFail() {
        OutboxProperties properties = defaultChannelProperties();
        GenericApplicationContext context = contextWith(new DefaultSink(), new ExtraSink());

        assertThatThrownBy(() -> runtime(
                        properties, mock(OutboxSchemaManager.class), OutboxMetrics.noop(), context, provider(null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Multiple OutboxSink beans");
    }

    @Test
    void autoQueueUsesMemoryWithoutRedisAndRedisWhenPresent() {
        OutboxProperties memoryProps = defaultChannelProperties();
        memoryProps.getDefaults().getQueue().setType("auto");
        memoryProps.getDefaults().getPublisher().setEnabled(false);
        memoryProps.getDefaults().getRecovery().setEnabled(false);

        OutboxAutoConfiguration.OutboxRuntime memoryRuntime = runtime(
                memoryProps, mock(OutboxSchemaManager.class), OutboxMetrics.noop(), contextWith(), provider(null));
        assertThat(memoryRuntime.registry().getRequired("default").queue())
                .isInstanceOf(InMemoryOutboxDispatchQueue.class);

        OutboxProperties redisProps = defaultChannelProperties();
        redisProps.getDefaults().getQueue().setType("auto");
        redisProps.getDefaults().getPublisher().setEnabled(false);
        redisProps.getDefaults().getRecovery().setEnabled(false);
        StringRedisTemplate redis = mock(StringRedisTemplate.class);

        OutboxAutoConfiguration.OutboxRuntime redisRuntime = runtime(
                redisProps, mock(OutboxSchemaManager.class), OutboxMetrics.noop(), contextWith(), provider(redis));
        assertThat(redisRuntime.registry().getRequired("default").queue()).isInstanceOf(RedisOutboxDispatchQueue.class);
    }

    @Test
    void redisQueueRequiresTemplate() {
        OutboxProperties properties = defaultChannelProperties();
        properties.getDefaults().getQueue().setType("redis");
        properties.getDefaults().getPublisher().setEnabled(false);
        properties.getDefaults().getRecovery().setEnabled(false);

        assertThatThrownBy(() -> runtime(
                        properties,
                        mock(OutboxSchemaManager.class),
                        OutboxMetrics.noop(),
                        contextWith(),
                        provider(null)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("StringRedisTemplate is missing");

        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        OutboxAutoConfiguration.OutboxRuntime runtime = runtime(
                properties, mock(OutboxSchemaManager.class), OutboxMetrics.noop(), contextWith(), provider(redis));
        assertThat(runtime.registry().getRequired("default").queue()).isInstanceOf(RedisOutboxDispatchQueue.class);
    }

    @Test
    void memoryQueueHonorsCapacity() {
        OutboxProperties properties = defaultChannelProperties();
        properties.getDefaults().getQueue().setCapacity(17);
        properties.getDefaults().getPublisher().setEnabled(false);
        properties.getDefaults().getRecovery().setEnabled(false);

        OutboxAutoConfiguration.OutboxRuntime runtime = runtime(
                properties, mock(OutboxSchemaManager.class), OutboxMetrics.noop(), contextWith(), provider(null));
        assertThat(runtime.registry().getRequired("default").queue().capacity()).isEqualTo(17);
    }

    private OutboxAutoConfiguration.OutboxRuntime runtime(
            OutboxProperties properties,
            OutboxSchemaManager schemaManager,
            OutboxMetrics metrics,
            ApplicationContext context,
            ObjectProvider<StringRedisTemplate> redisTemplate) {
        OutboxAutoConfiguration.OutboxRuntime runtime = configuration.outboxRuntime(
                properties,
                mock(JdbcTemplate.class),
                schemaManager,
                configuration.outboxJson(provider(null)),
                metrics,
                context,
                redisTemplate);
        runtimes.add(runtime);
        assertThat(runtime).isNotNull();
        return runtime;
    }

    private static OutboxProperties defaultChannelProperties() {
        OutboxProperties properties = new OutboxProperties();
        properties.getDefaults().getPersistence().getSchema().setMode("validate");
        return properties;
    }

    private static OutboxProperties namedChannelProperties(String channel) {
        OutboxProperties properties = defaultChannelProperties();
        properties.getChannels().put(channel, new OutboxProperties.Channel());
        return properties;
    }

    private GenericApplicationContext contextWith(Object... beans) {
        GenericApplicationContext context = new GenericApplicationContext();
        for (int i = 0; i < beans.length; i++) {
            context.getBeanFactory().registerSingleton("bean" + i, beans[i]);
        }
        context.refresh();
        contexts.add(context);
        return context;
    }

    @SuppressWarnings("unchecked")
    private static <T> ObjectProvider<T> provider(T value) {
        ObjectProvider<T> provider = mock(ObjectProvider.class);
        org.mockito.Mockito.when(provider.getIfAvailable()).thenReturn(value);
        return provider;
    }

    private static void awaitWorker(String name) {
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(2)).until(() -> workerAlive(name));
    }

    private static void awaitWorkerStopped(String name) {
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(2)).until(() -> !workerAlive(name));
    }

    private static boolean workerAlive(String name) {
        return Thread.getAllStackTraces().keySet().stream()
                .anyMatch(thread -> name.equals(thread.getName()) && thread.isAlive());
    }

    static final class DefaultSink implements OutboxSink {
        @Override
        public OutboxPublishResult publish(List<OutboxRecord> batch) {
            return new OutboxPublishResult.AllSucceeded();
        }
    }

    static final class ExtraSink implements OutboxSink {
        @Override
        public OutboxPublishResult publish(List<OutboxRecord> batch) {
            return new OutboxPublishResult.AllSucceeded();
        }
    }

    @OutboxChannelSink("orders")
    static final class OrdersSink implements OutboxSink {
        @Override
        public OutboxPublishResult publish(List<OutboxRecord> batch) {
            return new OutboxPublishResult.AllSucceeded();
        }
    }

    @OutboxChannelSink("orders")
    static final class NotASink {}
}
