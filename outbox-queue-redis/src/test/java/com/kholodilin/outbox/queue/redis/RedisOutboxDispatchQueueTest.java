package com.kholodilin.outbox.queue.redis;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.ListOperations;
import org.springframework.data.redis.core.SetOperations;
import org.springframework.data.redis.core.StringRedisTemplate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class RedisOutboxDispatchQueueTest {

    @Test
    void offerFailsOpenWhenRedisThrows() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        when(redis.opsForSet()).thenThrow(new RuntimeException("down"));

        RedisOutboxDispatchQueue queue = new RedisOutboxDispatchQueue(redis, "outbox:test:", 10);
        assertThat(queue.offer(1L)).isFalse();
        assertThat(queue.size()).isZero();
        assertThat(queue.capacity()).isEqualTo(10);
        assertThat(queue.pressure()).isZero();
    }

    @Test
    void offerAndPollHappyPath() throws Exception {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        SetOperations<String, String> setOps = mock(SetOperations.class);
        @SuppressWarnings("unchecked")
        ListOperations<String, String> listOps = mock(ListOperations.class);

        when(redis.opsForSet()).thenReturn(setOps);
        when(redis.opsForList()).thenReturn(listOps);
        when(setOps.add(anyString(), anyString())).thenReturn(1L);
        when(listOps.size(anyString())).thenReturn(0L);
        when(listOps.leftPop(anyString())).thenReturn("5", (String) null);

        RedisOutboxDispatchQueue queue = new RedisOutboxDispatchQueue(redis, "outbox:test", 10);
        assertThat(queue.offer(5L)).isTrue();
        assertThat(queue.poll(Duration.ofMillis(10))).isEqualTo(5L);
        queue.acknowledge(List.of(5L));
        assertThat(queue.poll(Duration.ofMillis(20))).isNull();
    }

    @Test
    void rejectsDuplicateAndFullQueue() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        SetOperations<String, String> setOps = mock(SetOperations.class);
        @SuppressWarnings("unchecked")
        ListOperations<String, String> listOps = mock(ListOperations.class);
        when(redis.opsForSet()).thenReturn(setOps);
        when(redis.opsForList()).thenReturn(listOps);
        when(setOps.add(anyString(), eq("1"))).thenReturn(0L);
        when(setOps.add(anyString(), eq("2"))).thenReturn(1L);
        when(listOps.size(anyString())).thenReturn(10L);

        RedisOutboxDispatchQueue queue = new RedisOutboxDispatchQueue(redis, "outbox:x:", 10);
        assertThat(queue.offer(1L)).isFalse();
        assertThat(queue.offer(2L)).isFalse();
    }

    @Test
    void drainAndSizeFailOpen() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        SetOperations<String, String> setOps = mock(SetOperations.class);
        @SuppressWarnings("unchecked")
        ListOperations<String, String> listOps = mock(ListOperations.class);
        when(redis.opsForSet()).thenReturn(setOps);
        when(redis.opsForList()).thenReturn(listOps);
        when(listOps.leftPop(anyString())).thenReturn("1", "2", (String) null);
        when(listOps.size(anyString())).thenThrow(new RuntimeException("size"));

        RedisOutboxDispatchQueue queue = new RedisOutboxDispatchQueue(redis, "outbox:d:", 5);
        assertThat(queue.drain(0)).isEmpty();
        assertThat(queue.drain(5)).containsExactly(1L, 2L);
        assertThat(queue.size()).isZero();
        queue.acknowledge(null);
    }

    @Test
    void rejectsNonPositiveCapacity() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        assertThatThrownBy(() -> new RedisOutboxDispatchQueue(redis, "outbox:test:", 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("capacity must be > 0");
        assertThatThrownBy(() -> new RedisOutboxDispatchQueue(redis, "outbox:test:", -1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("capacity must be > 0");
    }

    @Test
    void normalizesPrefixWithoutTrailingColon() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        SetOperations<String, String> setOps = mock(SetOperations.class);
        @SuppressWarnings("unchecked")
        ListOperations<String, String> listOps = mock(ListOperations.class);
        when(redis.opsForSet()).thenReturn(setOps);
        when(redis.opsForList()).thenReturn(listOps);
        when(setOps.add(eq("outbox:test:dedup"), eq("5"))).thenReturn(1L);
        when(listOps.size(eq("outbox:test:queue"))).thenReturn(0L);

        RedisOutboxDispatchQueue queue = new RedisOutboxDispatchQueue(redis, "outbox:test", 10);
        assertThat(queue.offer(5L)).isTrue();
        verify(setOps).add("outbox:test:dedup", "5");
        verify(listOps).rightPush("outbox:test:queue", "5");
    }

    @Test
    void offerRejectsInFlightId() throws Exception {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        SetOperations<String, String> setOps = mock(SetOperations.class);
        @SuppressWarnings("unchecked")
        ListOperations<String, String> listOps = mock(ListOperations.class);
        when(redis.opsForSet()).thenReturn(setOps);
        when(redis.opsForList()).thenReturn(listOps);
        when(setOps.add(anyString(), eq("5"))).thenReturn(1L);
        when(listOps.size(anyString())).thenReturn(0L);
        when(listOps.leftPop(anyString())).thenReturn("5");

        RedisOutboxDispatchQueue queue = new RedisOutboxDispatchQueue(redis, "outbox:test:", 10);
        assertThat(queue.offer(5L)).isTrue();
        assertThat(queue.poll(Duration.ofMillis(50))).isEqualTo(5L);
        clearInvocations(setOps);
        assertThat(queue.offer(5L)).isFalse();
        verify(setOps, never()).add(anyString(), anyString());
    }

    @Test
    void drainKeepsIdsTakenBeforeRedisFailure() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        ListOperations<String, String> listOps = mock(ListOperations.class);
        @SuppressWarnings("unchecked")
        SetOperations<String, String> setOps = mock(SetOperations.class);
        when(redis.opsForList()).thenReturn(listOps);
        when(redis.opsForSet()).thenReturn(setOps);
        when(listOps.leftPop(anyString())).thenReturn("1").thenThrow(new RuntimeException("down"));

        RedisOutboxDispatchQueue queue = new RedisOutboxDispatchQueue(redis, "outbox:d:", 5);
        assertThat(queue.drain(5)).containsExactly(1L);
    }

    @Test
    void sizeAndPressureFollowRedisList() {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        ListOperations<String, String> listOps = mock(ListOperations.class);
        when(redis.opsForList()).thenReturn(listOps);
        when(listOps.size(anyString())).thenReturn(null, 4L, 4L);

        RedisOutboxDispatchQueue queue = new RedisOutboxDispatchQueue(redis, "outbox:s:", 10);
        assertThat(queue.size()).isZero();
        assertThat(queue.size()).isEqualTo(4);
        assertThat(queue.pressure()).isEqualTo(0.4);
    }

    @Test
    void pollFailsOpenOnNonNumericValue() throws Exception {
        StringRedisTemplate redis = mock(StringRedisTemplate.class);
        @SuppressWarnings("unchecked")
        ListOperations<String, String> listOps = mock(ListOperations.class);
        when(redis.opsForList()).thenReturn(listOps);
        when(listOps.leftPop(anyString())).thenReturn("not-a-number");

        RedisOutboxDispatchQueue queue = new RedisOutboxDispatchQueue(redis, "outbox:bad:", 5);
        assertThat(queue.poll(Duration.ofMillis(20))).isNull();
    }
}
