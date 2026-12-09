package com.kholodilin.outbox.queue.memory;

import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InMemoryOutboxDispatchQueueTest {

    @Test
    void dedupInFlightAndBackpressure() throws Exception {
        InMemoryOutboxDispatchQueue queue = new InMemoryOutboxDispatchQueue(2);

        assertThat(queue.offer(1L)).isTrue();
        assertThat(queue.offer(1L)).isFalse();
        assertThat(queue.offer(2L)).isTrue();
        assertThat(queue.offer(3L)).isFalse();
        assertThat(queue.pressure()).isEqualTo(1.0);

        Long first = queue.poll(Duration.ofMillis(50));
        assertThat(first).isEqualTo(1L);
        assertThat(queue.offer(1L)).isFalse();

        queue.acknowledge(List.of(1L));
        assertThat(queue.offer(1L)).isTrue();

        List<Long> drained = queue.drain(10);
        assertThat(drained).containsExactly(2L, 1L);
        queue.acknowledge(drained);
        assertThat(queue.size()).isZero();
    }

    @Test
    void rejectsBadCapacityAndHandlesEmptyOperations() throws Exception {
        assertThatThrownBy(() -> new InMemoryOutboxDispatchQueue(0)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new InMemoryOutboxDispatchQueue(-1)).isInstanceOf(IllegalArgumentException.class);

        InMemoryOutboxDispatchQueue queue = new InMemoryOutboxDispatchQueue(2);
        assertThat(queue.capacity()).isEqualTo(2);
        assertThat(queue.drain(0)).isEmpty();
        assertThat(queue.drain(-1)).isEmpty();
        assertThat(queue.size()).isZero();
        queue.acknowledge(null);
        assertThat(queue.poll(Duration.ZERO)).isNull();

        assertThat(queue.offer(1L)).isTrue();
        assertThat(queue.poll(Duration.ofMillis(50))).isEqualTo(1L);
        assertThat(queue.offer(1L)).isFalse();
        queue.acknowledge(List.of(1L));
        assertThat(queue.offer(1L)).isTrue();
    }
}
