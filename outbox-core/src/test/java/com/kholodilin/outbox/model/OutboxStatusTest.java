package com.kholodilin.outbox.model;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class OutboxStatusTest {

    @Test
    void codesAndActiveArchiveSplit() {
        assertThat(OutboxStatus.NEW.getCode()).isEqualTo(0);
        assertThat(OutboxStatus.PROCESSING.getCode()).isEqualTo(1);
        assertThat(OutboxStatus.FAILED.getCode()).isEqualTo(2);
        assertThat(OutboxStatus.DEAD.getCode()).isEqualTo(101);
        assertThat(OutboxStatus.SENT.getCode()).isEqualTo(110);
        assertThat(OutboxStatus.ARCHIVE_THRESHOLD).isEqualTo(100);
        assertThat(OutboxStatus.NEW.isActive()).isTrue();
        assertThat(OutboxStatus.PROCESSING.isActive()).isTrue();
        assertThat(OutboxStatus.FAILED.isActive()).isTrue();
        assertThat(OutboxStatus.SENT.isActive()).isFalse();
        assertThat(OutboxStatus.DEAD.isActive()).isFalse();
        for (OutboxStatus status : OutboxStatus.values()) {
            assertThat(status.isActive()).isEqualTo(status.getCode() < OutboxStatus.ARCHIVE_THRESHOLD);
        }
    }

    @Test
    void fromCodeRoundTrip() {
        for (OutboxStatus status : OutboxStatus.values()) {
            assertThat(OutboxStatus.fromCode(status.getCode())).isEqualTo(status);
        }

        assertThatThrownBy(() -> OutboxStatus.fromCode(999)).isInstanceOf(IllegalArgumentException.class);
    }
}
