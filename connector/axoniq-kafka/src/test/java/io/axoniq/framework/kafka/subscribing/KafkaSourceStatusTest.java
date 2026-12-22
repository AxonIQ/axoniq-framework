/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.*;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.*;

/**
 * Test class validating the {@link KafkaSourceStatus}.
 *
 * @author Allard Buijze
 */
class KafkaSourceStatusTest {

    private static final StoppedPartition STOPPED_PARTITION = new StoppedPartition(
            new TopicPartition("parcels", 0), 42, StoppedPartition.Reason.UNDECODABLE_RECORD, null, 0
    );

    @Nested
    class Running {

        @Test
        void listsTheStoppedPartitionsAsAnUnmodifiableCopy() {
            // given
            List<StoppedPartition> stoppedPartitions = new ArrayList<>(List.of(STOPPED_PARTITION));

            // when
            KafkaSourceStatus.Running status = new KafkaSourceStatus.Running(stoppedPartitions);
            stoppedPartitions.clear();

            // then
            assertThat(status.stoppedPartitions()).containsExactly(STOPPED_PARTITION);
            assertThatThrownBy(() -> status.stoppedPartitions().clear())
                    .isInstanceOf(UnsupportedOperationException.class);
        }

        @Test
        void isNotFailed() {
            // when / then
            assertThat(new KafkaSourceStatus.Running(List.of()).isFailed()).isFalse();
        }

        @Test
        void equalsAnotherRunningStatusWithTheSameStoppedPartitions() {
            // when / then
            assertThat(new KafkaSourceStatus.Running(List.of(STOPPED_PARTITION)))
                    .isEqualTo(new KafkaSourceStatus.Running(List.of(STOPPED_PARTITION)))
                    .hasSameHashCodeAs(new KafkaSourceStatus.Running(List.of(STOPPED_PARTITION)))
                    .isNotEqualTo(new KafkaSourceStatus.Running(List.of()));
        }
    }

    @Nested
    class Stopped {

        @Test
        void isNotFailed() {
            // when / then
            assertThat(KafkaSourceStatus.Stopped.INSTANCE.isFailed()).isFalse();
        }
    }

    @Nested
    class Failed {

        @Test
        void carriesTheCauseAndIsFailed() {
            // given
            IllegalStateException cause = new IllegalStateException("authorization failed");

            // when
            KafkaSourceStatus.Failed status = new KafkaSourceStatus.Failed(cause);

            // then
            assertThat(status.cause()).isSameAs(cause);
            assertThat(status.isFailed()).isTrue();
        }

        @Test
        void equalsAnotherFailedStatusWithTheSameCause() {
            // given
            IllegalStateException cause = new IllegalStateException("authorization failed");

            // when / then
            assertThat(new KafkaSourceStatus.Failed(cause))
                    .isEqualTo(new KafkaSourceStatus.Failed(cause))
                    .hasSameHashCodeAs(new KafkaSourceStatus.Failed(cause))
                    .isNotEqualTo(new KafkaSourceStatus.Failed(new IllegalStateException("other")));
        }
    }
}
