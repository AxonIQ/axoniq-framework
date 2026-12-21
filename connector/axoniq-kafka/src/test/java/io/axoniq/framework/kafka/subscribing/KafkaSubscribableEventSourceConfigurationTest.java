/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import io.axoniq.framework.kafka.codec.CodecTestFixtures;
import io.axoniq.framework.kafka.common.TopicSubscription;
import org.axonframework.common.AxonConfigurationException;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.*;
import org.junit.jupiter.params.provider.*;

import java.time.Duration;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaSubscribableEventSourceConfigurationTest {

    private final KafkaSubscribableEventSourceConfiguration defaults =
            KafkaSubscribableEventSourceConfiguration.create(CodecTestFixtures.defaultCodec(),
                                                             TopicSubscription.topics("parcels"),
                                                             "billing");

    @Test
    void rejectsMissingSettings() {
        // when / then
        assertThatThrownBy(() -> KafkaSubscribableEventSourceConfiguration.create(
                null, TopicSubscription.topics("parcels"), "billing"
        )).isInstanceOf(NullPointerException.class).hasMessageContaining("codec");
        assertThatThrownBy(() -> KafkaSubscribableEventSourceConfiguration.create(
                CodecTestFixtures.defaultCodec(), null, "billing"
        )).isInstanceOf(NullPointerException.class).hasMessageContaining("subscription");
        assertThatThrownBy(() -> KafkaSubscribableEventSourceConfiguration.create(
                CodecTestFixtures.defaultCodec(), TopicSubscription.topics("parcels"), null
        )).isInstanceOf(NullPointerException.class).hasMessageContaining("groupId");
        assertThatThrownBy(() -> defaults.withFailedRecordPolicy(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("failedRecordPolicy");
        assertThatThrownBy(() -> defaults.withUndecodableRecordPolicy(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("undecodableRecordPolicy");
        assertThatThrownBy(() -> defaults.withInitialPosition(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("initialPosition");
        assertThatThrownBy(() -> defaults.withRetentionGapPolicy(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("retentionGapPolicy");
        assertThatThrownBy(() -> defaults.withConsumerProperties(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("consumerProperties");
        assertThatThrownBy(() -> defaults.withThreadFactory(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("threadFactory");
    }

    @Test
    void rejectsABlankGroupIdentifier() {
        // when / then
        assertThatThrownBy(() -> KafkaSubscribableEventSourceConfiguration.create(
                CodecTestFixtures.defaultCodec(), TopicSubscription.topics("parcels"), " "
        )).isInstanceOf(AxonConfigurationException.class).hasMessageContaining("groupId");
    }

    @Test
    void rejectsAConsumerCountBelowOne() {
        // when / then
        assertThatThrownBy(() -> defaults.withConsumerCount(0))
                .isInstanceOf(AxonConfigurationException.class).hasMessageContaining("consumerCount");
    }

    @Test
    void rejectsAMaxBatchSizeBelowOne() {
        // when / then
        assertThatThrownBy(() -> defaults.withMaxBatchSize(0))
                .isInstanceOf(AxonConfigurationException.class).hasMessageContaining("maxBatchSize");
    }

    @Test
    void rejectsAnInitialRetryBackoffAboveTheMaximum() {
        // when / then
        assertThatThrownBy(() -> defaults.withRetryBackoff(Duration.ofMinutes(1), Duration.ofSeconds(30)))
                .isInstanceOf(AxonConfigurationException.class)
                .hasMessageContaining("retryInitialBackoff")
                .hasMessageContaining("retryMaxBackoff");
    }

    @Test
    void rejectsNonPositiveDurations() {
        // when / then
        assertThatThrownBy(() -> defaults.withRetryBackoff(Duration.ZERO, Duration.ofSeconds(1)))
                .isInstanceOf(AxonConfigurationException.class).hasMessageContaining("retryInitialBackoff");
        assertThatThrownBy(() -> defaults.withRetryBackoff(Duration.ofSeconds(1), Duration.ZERO))
                .isInstanceOf(AxonConfigurationException.class).hasMessageContaining("retryMaxBackoff");
        assertThatThrownBy(() -> defaults.withPollTimeout(Duration.ofMillis(-1)))
                .isInstanceOf(AxonConfigurationException.class).hasMessageContaining("pollTimeout");
        assertThatThrownBy(() -> defaults.withRevocationTimeout(Duration.ZERO))
                .isInstanceOf(AxonConfigurationException.class).hasMessageContaining("revocationTimeout");
    }

    @ParameterizedTest
    @MethodSource("discardingPolicies")
    void rejectsAnExecutorThatDiscardsTasks(RejectedExecutionHandler discardingPolicy) {
        // given
        ThreadPoolExecutor discarding = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
                                                               new LinkedBlockingQueue<>(), discardingPolicy);

        try {
            // when / then
            assertThatThrownBy(() -> defaults.withExecutor(discarding))
                    .isInstanceOf(AxonConfigurationException.class)
                    .hasMessageContaining("discards tasks");
        } finally {
            discarding.shutdown();
        }
    }

    @Test
    void rejectsAnExecutorThatRunsTasksOnTheSubmittingThread() {
        // given
        ThreadPoolExecutor callerRuns = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
                                                               new LinkedBlockingQueue<>(),
                                                               new ThreadPoolExecutor.CallerRunsPolicy());

        try {
            // when / then
            assertThatThrownBy(() -> defaults.withExecutor(callerRuns))
                    .isInstanceOf(AxonConfigurationException.class)
                    .hasMessageContaining("polling thread");
        } finally {
            callerRuns.shutdown();
        }
    }

    @Test
    void acceptsAnExecutorThatRejectsTasks() {
        // given
        ThreadPoolExecutor aborting = new ThreadPoolExecutor(1, 1, 0, TimeUnit.SECONDS,
                                                             new LinkedBlockingQueue<>());

        try {
            // when
            KafkaSubscribableEventSourceConfiguration result = defaults.withExecutor(aborting);

            // then
            assertThat(result.executor()).isSameAs(aborting);
        } finally {
            aborting.shutdown();
        }
    }

    static Stream<RejectedExecutionHandler> discardingPolicies() {
        return Stream.of(new ThreadPoolExecutor.DiscardPolicy(), new ThreadPoolExecutor.DiscardOldestPolicy());
    }
}
