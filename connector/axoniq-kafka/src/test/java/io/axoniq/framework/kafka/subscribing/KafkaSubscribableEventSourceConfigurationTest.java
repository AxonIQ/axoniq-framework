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
import org.junit.jupiter.api.*;

import java.time.Duration;

import static org.assertj.core.api.Assertions.*;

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
        assertThatThrownBy(() -> defaults.failedRecordPolicy(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("failedRecordPolicy");
        assertThatThrownBy(() -> defaults.undecodableRecordPolicy(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("undecodableRecordPolicy");
        assertThatThrownBy(() -> defaults.initialPosition(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("initialPosition");
        assertThatThrownBy(() -> defaults.retentionGapPolicy(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("retentionGapPolicy");
        assertThatThrownBy(() -> defaults.consumerProperties(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("consumerProperties");
    }

    @Test
    void rejectsABlankGroupIdentifier() {
        // when / then
        assertThatThrownBy(() -> KafkaSubscribableEventSourceConfiguration.create(
                CodecTestFixtures.defaultCodec(), TopicSubscription.topics("parcels"), " "
        )).isInstanceOf(IllegalArgumentException.class).hasMessageContaining("groupId");
    }

    @Test
    void rejectsAConsumerCountBelowOne() {
        // when / then
        assertThatThrownBy(() -> defaults.consumerCount(0))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("consumerCount");
    }

    @Test
    void rejectsAnInitialRetryBackoffAboveTheMaximum() {
        // when / then
        assertThatThrownBy(() -> defaults.retryBackoff(Duration.ofMinutes(1), Duration.ofSeconds(30)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retryInitialBackoff")
                .hasMessageContaining("retryMaxBackoff");
    }

    @Test
    void rejectsNonPositiveDurations() {
        // when / then
        assertThatThrownBy(() -> defaults.retryBackoff(Duration.ZERO, Duration.ofSeconds(1)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("retryInitialBackoff");
        assertThatThrownBy(() -> defaults.retryBackoff(Duration.ofSeconds(1), Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("retryMaxBackoff");
        assertThatThrownBy(() -> defaults.pollTimeout(Duration.ofMillis(-1)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("pollTimeout");
        assertThatThrownBy(() -> defaults.revocationTimeout(Duration.ZERO))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("revocationTimeout");
    }
}
