/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.streaming;

import io.axoniq.framework.kafka.codec.CodecTestFixtures;
import io.axoniq.framework.kafka.common.TopicSubscription;
import org.axonframework.common.AxonConfigurationException;
import org.junit.jupiter.api.*;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KafkaStreamableEventSourceConfigurationTest {

    private final KafkaStreamableEventSourceConfiguration defaults = KafkaStreamableEventSourceConfiguration.create(
            CodecTestFixtures.defaultCodec(), TopicSubscription.topics("parcels")
    );

    @Test
    void rejectsMissingSettings() {
        // when / then
        assertThatThrownBy(() -> KafkaStreamableEventSourceConfiguration.create(null,
                                                                                TopicSubscription.topics("parcels")))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("codec");
        assertThatThrownBy(() -> KafkaStreamableEventSourceConfiguration.create(CodecTestFixtures.defaultCodec(),
                                                                                null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("subscription");
        assertThatThrownBy(() -> defaults.undecodableRecordPolicy(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("undecodableRecordPolicy");
        assertThatThrownBy(() -> defaults.retentionGapPolicy(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("retentionGapPolicy");
        assertThatThrownBy(() -> defaults.pollTimeout(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("pollTimeout");
        assertThatThrownBy(() -> defaults.metadataRefreshInterval(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("metadataRefreshInterval");
        assertThatThrownBy(() -> defaults.consumerProperties(null))
                .isInstanceOf(NullPointerException.class).hasMessageContaining("consumerProperties");
    }

    @Test
    void rejectsABufferSizeBelowOne() {
        // when / then
        assertThatThrownBy(() -> defaults.bufferSize(0))
                .isInstanceOf(AxonConfigurationException.class).hasMessageContaining("bufferSize");
    }

    @Test
    void rejectsNonPositiveDurations() {
        // when / then
        assertThatThrownBy(() -> defaults.pollTimeout(Duration.ZERO))
                .isInstanceOf(AxonConfigurationException.class).hasMessageContaining("pollTimeout");
        assertThatThrownBy(() -> defaults.metadataRefreshInterval(Duration.ofSeconds(-1)))
                .isInstanceOf(AxonConfigurationException.class).hasMessageContaining("metadataRefreshInterval");
    }
}
