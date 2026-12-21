/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.publishing;

import io.axoniq.framework.kafka.codec.CodecTestFixtures;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.axonframework.common.AxonConfigurationException;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Executor;

import static org.assertj.core.api.Assertions.*;

class KafkaEventSinkConfigurationTest {

    private final KafkaEventSinkConfiguration defaults =
            KafkaEventSinkConfiguration.create(CodecTestFixtures.defaultCodec(), TopicResolver.fixed("parcels"));

    @Nested
    class Validation {

        @Test
        void rejectsMissingSettings() {
            // when / then
            assertThatThrownBy(() -> KafkaEventSinkConfiguration.create(null, TopicResolver.fixed("parcels")))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("codec");
            assertThatThrownBy(() -> KafkaEventSinkConfiguration.create(CodecTestFixtures.defaultCodec(), null))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("topicResolver");
            assertThatThrownBy(() -> defaults.withRecordKeyResolver(null))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("recordKeyResolver");
            assertThatThrownBy(() -> defaults.withConfirmationMode(null))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("confirmationMode");
            assertThatThrownBy(() -> defaults.withAckTimeout(null))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("ackTimeout");
            assertThatThrownBy(() -> defaults.withTransactionalIdPrefix(null))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("transactionalIdPrefix");
            assertThatThrownBy(() -> defaults.withProducerProperties(null))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("producerProperties");
            assertThatThrownBy(() -> defaults.withCommitExecutor(null))
                    .isInstanceOf(NullPointerException.class).hasMessageContaining("commitExecutor");
        }

        @Test
        void rejectsANonPositiveAcknowledgementTimeout() {
            // when / then
            assertThatThrownBy(() -> defaults.withAckTimeout(Duration.ZERO))
                    .isInstanceOf(AxonConfigurationException.class).hasMessageContaining("ackTimeout");
            assertThatThrownBy(() -> defaults.withAckTimeout(Duration.ofSeconds(-1)))
                    .isInstanceOf(AxonConfigurationException.class).hasMessageContaining("ackTimeout");
        }

        @Test
        void rejectsABlankTransactionalIdentifierPrefix() {
            // when / then
            assertThatThrownBy(() -> defaults.withTransactionalIdPrefix(" "))
                    .isInstanceOf(AxonConfigurationException.class).hasMessageContaining("transactionalIdPrefix");
        }

        @Test
        void rejectsANonPositiveNumberOfIdleProducers() {
            // when / then
            assertThatThrownBy(() -> defaults.withMaxIdleProducers(0))
                    .isInstanceOf(AxonConfigurationException.class).hasMessageContaining("maxIdleProducers");
        }

        @Test
        void rejectsATransactionalIdentifierInTheProducerProperties() {
            // when / then - the sink sets the transactional identifiers of its producers itself
            assertThatThrownBy(() -> defaults.withProducerProperties(
                    Map.of(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "parcels-1")
            )).isInstanceOf(AxonConfigurationException.class).hasMessageContaining("transactional.id");
        }
    }

    @Nested
    class Settings {

        @Test
        void withMethodsReturnAModifiedCopy() {
            // given
            Executor executor = Runnable::run;

            // when
            KafkaEventSinkConfiguration changed = defaults.withConfirmationMode(ConfirmationMode.TRANSACTIONAL)
                                                          .withTransactionalIdPrefix("parcels-1-")
                                                          .withCommitExecutor(executor)
                                                          .withMaxIdleProducers(3)
                                                          .withProducerProperties(Map.of("linger.ms", 5));

            // then
            assertThat(changed).isNotSameAs(defaults);
            assertThat(defaults.confirmationMode()).isEqualTo(KafkaEventSinkConfiguration.DEFAULT_CONFIRMATION_MODE);
            assertThat(defaults.transactionalIdPrefix()).isNull();
            assertThat(changed.confirmationMode()).isEqualTo(ConfirmationMode.TRANSACTIONAL);
            assertThat(changed.transactionalIdPrefix()).isEqualTo("parcels-1-");
            assertThat(changed.commitExecutor()).isSameAs(executor);
            assertThat(changed.maxIdleProducers()).isEqualTo(3);
            assertThat(changed.producerProperties()).containsEntry("linger.ms", 5);
        }

        @Test
        void startsWithTheDefaults() {
            // when / then
            assertThat(defaults.confirmationMode()).isEqualTo(KafkaEventSinkConfiguration.DEFAULT_CONFIRMATION_MODE);
            assertThat(defaults.ackTimeout()).isEqualTo(KafkaEventSinkConfiguration.DEFAULT_ACK_TIMEOUT);
            assertThat(defaults.transactionalIdPrefix()).isNull();
            assertThat(defaults.commitExecutor()).isNull();
            assertThat(defaults.maxIdleProducers()).isEqualTo(KafkaEventSinkConfiguration.DEFAULT_MAX_IDLE_PRODUCERS);
            assertThat(defaults.producerProperties()).isEmpty();
        }
    }
}
