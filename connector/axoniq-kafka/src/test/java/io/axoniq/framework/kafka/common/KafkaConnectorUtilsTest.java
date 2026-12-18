/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.common;

import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.common.KafkaException;
import org.axonframework.common.AxonConfigurationException;
import org.junit.jupiter.api.*;

import java.time.Duration;

import static org.assertj.core.api.Assertions.*;

class KafkaConnectorUtilsTest {

    @Nested
    class CloseQuietly {

        @Test
        void closesTheConsumer() {
            // given
            MockConsumer<String, String> consumer = mockConsumer();

            // when
            KafkaConnectorUtils.closeQuietly(consumer, Duration.ofSeconds(1));

            // then
            assertThat(consumer.closed()).isTrue();
        }

        @Test
        void doesNotThrowWhenClosingFails() {
            // given
            @SuppressWarnings("deprecation")
            MockConsumer<String, String> consumer = new MockConsumer<>(OffsetResetStrategy.NONE) {
                @Override
                public synchronized void close(Duration timeout) {
                    throw new KafkaException("close failed");
                }
            };

            // when / then
            assertThatNoException().isThrownBy(() -> KafkaConnectorUtils.closeQuietly(consumer, Duration.ZERO));
        }

        // The constructor taking a String, which kafka-clients 4 prefers, does not exist in the 3.x line.
        @SuppressWarnings("deprecation")
        private static MockConsumer<String, String> mockConsumer() {
            return new MockConsumer<>(OffsetResetStrategy.NONE);
        }
    }

    @Nested
    class RequirePositive {

        @Test
        void returnsAPositiveDuration() {
            // given
            Duration duration = Duration.ofMillis(1);

            // when / then
            assertThat(KafkaConnectorUtils.requirePositive(duration, "poll timeout")).isSameAs(duration);
        }

        @Test
        void rejectsZeroAndNegativeDurationsNamingTheSetting() {
            // when / then
            assertThatExceptionOfType(AxonConfigurationException.class)
                    .isThrownBy(() -> KafkaConnectorUtils.requirePositive(Duration.ZERO, "poll timeout"))
                    .withMessage("The poll timeout must be positive.");
            assertThatExceptionOfType(AxonConfigurationException.class)
                    .isThrownBy(() -> KafkaConnectorUtils.requirePositive(Duration.ofMillis(-1), "poll timeout"))
                    .withMessage("The poll timeout must be positive.");
        }

        @Test
        @SuppressWarnings("DataFlowIssue")
        void rejectsANullDurationNamingTheSetting() {
            // when / then
            assertThatNullPointerException()
                    .isThrownBy(() -> KafkaConnectorUtils.requirePositive(null, "poll timeout"))
                    .withMessage("The poll timeout must not be null.");
        }
    }
}
