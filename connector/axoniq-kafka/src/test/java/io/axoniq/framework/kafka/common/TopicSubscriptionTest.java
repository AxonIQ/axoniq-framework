/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.common;

import org.axonframework.common.AxonConfigurationException;
import org.junit.jupiter.api.*;

import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.*;

/**
 * Test class validating the {@link TopicSubscription}.
 *
 * @author Allard Buijze
 */
class TopicSubscriptionTest {

    @Nested
    class Topics {

        @Test
        void includesTheGivenTopicsOnly() {
            // when
            TopicSubscription subscription = TopicSubscription.topics("parcels", "orders");

            // then
            assertThat(subscription.includes("parcels")).isTrue();
            assertThat(subscription.includes("orders")).isTrue();
            assertThat(subscription.includes("parcels.DLT")).isFalse();
        }

        @Test
        void rejectsNoTopics() {
            // when / then
            assertThatThrownBy(TopicSubscription::topics)
                    .isInstanceOf(AxonConfigurationException.class)
                    .hasMessageContaining("At least one topic");
        }

        @Test
        void rejectsABlankTopicName() {
            // when / then - Spring binds "topics=parcels," to [parcels, ""]
            assertThatThrownBy(() -> TopicSubscription.topics("parcels", ""))
                    .isInstanceOf(AxonConfigurationException.class)
                    .hasMessageContaining("blank");
            assertThatThrownBy(() -> TopicSubscription.topics("parcels", " "))
                    .isInstanceOf(AxonConfigurationException.class);
        }
    }

    @Nested
    class TopicPattern {

        @Test
        void includesTheTopicsMatchingThePattern() {
            // when
            TopicSubscription subscription = TopicSubscription.pattern(Pattern.compile("shipping\\..*"));

            // then
            assertThat(subscription.includes("shipping.parcels")).isTrue();
            assertThat(subscription.includes("billing.invoices")).isFalse();
        }
    }
}
