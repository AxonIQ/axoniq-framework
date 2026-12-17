/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.configuration;

import io.axoniq.framework.kafka.subscribing.KafkaSourceStatus;
import io.axoniq.framework.kafka.subscribing.KafkaSourceStatusTestUtils;
import org.junit.jupiter.api.*;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.*;

/**
 * Test class validating the {@link KafkaConnectorStatus}.
 *
 * @author Allard Buijze
 */
class KafkaConnectorStatusTest {

    private final AtomicReference<KafkaSourceStatus> billing =
            new AtomicReference<>(KafkaSourceStatus.Stopped.INSTANCE);
    private final AtomicReference<KafkaSourceStatus> shipping =
            new AtomicReference<>(KafkaSourceStatus.Stopped.INSTANCE);

    private KafkaConnectorStatus testSubject;

    @BeforeEach
    void setUp() {
        Map<String, Supplier<KafkaSourceStatus>> sources = new LinkedHashMap<>();
        sources.put("billing", billing::get);
        sources.put("shipping", shipping::get);
        testSubject = new KafkaConnectorStatus(sources);
    }

    @Nested
    class Sources {

        @Test
        void reportsTheCurrentStatusOfEverySourceInConfigurationOrder() {
            // given
            billing.set(failed());

            // when
            Map<String, KafkaSourceStatus> result = testSubject.sources();

            // then
            assertThat(result.keySet()).containsExactly("billing", "shipping");
            assertThat(result.get("billing")).isEqualTo(billing.get());
            assertThat(result.get("shipping")).isSameAs(KafkaSourceStatus.Stopped.INSTANCE);
        }

        @Test
        void returnsAnUnmodifiableMap() {
            // when / then
            assertThatThrownBy(() -> testSubject.sources().clear())
                    .isInstanceOf(UnsupportedOperationException.class);
        }
    }

    @Nested
    class Source {

        @Test
        void reportsTheCurrentStatusOfTheNamedSource() {
            // given
            KafkaSourceStatus status = failed();
            shipping.set(status);

            // when / then
            assertThat(testSubject.source("shipping")).contains(status);
        }

        @Test
        void reportsNothingForAnUnknownName() {
            // when / then
            assertThat(testSubject.source("auditing")).isEmpty();
        }
    }

    @Nested
    class Healthy {

        @Test
        void isHealthyWhileNoSourceFailed() {
            // when / then
            assertThat(testSubject.healthy()).isTrue();
        }

        @Test
        void isUnhealthyOnceASourceFailed() {
            // given
            shipping.set(failed());

            // when / then
            assertThat(testSubject.healthy()).isFalse();
        }
    }

    @Nested
    class Including {

        @Test
        void reportsTheIncludedSourcesBesideItsOwn() {
            // given
            KafkaSourceStatus auditing = failed();

            // when
            KafkaConnectorStatus result = testSubject.including(Map.of("auditing", () -> auditing));

            // then
            assertThat(result.sources().keySet()).containsExactly("billing", "shipping", "auditing");
            assertThat(result.healthy()).isFalse();
            assertThat(testSubject.sources()).doesNotContainKey("auditing");
        }
    }

    private static KafkaSourceStatus failed() {
        return KafkaSourceStatusTestUtils.failed(new IllegalStateException("authorization failed"));
    }
}
