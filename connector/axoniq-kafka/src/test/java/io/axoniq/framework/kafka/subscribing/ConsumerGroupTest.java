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
import io.axoniq.framework.kafka.utils.RecordingEntitlementManager;
import io.axoniq.framework.kafka.utils.RecordingKafkaClientFactory;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.ConfigException;
import org.axonframework.common.FutureUtils;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class ConsumerGroupTest {

    private final RecordingKafkaClientFactory clientFactory = new RecordingKafkaClientFactory(true);
    private @Nullable ConsumerGroup<byte[]> testSubject;

    @AfterEach
    void tearDown() {
        if (testSubject != null) {
            assertThat(testSubject.stop()).succeedsWithin(Duration.ofSeconds(10));
        }
    }

    private static KafkaSubscribableEventSourceConfiguration configuration() {
        return KafkaSubscribableEventSourceConfiguration.create(
                                                                CodecTestFixtures.defaultCodec(),
                                                                TopicSubscription.topics("parcels"),
                                                                "billing"
                                                        )
                                                        .withPollTimeout(Duration.ofMillis(10))
                                                        .withRevocationTimeout(Duration.ofMillis(200))
                                                        .withRetryBackoff(Duration.ofMillis(10), Duration.ofMillis(50));
    }

    private ConsumerGroup<byte[]> start(KafkaSubscribableEventSourceConfiguration configuration) {
        ConsumerGroup<byte[]> group = new ConsumerGroup<>(clientFactory,
                                                          configuration,
                                                          CodecTestFixtures.defaultCodec(),
                                                          UnitOfWorkTestUtils.SIMPLE_FACTORY,
                                                          new RecordingEntitlementManager());
        testSubject = group;
        group.start((events, context) -> FutureUtils.emptyCompletedFuture());
        return group;
    }

    @Nested
    class Starting {

        @Test
        void startsTheConfiguredNumberOfMembersEachWithAClientNameOfItsOwn() {
            // when
            start(configuration().withConsumerCount(3));

            // then
            await().atMost(Duration.ofSeconds(5)).until(() -> clientFactory.consumers().size() == 3);
            assertThat(clientFactory.consumerClientNames()).containsExactlyInAnyOrder("0", "1", "2");
        }

        @Test
        void givesEveryMemberAGroupInstanceIdentifierOfItsOwn() {
            // when
            start(configuration().withConsumerCount(2)
                                 .withConsumerProperties(Map.of(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, "node-1")));

            // then
            await().atMost(Duration.ofSeconds(5)).until(() -> clientFactory.consumers().size() == 2);
            assertThat(clientFactory.consumerProperties())
                    .extracting(properties -> properties.get(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG))
                    .containsExactlyInAnyOrder("node-1-0", "node-1-1");
        }
    }

    @Nested
    class Failures {

        @Test
        void reportsAMemberFailureThatRetryingCannotResolve() {
            // given
            clientFactory.failConsumerCreationWith(
                    new KafkaException("Failed to construct kafka consumer", new ConfigException("bad settings"))
            );

            // when
            ConsumerGroup<byte[]> group = start(configuration());

            // then
            assertThat(group.failure()).failsWithin(Duration.ofSeconds(5))
                                       .withThrowableThat()
                                       .havingRootCause()
                                       .isInstanceOf(ConfigException.class);
        }

        @Test
        void doesNotReportTransientMemberFailures() {
            // given
            clientFactory.failConsumerCreationWith(new KafkaException("broker unavailable"));

            // when
            ConsumerGroup<byte[]> group = start(configuration());

            // then - the member keeps retrying to create its consumer
            await().atMost(Duration.ofSeconds(5)).until(() -> clientFactory.consumerProperties().size() > 1);
            assertThat(group.failure()).isNotDone();
        }
    }

    @Nested
    class Stopping {

        @Test
        void stopsAllMembers() {
            // given
            ConsumerGroup<byte[]> group = start(configuration().withConsumerCount(2));
            await().atMost(Duration.ofSeconds(5)).until(() -> clientFactory.consumers().size() == 2);

            // when
            assertThat(group.stop()).succeedsWithin(Duration.ofSeconds(10));

            // then
            assertThat(clientFactory.<byte[]>consumers()).allMatch(MockConsumer::closed);
        }

        @Test
        void leavesAnExecutorTheApplicationProvidesRunning() {
            // given
            ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
            ConsumerGroup<byte[]> group = start(configuration().withExecutor(executor));

            try {
                // when
                assertThat(group.stop()).succeedsWithin(Duration.ofSeconds(10));

                // then
                assertThat(executor.isShutdown()).isFalse();
            } finally {
                executor.shutdownNow();
            }
        }
    }
}
