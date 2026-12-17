/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.springboot.kafka;

import io.axoniq.framework.kafka.common.KafkaClientFactory;
import io.axoniq.framework.kafka.configuration.KafkaConnectorStatus;
import io.axoniq.framework.kafka.subscribing.KafkaSourceStatus;
import io.axoniq.framework.springboot.actuator.kafka.KafkaConnectorHealthIndicator;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.axonframework.extension.spring.config.EventProcessorDefinition;
import org.axonframework.messaging.eventhandling.annotation.Event;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.Status;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.jmx.JmxAutoConfiguration;
import org.springframework.boot.autoconfigure.web.reactive.function.client.WebClientAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Runs a Spring Boot application with three subscribable Kafka sources, and verifies that the Kafka connector's health
 * indicator reports each of them. The {@code parcels} source cannot create its consumers, because one of its consumer
 * settings is invalid; the {@code shipments} source runs, but stops consuming a partition whose committed offset was
 * lost to retention; no processor subscribes to the {@code unused} source. Kafka validates consumer settings before
 * connecting, and the {@code shipments} source gets Kafka's mock consumers, so no broker is needed.
 *
 * @author Allard Buijze
 */
@SpringBootTest(classes = KafkaConnectorHealthIndicatorTest.TestApplication.class, properties = {
        "axon.axonserver.enabled=false",
        "axon.postgresql.enabled=false",
        "spring.main.banner-mode=off",
        "axon.kafka.subscribable-sources.parcels.topics=parcels",
        "axon.kafka.subscribable-sources.parcels.group-id=billing",
        "axon.kafka.subscribable-sources.parcels.properties.session.timeout.ms=not-a-number",
        "axon.kafka.subscribable-sources.shipments.topics=shipments",
        "axon.kafka.subscribable-sources.shipments.group-id=shipping",
        "axon.kafka.subscribable-sources.unused.topics=parcels",
        "axon.kafka.subscribable-sources.unused.group-id=auditing",
        "axon.eventhandling.processors[io.axoniq.framework.springboot.kafka].mode=subscribing",
        "axon.eventhandling.processors[io.axoniq.framework.springboot.kafka].source=parcels",
        "axon.eventhandling.processors[shipping].mode=subscribing",
        "axon.eventhandling.processors[shipping].source=shipments"
})
class KafkaConnectorHealthIndicatorTest {

    private static final TopicPartition SHIPMENTS_PARTITION = new TopicPartition("shipments", 0);

    @Autowired
    private KafkaConnectorHealthIndicator healthIndicator;

    @Autowired
    private KafkaConnectorStatus status;

    @Event(namespace = "parcels", name = "ParcelDispatched", version = "1.0")
    public record ParcelDispatched(String parcelId) {

    }

    /**
     * Handles nothing; it only gives the processor of the {@code parcels} source a handler, so that it subscribes.
     */
    public static class ParcelListener {

        @EventHandler
        public void on(ParcelDispatched event) {
        }
    }

    /**
     * Handles nothing; it only gives the processor of the {@code shipments} source a handler, so that it subscribes.
     */
    public static class ShipmentListener {

        @EventHandler
        public void on(ParcelDispatched event) {
        }
    }

    /**
     * Creates the consumers of the {@code billing} group with the {@code kafka-clients} library, which rejects their
     * invalid settings, and hands out mock consumers whose partition hits a retention gap on the first poll to the
     * other groups.
     */
    static class TestClientFactory implements KafkaClientFactory {

        private final KafkaClientFactory kafkaClients =
                KafkaClientFactory.create(Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"));

        @Override
        public KafkaClientFactory forComponent(String componentName) {
            return this;
        }

        @Override
        public KafkaClientFactory forClient(String clientName) {
            return this;
        }

        @Override
        public <K, V> Producer<K, V> createProducer(Map<String, Object> properties,
                                                    Serializer<K> keySerializer,
                                                    Serializer<V> valueSerializer) {
            return new MockProducer<>(true, null, keySerializer, valueSerializer);
        }

        @Override
        public <K, V> Consumer<K, V> createConsumer(Map<String, Object> properties,
                                                    Deserializer<K> keyDeserializer,
                                                    Deserializer<V> valueDeserializer) {
            if ("billing".equals(properties.get(ConsumerConfig.GROUP_ID_CONFIG))) {
                return kafkaClients.createConsumer(properties, keyDeserializer, valueDeserializer);
            }
            MockConsumer<K, V> consumer = mockConsumer();
            consumer.schedulePollTask(() -> {
                consumer.rebalance(List.of(SHIPMENTS_PARTITION));
                consumer.updateBeginningOffsets(Map.of(SHIPMENTS_PARTITION, 5L));
                consumer.setPollException(
                        new OffsetOutOfRangeException("retention gap", Map.of(SHIPMENTS_PARTITION, 2L))
                );
            });
            return consumer;
        }

        // The constructor taking a String, which kafka-clients 4 prefers, does not exist in the 3.x line.
        @SuppressWarnings("deprecation")
        private static <K, V> MockConsumer<K, V> mockConsumer() {
            return new MockConsumer<>(OffsetResetStrategy.NONE);
        }

        @Override
        public Admin createAdmin(Map<String, Object> properties) {
            throw new UnsupportedOperationException("Not used by subscribable sources");
        }
    }

    @SpringBootConfiguration
    @EnableAutoConfiguration(exclude = {JmxAutoConfiguration.class, WebClientAutoConfiguration.class})
    static class TestApplication {

        @Bean
        ParcelListener parcelListener() {
            return new ParcelListener();
        }

        @Bean
        ShipmentListener shipmentListener() {
            return new ShipmentListener();
        }

        @Bean
        EventProcessorDefinition shippingProcessor() {
            return EventProcessorDefinition.subscribing("shipping")
                                           .assigningHandlers(handler -> handler.beanType() == ShipmentListener.class)
                                           .notCustomized();
        }

        @Bean
        KafkaClientFactory kafkaClientFactory() {
            return new TestClientFactory();
        }
    }

    @Test
    void reportsEverySourceAndIsDownWhileOneFailed() {
        // when
        await().atMost(Duration.ofSeconds(10))
               .until(() -> !status.healthy() && stoppedPartitions(healthIndicator.health()) != null);
        Health health = healthIndicator.health();

        // then
        assertThat(health.getStatus()).isEqualTo(Status.DOWN);
        assertThat(sources(health)).containsOnlyKeys("parcels", "shipments", "unused");
        assertThat(status.source("parcels")).hasValueSatisfying(
                source -> assertThat(source).isInstanceOf(KafkaSourceStatus.Failed.class)
        );
    }

    @Test
    void reportsTheFailedSourceWithItsCause() {
        // when
        await().atMost(Duration.ofSeconds(10)).until(() -> !status.healthy());
        Map<String, Object> parcels = sources(healthIndicator.health()).get("parcels");

        // then
        assertThat(parcels).containsEntry("status", "FAILED");
        assertThat((String) parcels.get("error")).contains("ConfigException").contains("session.timeout.ms");
    }

    @Test
    void reportsThePartitionsARunningSourceStoppedConsuming() {
        // when
        await().atMost(Duration.ofSeconds(10)).until(() -> stoppedPartitions(healthIndicator.health()) != null);
        Health health = healthIndicator.health();

        // then
        assertThat(sources(health).get("shipments")).containsEntry("status", "RUNNING");
        assertThat(stoppedPartitions(health)).singleElement().satisfies(stopped -> {
            assertThat(stopped).containsEntry("partition", "shipments-0")
                               .containsEntry("offset", 2L)
                               .containsEntry("reason", "RETENTION_GAP")
                               .doesNotContainKey("attempts");
            assertThat((String) stopped.get("error")).contains("OffsetOutOfRangeException");
        });
    }

    @Test
    void reportsASourceWithoutSubscriberAsStopped() {
        // when
        Map<String, Object> unused = sources(healthIndicator.health()).get("unused");

        // then
        assertThat(unused).containsOnly(Map.entry("status", "STOPPED"));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Map<String, Object>> sources(Health health) {
        return (Map<String, Map<String, Object>>) health.getDetails().get("sources");
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> stoppedPartitions(Health health) {
        return (List<Map<String, Object>>) sources(health).get("shipments").get("stoppedPartitions");
    }
}
