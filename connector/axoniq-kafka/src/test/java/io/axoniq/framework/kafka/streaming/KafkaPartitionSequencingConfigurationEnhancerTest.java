/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.streaming;

import io.axoniq.framework.kafka.common.KafkaResources;
import org.apache.kafka.common.TopicPartition;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.messaging.core.LegacyResources;
import org.axonframework.messaging.core.annotation.SequencingPolicy;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.core.sequencing.SequentialPolicy;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.StubProcessingContext;
import org.axonframework.messaging.eventhandling.AsyncInMemoryStreamableEventSource;
import org.axonframework.messaging.eventhandling.EventHandlingComponent;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorModule;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorConfiguration;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.util.Optional;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.*;

class KafkaPartitionSequencingConfigurationEnhancerTest {

    private static final String PROCESSOR_NAME = "parcels";
    private static final String COMPONENT_NAME = "handler";

    private final TopicPartition partition = new TopicPartition("parcels", 3);
    private @Nullable AxonConfiguration configuration;

    @AfterEach
    void tearDown() {
        if (configuration != null) {
            configuration.shutdown();
        }
    }

    private EventHandlingComponent componentOf(Object handler,
                                               UnaryOperator<PooledStreamingEventProcessorConfiguration> custom,
                                               boolean disableEnhancer) {
        var module = EventProcessorModule.pooledStreaming(PROCESSOR_NAME)
                                         .eventHandlingComponents(c -> c.autodetected(COMPONENT_NAME,
                                                                                      cfg -> handler))
                                         .customized((cfg, c) -> custom.apply(
                                                 c.eventSource(new AsyncInMemoryStreamableEventSource())
                                         ));
        MessagingConfigurer configurer = MessagingConfigurer.create();
        if (disableEnhancer) {
            configurer.componentRegistry(
                    cr -> cr.disableEnhancer(KafkaPartitionSequencingConfigurationEnhancer.class)
            );
        }
        configuration = configurer.eventProcessing(ep -> ep.pooledStreaming(ps -> ps.processor(module)))
                                  .build();
        return configuration.getModuleConfiguration("EventProcessor[" + PROCESSOR_NAME + "]")
                            .flatMap(m -> m.getOptionalComponent(
                                    EventHandlingComponent.class,
                                    "EventHandlingComponent[" + PROCESSOR_NAME + "][" + COMPONENT_NAME + "]"
                            ))
                            .orElseThrow();
    }

    private EventHandlingComponent componentOf(Object handler) {
        return componentOf(handler, UnaryOperator.identity(), false);
    }

    private ProcessingContext fromKafka() {
        return new StubProcessingContext().withResource(KafkaResources.TOPIC_PARTITION, partition);
    }

    private static EventMessage event() {
        return EventTestUtils.asEventMessage("parcel dispatched");
    }

    private static Object sequentialIdentifier() {
        return SequentialPolicy.INSTANCE.sequenceIdentifierFor(event(), new StubProcessingContext()).orElseThrow();
    }

    @Nested
    class WithoutExplicitPolicy {

        @Test
        void sequencesEventsFromKafkaByTheirPartition() {
            // given
            EventHandlingComponent component = componentOf(new UnannotatedHandler());

            // when
            Object sequence = component.sequenceIdentifierFor(event(), fromKafka());

            // then
            assertThat(sequence).isEqualTo(partition);
        }

        @Test
        void sequencesEventsWithAnAggregateIdentifierPerAggregate() {
            // given
            EventHandlingComponent component = componentOf(new UnannotatedHandler());
            // a record published in the legacy format carries the aggregate it belongs to
            ProcessingContext context = fromKafka().withResource(LegacyResources.AGGREGATE_IDENTIFIER_KEY, "parcel-1");

            // when
            Object sequence = component.sequenceIdentifierFor(event(), context);

            // then
            assertThat(sequence).isEqualTo("parcel-1");
        }

        @Test
        void handlesEventsFromOtherSourcesOneAtATime() {
            // given
            EventHandlingComponent component = componentOf(new UnannotatedHandler());

            // when
            Object sequence = component.sequenceIdentifierFor(event(), new StubProcessingContext());

            // then
            assertThat(sequence).isEqualTo(sequentialIdentifier());
        }
    }

    @Nested
    class WithExplicitPolicy {

        @Test
        void processorPolicyTakesPrecedence() {
            // given
            EventHandlingComponent component = componentOf(
                    new UnannotatedHandler(),
                    processor -> processor.sequencingPolicy((event, context) -> Optional.of("processor-wide")),
                    false
            );

            // when
            Object sequence = component.sequenceIdentifierFor(event(), fromKafka());

            // then
            assertThat(sequence).isEqualTo("processor-wide");
        }

        @Test
        void handlerPolicyTakesPrecedence() {
            // given
            EventHandlingComponent component = componentOf(new SequentialHandler());

            // when
            Object sequence = component.sequenceIdentifierFor(event(), fromKafka());

            // then
            assertThat(sequence).isEqualTo(sequentialIdentifier());
        }
    }

    @Test
    void disablingTheEnhancerRestoresTheFrameworkDefaultForEventsFromKafka() {
        // given
        EventHandlingComponent component = componentOf(new UnannotatedHandler(), UnaryOperator.identity(), true);

        // when
        Object sequence = component.sequenceIdentifierFor(event(), fromKafka());

        // then
        assertThat(sequence).isEqualTo(sequentialIdentifier());
    }

    static class UnannotatedHandler {

        @EventHandler
        void on(String event) {
        }
    }

    static class SequentialHandler {

        @SequencingPolicy(type = SequentialPolicy.class)
        @EventHandler
        void on(String event) {
        }
    }
}
