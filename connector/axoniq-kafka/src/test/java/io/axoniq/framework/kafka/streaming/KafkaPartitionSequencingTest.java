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
import org.axonframework.conversion.PassThroughConverter;
import org.axonframework.messaging.core.LegacyResources;
import org.axonframework.messaging.core.annotation.AnnotationMessageTypeResolver;
import org.axonframework.messaging.core.annotation.ClasspathHandlerDefinition;
import org.axonframework.messaging.core.annotation.ClasspathParameterResolverFactory;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.StubProcessingContext;
import org.axonframework.messaging.eventhandling.EventHandlingComponent;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.axonframework.messaging.eventhandling.annotation.AnnotatedEventHandlingComponent;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.conversion.DelegatingEventConverter;
import org.junit.jupiter.api.*;

import static org.assertj.core.api.Assertions.*;

class KafkaPartitionSequencingTest {

    private final TopicPartition partition = new TopicPartition("parcels", 3);
    private final EventMessage event = EventTestUtils.asEventMessage("parcel dispatched");
    private final ProcessingContext context =
            new StubProcessingContext().withResource(KafkaResources.TOPIC_PARTITION, partition);

    @Test
    void sequencesTheEventsOfAnAnnotatedMethodByTheirKafkaPartition() {
        // given
        EventHandlingComponent component = annotatedComponent(new AnnotatedMethodHandler());

        // when / then
        assertThat(component.sequenceIdentifierFor(event, context)).isEqualTo(partition);
    }

    @Test
    void sequencesTheEventsOfAnAnnotatedClassByTheirKafkaPartition() {
        // given
        EventHandlingComponent component = annotatedComponent(new AnnotatedClassHandler());

        // when / then
        assertThat(component.sequenceIdentifierFor(event, context)).isEqualTo(partition);
    }

    @Test
    void sequencesOtherEventsOfAnAnnotatedHandlerPerAggregate() {
        // given - an event from another source, such as the event store
        EventHandlingComponent component = annotatedComponent(new AnnotatedMethodHandler());
        ProcessingContext eventStoreContext =
                new StubProcessingContext().withResource(LegacyResources.AGGREGATE_IDENTIFIER_KEY, "parcel-1");

        // when / then
        assertThat(component.sequenceIdentifierFor(event, eventStoreContext)).isEqualTo("parcel-1");
    }

    private static <T> EventHandlingComponent annotatedComponent(T handler) {
        return new AnnotatedEventHandlingComponent<>(
                handler,
                ClasspathParameterResolverFactory.forClass(handler.getClass()),
                ClasspathHandlerDefinition.forClass(handler.getClass()),
                new AnnotationMessageTypeResolver(),
                new DelegatingEventConverter(PassThroughConverter.INSTANCE)
        );
    }

    static class AnnotatedMethodHandler {

        @KafkaPartitionSequencing
        @EventHandler
        void on(String event) {
        }
    }

    @KafkaPartitionSequencing
    static class AnnotatedClassHandler {

        @EventHandler
        void on(String event) {
        }
    }
}
