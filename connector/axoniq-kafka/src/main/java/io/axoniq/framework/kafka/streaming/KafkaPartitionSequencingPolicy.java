/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.streaming;

import io.axoniq.framework.kafka.common.KafkaResources;
import org.axonframework.messaging.core.sequencing.HierarchicalSequencingPolicy;
import org.axonframework.messaging.core.sequencing.SequencingPolicy;
import org.axonframework.messaging.core.sequencing.SequentialPerAggregatePolicy;
import org.axonframework.messaging.core.sequencing.SequentialPolicy;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.jspecify.annotations.Nullable;

import java.util.Optional;

/**
 * A {@link SequencingPolicy} that processes events of the same Kafka partition in order, and events of different
 * partitions concurrently.
 * <p>
 * It sequences events on the {@link KafkaResources#TOPIC_PARTITION topic and partition} they were consumed from, and
 * resolves no sequence identifier for events that were not consumed from Kafka. Combine it with a policy for those
 * events through a {@link HierarchicalSequencingPolicy}, for example in a processor that also reads from the event
 * store:
 * <pre>{@code
 * SimpleEventHandlingComponent.create(
 *         "parcel-projection",
 *         new HierarchicalSequencingPolicy<>(KafkaPartitionSequencingPolicy.INSTANCE,
 *                                            SequentialPerAggregatePolicy.INSTANCE)
 * );
 * }</pre>
 * Pooled streaming event processors already sequence events from Kafka per partition when no other policy applies,
 * through the {@link KafkaPartitionSequencingConfigurationEnhancer}; events with an aggregate identifier are then
 * sequenced per aggregate. Use this policy explicitly to sequence events from Kafka per partition regardless, for
 * example in a processor with a processor-wide sequencing policy of its own, or use
 * {@link KafkaPartitionSequencing @KafkaPartitionSequencing} on an event handler method or class.
 * <p>
 * A pooled streaming event processor assigns sequences to segments by hash. With fewer partitions than segments, some
 * segments stay idle.
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
public class KafkaPartitionSequencingPolicy implements SequencingPolicy<EventMessage> {

    /**
     * The shared instance of this policy.
     */
    public static final KafkaPartitionSequencingPolicy INSTANCE = new KafkaPartitionSequencingPolicy();

    /**
     * Constructs the policy. Prefer the shared {@link #INSTANCE}.
     */
    public KafkaPartitionSequencingPolicy() {
        // stateless
    }

    @Override
    public Optional<Object> sequenceIdentifierFor(EventMessage message, @Nullable ProcessingContext context) {
        return context == null
                ? Optional.empty()
                : Optional.ofNullable(context.getResource(KafkaResources.TOPIC_PARTITION));
    }

    /**
     * The policy of the {@link KafkaPartitionSequencing @KafkaPartitionSequencing} annotation, which can only name a
     * policy class to instantiate: it sequences events from Kafka per partition, and other events as the framework
     * does by default, per aggregate, and otherwise one at a time.
     */
    static final class PerPartitionOrFrameworkDefault extends HierarchicalSequencingPolicy<EventMessage> {

        PerPartitionOrFrameworkDefault() {
            super(INSTANCE,
                  new HierarchicalSequencingPolicy<>(SequentialPerAggregatePolicy.INSTANCE, SequentialPolicy.INSTANCE));
        }
    }
}
