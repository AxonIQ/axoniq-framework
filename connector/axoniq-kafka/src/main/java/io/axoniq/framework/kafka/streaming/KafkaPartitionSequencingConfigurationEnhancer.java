/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.streaming;

import org.axonframework.common.annotation.RegistrationScope;
import org.axonframework.common.configuration.ComponentRegistry;
import org.axonframework.common.configuration.ConfigurationEnhancer;
import org.axonframework.common.configuration.DecoratorDefinition;
import org.axonframework.messaging.core.sequencing.HierarchicalSequencingPolicy;
import org.axonframework.messaging.core.sequencing.SequencingPolicy;
import org.axonframework.messaging.core.sequencing.SequentialPerAggregatePolicy;
import org.axonframework.messaging.core.sequencing.SequentialPolicy;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorConfiguration;

/**
 * A {@link ConfigurationEnhancer} that makes pooled streaming event processors handle events from Kafka per partition
 * by default: in order within a partition, and concurrently across partitions.
 * <p>
 * The framework's default sequencing policy sequences events per aggregate, and handles events without an aggregate
 * one at a time. Events from Kafka carry no aggregate identifier, unless they were published in the legacy format, so
 * by that default a processor would handle them strictly one at a time. This enhancer gives every
 * {@link org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor} without a
 * processor-wide {@link PooledStreamingEventProcessorConfiguration#sequencingPolicy(SequencingPolicy) sequencing
 * policy} a default that sequences:
 * <ol>
 *     <li>events with an aggregate identifier per aggregate, as the framework does;</li>
 *     <li>other events from Kafka per {@link io.axoniq.framework.kafka.common.KafkaResources#TOPIC_PARTITION topic
 *     and partition}, as the {@link KafkaPartitionSequencingPolicy} does;</li>
 *     <li>all other events one at a time, as the framework does.</li>
 * </ol>
 * Events that were not read from Kafka are thus sequenced exactly as the framework does by default, so processors
 * reading other sources, or combining Kafka with another source, keep their behavior for those events.
 * <p>
 * Like any processor-wide sequencing policy, this default only applies to event handling components that use the
 * framework's default policy. A sequencing policy configured on the processor, on an event handling component, or
 * through {@link org.axonframework.messaging.core.annotation.SequencingPolicy @SequencingPolicy} or
 * {@link KafkaPartitionSequencing @KafkaPartitionSequencing} on an event handler takes precedence. Subscribing event
 * processors are not affected.
 * <p>
 * The enhancer is registered through the {@link java.util.ServiceLoader}, so it applies whenever this module is on the
 * classpath, both with plain configuration and in Spring Boot. Disable it through
 * {@link ComponentRegistry#disableEnhancer(Class)} to fall back to the framework's default for Kafka events as well.
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
@RegistrationScope(scope = RegistrationScope.Scope.CURRENT)
public class KafkaPartitionSequencingConfigurationEnhancer implements ConfigurationEnhancer {

    /**
     * The order of the decorator that sets the default sequencing policy: after other decorators of the processor
     * configuration, so that a policy any of them sets takes precedence.
     */
    public static final int DECORATION_ORDER = Integer.MAX_VALUE;

    private static final SequencingPolicy<EventMessage> DEFAULT_POLICY = new HierarchicalSequencingPolicy<>(
            SequentialPerAggregatePolicy.INSTANCE,
            new HierarchicalSequencingPolicy<>(KafkaPartitionSequencingPolicy.INSTANCE, SequentialPolicy.INSTANCE)
    );

    /**
     * Constructs the enhancer. It is instantiated by the {@link java.util.ServiceLoader}.
     */
    public KafkaPartitionSequencingConfigurationEnhancer() {
        // stateless
    }

    @Override
    public void enhance(ComponentRegistry registry) {
        registry.registerDecorator(
                DecoratorDefinition.forType(PooledStreamingEventProcessorConfiguration.class)
                                   .<PooledStreamingEventProcessorConfiguration>with(
                                           (config, name, processor) -> processor.sequencingPolicy() == null
                                                   ? processor.sequencingPolicy(DEFAULT_POLICY)
                                                   : processor
                                   )
                                   .order(DECORATION_ORDER)
        );
    }
}
