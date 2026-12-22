/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.streaming;

import org.axonframework.messaging.core.annotation.SequencingPolicy;

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Processes the events an event handler receives from Kafka per partition: in order within a partition, and
 * concurrently across partitions. See {@link KafkaPartitionSequencingPolicy}. Other events are sequenced as the
 * framework does by default: per aggregate, and otherwise one at a time.
 * <p>
 * {@link org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor Pooled
 * streaming event processors} sequence events from Kafka per partition by default, so this annotation is only
 * needed to override another policy: a sequencing policy configured on the processor, or per-aggregate sequencing of
 * events published in the legacy format, which carry an aggregate identifier. See
 * {@link KafkaPartitionSequencingConfigurationEnhancer}.
 * <p>
 * Place it on an event handler method, or on a class. When placed on a class, it applies to <b>all</b> event handler
 * methods of that class.
 * <pre>{@code
 * @KafkaPartitionSequencing
 * @EventHandler
 * void on(ParcelDispatched event) {
 *     // ...
 * }
 * }</pre>
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
@Target({ElementType.METHOD, ElementType.TYPE, ElementType.ANNOTATION_TYPE})
@Retention(RetentionPolicy.RUNTIME)
@Documented
@SequencingPolicy(type = KafkaPartitionSequencingPolicy.PerPartitionOrFrameworkDefault.class)
public @interface KafkaPartitionSequencing {

}
