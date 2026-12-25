/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

/**
 * Reading Kafka topics with a pooled streaming event processor.
 * <p>
 * {@link io.axoniq.framework.kafka.streaming.KafkaStreamableEventSource} reads every partition of the subscribed
 * topics, and the processor tracks its progress as a {@link io.axoniq.framework.kafka.streaming.KafkaTrackingToken} in
 * its token store. The processor decides how events are spread over its segments, typically with the
 * {@link io.axoniq.framework.kafka.streaming.KafkaPartitionSequencingPolicy}, which keeps the events of a partition in
 * order.
 */
@NullMarked
package io.axoniq.framework.kafka.streaming;

import org.jspecify.annotations.NullMarked;
