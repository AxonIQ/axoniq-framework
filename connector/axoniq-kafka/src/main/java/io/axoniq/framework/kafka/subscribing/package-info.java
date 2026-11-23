/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

/**
 * Consuming Kafka topics in a consumer group, with a subscribing event processor.
 * <p>
 * {@link io.axoniq.framework.kafka.subscribing.KafkaSubscribableEventSource} lets Kafka divide the partitions over the
 * members of a consumer group, processes each partition in order, and commits offsets once events are processed.
 * {@link io.axoniq.framework.kafka.subscribing.FailedRecordPolicy} decides what happens to events that fail.
 */
@NullMarked
package io.axoniq.framework.kafka.subscribing;

import org.jspecify.annotations.NullMarked;
