/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

/**
 * The mapping between events and Kafka records.
 * <p>
 * {@link io.axoniq.framework.kafka.codec.KafkaEventCodec} is the contract that publishers and consumers of a topic
 * agree on. {@link io.axoniq.framework.kafka.codec.DefaultKafkaEventCodec} implements the Axoniq Framework wire format,
 * which writes the event's identity, type and metadata as readable record headers.
 * {@link io.axoniq.framework.kafka.codec.UndecodableRecordPolicy} decides what happens to records that do not carry an
 * event, such as records written by other applications.
 */
@NullMarked
package io.axoniq.framework.kafka.codec;

import org.jspecify.annotations.NullMarked;
