/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.codec;

/**
 * Decides what happens to a consumed Kafka record that does not yield an event.
 * <p>
 * The Kafka event sources apply this policy to records that carry no event according to the configured
 * {@link KafkaEventCodec}, such as records another application wrote, and to malformed records: a key or value that
 * cannot be deserialized, or a record the codec rejects with an {@link UndecodableRecordException}. A skipped record
 * counts as consumed: the consumer's position moves past it.
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
public enum UndecodableRecordPolicy {

    /**
     * Skips the record and logs a warning that names the record's topic, partition and offset, and the reason it could
     * not be decoded, when there is one. This is the default.
     */
    SKIP_AND_LOG,

    /**
     * Rejects the record with an {@link UndecodableRecordException}, so that consumption stops at that record until it
     * is dealt with, for example by fixing the codec or by moving the consumer past the record.
     * <p>
     * The {@link io.axoniq.framework.kafka.streaming.KafkaStreamableEventSource} fails the event stream with the
     * exception; the processor reading it reopens the stream at that record when it retries. The
     * {@link io.axoniq.framework.kafka.subscribing.KafkaSubscribableEventSource} stops consuming the record's partition
     * at that record, whatever its {@link io.axoniq.framework.kafka.subscribing.FailedRecordPolicy}: the partition is
     * paused, offsets are never committed past the record, and the partition is consumed again from that record when it
     * is assigned again, for example after a restart. Its other partitions are not affected.
     */
    FAIL
}
