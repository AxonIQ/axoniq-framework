/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

/**
 * Decides what the {@link KafkaSubscribableEventSource} does with a record whose event fails to be processed.
 * <p>
 * The records of a partition are processed in order, so a failing record holds up the records after it in the same
 * partition until the policy has dealt with it. Other partitions are not affected.
 * <p>
 * The policy only sees the failures that the
 * {@link org.axonframework.messaging.eventhandling.processing.errorhandling.ErrorHandler} of the
 * {@link org.axonframework.messaging.eventhandling.processing.subscribing.SubscribingEventProcessor} propagates, as its
 * default {@link org.axonframework.messaging.eventhandling.processing.errorhandling.PropagatingErrorHandler} does. With
 * an {@link org.axonframework.messaging.eventhandling.processing.errorhandling.ErrorHandler} that logs failures
 * instead, the event counts as processed and its offset is committed.
 * <p>
 * Records that carry no event, or that cannot be deserialized or decoded, are not subject to this policy, but to the
 * {@link io.axoniq.framework.kafka.codec.UndecodableRecordPolicy}.
 * <p>
 * Failures that the event processor deals with itself, for example by putting the event in a dead-letter queue, do
 * not reach this policy either.
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
public enum FailedRecordPolicy {

    /**
     * Processes the record again after a delay, which grows exponentially with every failed attempt up to the
     * configured maximum. The record's partition is paused in the meantime. Offsets are not committed past the record
     * until it is processed successfully. This is the default.
     */
    RETRY,

    /**
     * Logs a warning and continues with the next record. The failed event is not processed again.
     */
    SKIP
}
