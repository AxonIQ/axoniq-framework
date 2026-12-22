/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import org.apache.kafka.common.TopicPartition;
import org.jspecify.annotations.Nullable;

import java.util.Objects;

/**
 * A partition that a {@link KafkaSubscribableEventSource} owns, but does not progress on, as reported by
 * {@link KafkaSourceStatus.Running#stoppedPartitions()}: where it stopped, why, and the failure that made it stop.
 * <p>
 * The source creates these; applications read them, for example to report them in a health check.
 *
 * @param partition the partition that does not progress
 * @param offset    the offset of the record the partition stopped at: the rejected or retried record, or the
 *                  committed offset that no longer exists
 * @param reason    why the partition does not progress
 * @param cause     the failure that made the partition stop: the rejection of an undecodable record, the failure of
 *                  the last attempt to process a retried record, or the exception that reported a retention gap; or
 *                  {@code null} when there is none
 * @param attempts  the number of failed attempts to process the record, for a partition whose record is
 *                  {@link Reason#RETRYING retried}, or 0 for the other reasons
 * @author Allard Buijze
 * @since 5.5.0
 */
public record StoppedPartition(TopicPartition partition,
                               long offset,
                               Reason reason,
                               @Nullable Throwable cause,
                               int attempts) {

    /**
     * Why a partition does not progress.
     */
    public enum Reason {

        /**
         * The {@link io.axoniq.framework.kafka.codec.UndecodableRecordPolicy#FAIL} policy rejected the record at the
         * offset. The partition stays stopped until it is assigned again, for example after a restart.
         */
        UNDECODABLE_RECORD,

        /**
         * The committed offset no longer exists in the partition, for example because Kafka deleted its records under
         * the topic's retention settings, and the {@link io.axoniq.framework.kafka.common.RetentionGapPolicy#FAIL}
         * policy applies. The partition stays stopped until the consumer group's offsets are reset.
         */
        RETENTION_GAP,

        /**
         * Processing the event of the record at the offset failed, and the {@link FailedRecordPolicy#RETRY} policy
         * retries it, for as long as it fails.
         */
        RETRYING
    }

    /**
     * Constructs a report of the given {@code partition}, stopped at the given {@code offset} for the given
     * {@code reason}.
     */
    public StoppedPartition {
        Objects.requireNonNull(partition, "The partition must not be null.");
        Objects.requireNonNull(reason, "The reason must not be null.");
    }
}
