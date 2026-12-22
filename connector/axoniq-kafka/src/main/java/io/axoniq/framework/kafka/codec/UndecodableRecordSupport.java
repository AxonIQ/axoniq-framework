/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.codec;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.axonframework.common.annotation.Internal;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;

/**
 * Applies an {@link UndecodableRecordPolicy} to the records a Kafka event source consumes: decodes each record with the
 * configured {@link KafkaEventCodec}, and skips or rejects the records that yield no event, as the policy prescribes.
 * <p>
 * Internal, because the Kafka event sources in the streaming and subscribing packages apply the policy for every record
 * they consume; applications choose a policy, but do not apply it themselves.
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
@Internal
public final class UndecodableRecordSupport {

    // Logs under the policy's name, which is the category applications know from the configuration.
    private static final Logger logger = LoggerFactory.getLogger(UndecodableRecordPolicy.class);

    private UndecodableRecordSupport() {
        // static helpers
    }

    /**
     * Decodes the given {@code record} with the given {@code codec}, applying the given {@code policy} when the record
     * yields no event. Any exception the codec throws makes the record undecodable.
     *
     * @param policy the policy to apply when the record yields no event
     * @param codec  the codec that decodes the record
     * @param record the record to decode
     * @param <V>    the type of record value
     * @return the decoded record, or an empty {@link Optional} when the policy skipped the record
     * @throws UndecodableRecordException if the policy rejects the record
     */
    public static <V> Optional<DecodedRecord> decodeOrApplyPolicy(UndecodableRecordPolicy policy,
                                                                  KafkaEventCodec<V> codec,
                                                                  ConsumerRecord<String, V> record) {
        Optional<DecodedRecord> decoded;
        try {
            decoded = codec.decode(record);
        } catch (RuntimeException exception) {
            handle(policy, new TopicPartition(record.topic(), record.partition()), record.offset(), exception);
            return Optional.empty();
        }
        if (decoded.isEmpty()) {
            handle(policy, new TopicPartition(record.topic(), record.partition()), record.offset(), null);
        }
        return decoded;
    }

    /**
     * Applies the given {@code policy} to the record at the given {@code offset} of the given {@code partition}, which
     * yields no event. It also serves records that are not available as a {@link ConsumerRecord}, such as a record
     * whose key or value cannot be deserialized.
     *
     * @param policy    the policy to apply
     * @param partition the partition of the record
     * @param offset    the offset of the record
     * @param cause     the reason the record could not be decoded, or {@code null} when it simply carries no event
     * @throws UndecodableRecordException if the policy rejects the record
     */
    public static void handle(UndecodableRecordPolicy policy,
                              TopicPartition partition,
                              long offset,
                              @Nullable Throwable cause) {
        // A switch expression, so that a new policy fails to compile until it is handled here.
        UndecodableRecordException rejection = switch (policy) {
            case SKIP_AND_LOG -> {
                skipAndLog(partition, offset, cause);
                yield null;
            }
            case FAIL -> rejection(partition, offset, cause);
        };
        if (rejection != null) {
            throw rejection;
        }
    }

    private static void skipAndLog(TopicPartition partition, long offset, @Nullable Throwable cause) {
        if (cause == null) {
            logger.warn("Skipping the record at offset [{}] of partition [{}] on topic [{}]: it does not carry "
                                + "an event in the format of the configured codec.",
                        offset, partition.partition(), partition.topic());
        } else {
            logger.warn("Skipping the record at offset [{}] of partition [{}] on topic [{}]: it cannot be "
                                + "decoded.",
                        offset, partition.partition(), partition.topic(), cause);
        }
    }

    private static UndecodableRecordException rejection(TopicPartition partition,
                                                        long offset,
                                                        @Nullable Throwable cause) {
        String record = "The record at offset [" + offset + "] of partition [" + partition.partition()
                + "] on topic [" + partition.topic() + "] ";
        if (cause == null) {
            return new UndecodableRecordException(
                    record + "does not carry an event in the format of the configured codec."
            );
        }
        return new UndecodableRecordException(record + "cannot be decoded: " + cause.getMessage(), cause);
    }
}
