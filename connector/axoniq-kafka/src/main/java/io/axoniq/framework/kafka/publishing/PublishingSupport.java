/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.publishing;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.axonframework.common.FutureUtils;
import org.axonframework.common.annotation.Internal;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;

import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

/**
 * Sending records and reporting the rejections and failures of publishing, shared by the {@link KafkaEventSink} and
 * the {@link TransactionalPublisher} of its {@link ConfirmationMode#TRANSACTIONAL} mode.
 * <p>
 * Internal, because it only serves the publishing of {@link KafkaEventSink}.
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
@Internal
final class PublishingSupport {

    private PublishingSupport() {
        // Utility class
    }

    /**
     * Registers the given {@code action} to run while the given {@code context} prepares to commit, rejecting the
     * publication when the context is already preparing to commit or past that phase. The processing context rejects
     * registering a handler for a phase it has already entered with an {@link IllegalStateException}; that is the
     * exception this method translates.
     *
     * @param context the processing context the events are published in
     * @param action  the action that confirms the context's events, run while the context prepares to commit
     * @throws IllegalStateException if the context is already preparing to commit, or past that phase
     */
    static void onPrepareCommit(ProcessingContext context, Supplier<CompletableFuture<?>> action) {
        try {
            context.onPrepareCommit(c -> action.get());
        } catch (IllegalStateException e) {
            throw new IllegalStateException(
                    "Events can no longer be published to Kafka in this processing context: it is already "
                            + "committing. Publish before the commit starts, or outside of the processing context.",
                    e
            );
        }
    }

    /**
     * Returns the exception that rejects a publication once the sink is shut down.
     *
     * @return the exception to throw
     */
    static IllegalStateException sinkShutDown() {
        return new IllegalStateException("The Kafka sink is shut down and no longer publishes events.");
    }

    /**
     * Sends the given {@code record} with the given {@code producer}, reporting its acknowledgement, or the failure
     * to send it, as a {@link KafkaPublicationException}, through the returned future.
     *
     * @param producer the producer to send with
     * @param record   the record to send
     * @param <V>      the type of record value
     * @return a future that completes when Kafka acknowledged the record
     */
    static <V> CompletableFuture<Void> send(Producer<String, V> producer, ProducerRecord<String, V> record) {
        CompletableFuture<Void> result = new CompletableFuture<>();
        try {
            producer.send(record, (metadata, error) -> {
                if (error != null) {
                    result.completeExceptionally(publicationFailure(record, error));
                } else {
                    result.complete(FutureUtils.ignoreResult(metadata));
                }
            });
        } catch (RuntimeException e) {
            result.completeExceptionally(publicationFailure(record, e));
        }
        return result;
    }

    /**
     * Returns the exception reporting that publishing the given {@code record} failed with the given {@code cause}.
     *
     * @param record the record that was not published
     * @param cause  the reason publishing failed
     * @return the exception reporting the failure
     */
    static KafkaPublicationException publicationFailure(ProducerRecord<?, ?> record, Throwable cause) {
        return new KafkaPublicationException("Publishing an event to Kafka topic [" + record.topic()
                                                     + "] failed.", cause);
    }
}
