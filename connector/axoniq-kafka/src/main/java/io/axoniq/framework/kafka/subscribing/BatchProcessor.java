/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import io.axoniq.framework.kafka.codec.DecodedRecord;
import io.axoniq.framework.kafka.codec.KafkaEventCodec;
import io.axoniq.framework.kafka.codec.UndecodableRecordException;
import io.axoniq.framework.kafka.codec.UndecodableRecordSupport;
import io.axoniq.framework.kafka.common.KafkaAxoniqAddon;
import io.axoniq.framework.kafka.common.KafkaResources;
import io.axoniq.framework.kafka.subscribing.PartitionState.Batch;
import io.axoniq.license.entitlement.EntitlementManager;
import io.axoniq.license.entitlement.EntitlementMessageType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.axonframework.common.FutureUtils;
import org.axonframework.common.annotation.Internal;
import org.axonframework.messaging.core.Context;
import org.axonframework.messaging.core.Context.ResourceKey;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;

/**
 * Processes the records of one partition that a {@link GroupConsumer} fetched together, one record after the other, on
 * its executor, and reports how processing ended as a {@link BatchResult}.
 * <p>
 * Every event is processed in a unit of work of its own, whose context carries the {@link KafkaResources} of its
 * record and the resources the codec decoded. Processing a batch stops at the first record that fails, that the
 * undecodable-record policy rejects, or whose task the executor rejects, and after the record in progress when the
 * member is asked to stop or the batch is {@link Batch#cancel() cancelled}. Dealing with the outcome, such as
 * committing, retrying or skipping, is left to the polling thread of the {@link GroupConsumer}.
 * <p>
 * Thread confinement: processing never runs on the polling thread, nor on the thread that completed the previous
 * record. The polling thread only submits the first record of a batch to the executor. The records of a batch are
 * processed one at a time, so each batch is touched by one thread at a time.
 * <p>
 * Internal, because it is an implementation detail of {@link GroupConsumer}.
 *
 * @param <V> the type of record value
 * @author Allard Buijze
 * @since 5.5.0
 */
@Internal
final class BatchProcessor<V> {

    private final KafkaSubscribableEventSourceConfiguration configuration;
    private final KafkaEventCodec<V> codec;
    private final BiFunction<List<? extends EventMessage>, @Nullable ProcessingContext, CompletableFuture<?>>
            subscriber;
    private final UnitOfWorkFactory unitOfWorkFactory;
    private final Executor executor;
    private final EntitlementManager entitlementManager;
    private final BooleanSupplier running;

    /**
     * How processing the records of one partition that were fetched together ended.
     */
    enum Outcome {

        /**
         * The records were processed: all of them, or those up to the record in progress when the member was asked to
         * stop or the partition was revoked.
         */
        PROCESSED,
        /**
         * Processing the event of a record failed; the {@link FailedRecordPolicy} applies to the record.
         */
        FAILED,
        /**
         * The undecodable-record policy rejected a record.
         */
        UNDECODABLE,
        /**
         * Processing a record could not start, for example because the executor rejected its task. The record is
         * retried after the backoff, without applying the {@link FailedRecordPolicy}: its event never ran.
         */
        NOT_STARTED
    }

    /**
     * The outcome of processing the records of one partition that were fetched together.
     *
     * @param batch   the batch
     * @param records the records of the batch
     * @param index   the index of the record at which processing ended: the number of records processed successfully,
     *                which equals the number of records when all were
     * @param outcome how processing ended
     * @param failure the failure of the record at {@code index}, or {@code null} when processing did not fail
     */
    record BatchResult(Batch batch,
                       List<? extends ConsumerRecord<String, ?>> records,
                       int index,
                       Outcome outcome,
                       @Nullable Throwable failure) {

        /**
         * Returns the partition the records belong to.
         *
         * @return the batch's partition
         */
        TopicPartition partition() {
            return batch.partition();
        }

        /**
         * Returns the state of the partition the records belong to.
         *
         * @return the state of the batch's partition
         */
        PartitionState state() {
            return batch.state();
        }

        /**
         * Returns whether all records of the batch were processed.
         *
         * @return {@code true} if all records were processed
         */
        boolean complete() {
            return index == records.size();
        }

        /**
         * Returns the offset to continue from: that of the record at which processing ended, or the offset after the
         * last record when all were processed. Every record before it was processed successfully.
         *
         * @return the offset to continue from
         */
        long nextOffset() {
            return complete() ? records.getLast().offset() + 1 : records.get(index).offset();
        }

        /**
         * Returns the leader epoch of the record before the {@link #nextOffset() offset to continue from}, which is
         * committed together with that offset. It is empty when processing ended at the batch's first record, or
         * when Kafka did not report the epoch.
         *
         * @return the leader epoch of the last record processed, if any
         */
        Optional<Integer> leaderEpoch() {
            return index == 0 ? Optional.empty() : records.get(index - 1).leaderEpoch();
        }

        /**
         * Returns the record at which processing ended, which failed or did not start.
         *
         * @return the record at which processing ended
         */
        ConsumerRecord<String, ?> record() {
            return records.get(index);
        }
    }

    /**
     * Constructs a processor handing the events of the records to the given {@code subscriber}.
     *
     * @param configuration      the settings of the owning source
     * @param codec              the codec that decodes records
     * @param subscriber         the subscriber that processes the events
     * @param unitOfWorkFactory  the factory of the unit of work each event is processed in
     * @param executor           the executor that processes records, off the polling thread
     * @param entitlementManager the entitlement manager processed events are claimed against
     * @param running            whether the member still runs; once it does not, processing stops after the record in
     *                           progress
     */
    BatchProcessor(KafkaSubscribableEventSourceConfiguration configuration,
                   KafkaEventCodec<V> codec,
                   BiFunction<List<? extends EventMessage>, @Nullable ProcessingContext, CompletableFuture<?>>
                           subscriber,
                   UnitOfWorkFactory unitOfWorkFactory,
                   Executor executor,
                   EntitlementManager entitlementManager,
                   BooleanSupplier running) {
        this.configuration = configuration;
        this.codec = codec;
        this.subscriber = subscriber;
        this.unitOfWorkFactory = unitOfWorkFactory;
        this.executor = executor;
        this.entitlementManager = entitlementManager;
        this.running = running;
    }

    /**
     * Processes the given {@code records} of the given {@code batch}, starting on the executor.
     *
     * @param batch   the batch the records belong to
     * @param records the records to process, in order
     * @return a future that completes, never exceptionally, with how processing ended
     */
    CompletableFuture<BatchResult> process(Batch batch, List<ConsumerRecord<String, V>> records) {
        return processAsync(batch, records, 0).handle(
                // Processing reports its failures as results; anything else is unexpected, and the batch is
                // processed again from its first record, without applying the failed-record policy.
                (result, exception) -> result != null
                        ? result
                        : new BatchResult(batch, records, 0, Outcome.NOT_STARTED, exception)
        );
    }

    /**
     * Processes the records of a batch from the given {@code index} on, starting on the executor: processing never runs
     * on the polling thread, nor on the thread that completed the previous record, even when the executor is quick to
     * start. A task the executor rejects is reported as a record that did not start, rather than as a failure of the
     * previous record, which was processed.
     */
    private CompletableFuture<BatchResult> processAsync(Batch batch,
                                                        List<ConsumerRecord<String, V>> records,
                                                        int index) {
        if (stopsBefore(batch, records, index)) {
            return CompletableFuture.completedFuture(
                    new BatchResult(batch, records, index, Outcome.PROCESSED, null)
            );
        }
        try {
            return CompletableFuture.supplyAsync(() -> processFrom(batch, records, index), executor)
                                    .thenCompose(Function.identity());
        } catch (RejectedExecutionException exception) {
            return CompletableFuture.completedFuture(
                    new BatchResult(batch, records, index, Outcome.NOT_STARTED, exception)
            );
        }
    }

    /**
     * Returns whether processing should stop before the record at the given {@code index}. That is the case when all
     * records of the batch are processed, and when the rest of the batch is no longer wanted: the member is asked to
     * stop, or the partition was revoked. The records that are not processed are then consumed again, by this member
     * or by the partition's next owner.
     */
    private boolean stopsBefore(Batch batch, List<ConsumerRecord<String, V>> records, int index) {
        boolean allProcessed = index == records.size();
        boolean restNoLongerWanted = !running.getAsBoolean() || batch.cancelled();
        return allProcessed || restNoLongerWanted;
    }

    private CompletableFuture<BatchResult> processFrom(Batch batch,
                                                       List<ConsumerRecord<String, V>> records,
                                                       int index) {
        // Checked again: the member may have been asked to stop while the task waited for a thread.
        if (stopsBefore(batch, records, index)) {
            return CompletableFuture.completedFuture(
                    new BatchResult(batch, records, index, Outcome.PROCESSED, null)
            );
        }
        ConsumerRecord<String, V> record = records.get(index);
        Optional<DecodedRecord> decoded;
        try {
            decoded = UndecodableRecordSupport.decodeOrApplyPolicy(
                    configuration.undecodableRecordPolicy(), codec, record
            );
        } catch (UndecodableRecordException rejected) {
            return CompletableFuture.completedFuture(
                    new BatchResult(batch, records, index, Outcome.UNDECODABLE, rejected)
            );
        }
        CompletableFuture<?> processed;
        try {
            processed = decoded.isPresent()
                    ? process(batch, record, decoded.get())
                    : FutureUtils.emptyCompletedFuture();
        } catch (Exception exception) {
            processed = CompletableFuture.failedFuture(exception);
        }
        return processed.handle((result, exception) -> exception)
                        .thenCompose(error -> error == null
                                ? processAsync(batch, records, index + 1)
                                : CompletableFuture.completedFuture(
                                        new BatchResult(batch, records, index, Outcome.FAILED, error)
                                ));
    }

    private CompletableFuture<?> process(Batch batch, ConsumerRecord<String, V> record, DecodedRecord decoded) {
        Context resources = KafkaResources.addToContext(decoded.resources(), record);
        EventMessage event = decoded.event();
        // Claimed before the event is handled; a failing claim fails the record, which is then handled, and claimed,
        // according to the failed-record policy. A record that is retried was claimed when it was first processed.
        if (!batch.state().isClaimed(record.offset())) {
            entitlementManager.claimMessage(KafkaAxoniqAddon.IDENTIFIER, EntitlementMessageType.EVENT, 1);
            batch.state().claimed(record.offset());
        }
        return unitOfWorkFactory.create().executeWithResult(context -> {
            ProcessingContext eventContext = context;
            for (Map.Entry<ResourceKey<?>, Object> resource : resources.resources().entrySet()) {
                eventContext = withResource(eventContext, resource.getKey(), resource.getValue());
            }
            return subscriber.apply(List.of(event), eventContext);
        });
    }

    @SuppressWarnings("unchecked")
    private static ProcessingContext withResource(ProcessingContext context, ResourceKey<?> key, Object value) {
        return context.withResource((ResourceKey<Object>) key, value);
    }
}
