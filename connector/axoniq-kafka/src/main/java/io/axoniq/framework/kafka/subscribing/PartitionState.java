/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.axonframework.common.annotation.Internal;
import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * What a {@link GroupConsumer} keeps track of for one partition it owns: the batch of records in progress, the offset
 * to commit next, the retry of a failed record, the reason the partition does not progress, if any, and the records
 * claimed against the entitlement.
 * <p>
 * Its transitions keep one invariant for the offset to commit: <b>it never passes a record that was not processed
 * successfully or skipped</b>. Every transition that moves it says why the records before the new offset are done:
 * {@link #processedBefore(long)} and {@link #movedTo(long)} take the offset after the records that were processed or
 * skipped, {@link #startsAt(long)} the position a partition without a
 * committed offset starts consuming from, and {@link #retrying} and {@link #rejectedAt} the offset of the record the
 * partition is held at, never one past it.
 * <p>
 * Thread confinement: the state is created, changed and discarded on the polling thread of its
 * {@link GroupConsumer}, with three exceptions. {@link #stopped()} may be read from any thread, to report the status of
 * the source. {@link #isClaimed(long)} and {@link #claimed(long)} are called by the threads that process the
 * partition's records, one record at a time. And {@link Batch#cancelled()} is read by those threads, to stop
 * processing a batch after the record in progress.
 * <p>
 * Internal, because it is an implementation detail of {@link GroupConsumer}.
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
@Internal
final class PartitionState {

    private static final long NONE = -1;

    private final TopicPartition partition;
    private @Nullable Batch inFlight;
    private @Nullable OffsetAndMetadata pendingCommit;
    private int attempts;
    private @Nullable Long retryAt;
    private volatile @Nullable StoppedPartition stopped;
    private volatile long claimedUpTo = NONE;

    /**
     * The records of one partition that were fetched together, while they are processed.
     * <p>
     * Internal, because it only tracks the processing of a {@link GroupConsumer}.
     */
    @Internal
    static final class Batch {

        private final PartitionState state;
        private volatile boolean cancelled;
        private @Nullable CompletableFuture<?> result;

        private Batch(PartitionState state) {
            this.state = state;
        }

        /**
         * Returns the state of the partition the records belong to.
         *
         * @return the state of the batch's partition
         */
        PartitionState state() {
            return state;
        }

        /**
         * Returns the partition the records belong to.
         *
         * @return the batch's partition
         */
        TopicPartition partition() {
            return state.partition;
        }

        /**
         * Returns whether processing should stop after the record in progress, because the member is no longer
         * interested in the outcome of the rest of the batch.
         *
         * @return {@code true} if the batch was cancelled
         */
        boolean cancelled() {
            return cancelled;
        }

        /**
         * Asks the threads that process the batch to stop after the record in progress.
         */
        void cancel() {
            cancelled = true;
        }

        /**
         * Returns the future that completes when processing the batch ended, or {@code null} before it started.
         *
         * @return the future of the batch's outcome, or {@code null}
         */
        @Nullable CompletableFuture<?> result() {
            return result;
        }

        /**
         * Sets the future that completes when processing the batch ended.
         *
         * @param result the future of the batch's outcome
         */
        void processing(CompletableFuture<?> result) {
            this.result = result;
        }
    }

    /**
     * Constructs the state of the given {@code partition}, with nothing in progress and nothing to commit.
     *
     * @param partition the partition this state belongs to
     */
    PartitionState(TopicPartition partition) {
        this.partition = Objects.requireNonNull(partition, "The partition may not be null.");
    }

    /**
     * Returns the partition this state belongs to.
     *
     * @return the partition
     */
    TopicPartition partition() {
        return partition;
    }

    /**
     * Starts a new batch for records fetched from the partition, as the batch in progress.
     *
     * @return the new batch
     */
    Batch startBatch() {
        Batch batch = new Batch(this);
        inFlight = batch;
        return batch;
    }

    /**
     * Returns the batch in progress, or {@code null} when none is.
     *
     * @return the batch in progress, or {@code null}
     */
    @Nullable Batch inFlight() {
        return inFlight;
    }

    /**
     * Returns whether the given {@code batch} is the batch in progress: a batch that was completed or cancelled since
     * is not.
     *
     * @param batch the batch to check
     * @return {@code true} if the given batch is the one in progress
     */
    boolean isInFlight(Batch batch) {
        return inFlight == batch;
    }

    /**
     * Marks the batch in progress as completed: its outcome is being dealt with.
     */
    void completed() {
        inFlight = null;
    }

    /**
     * Cancels the batch in progress, if any, so that processing stops after the record in progress.
     */
    void cancelInFlight() {
        Batch batch = inFlight;
        if (batch != null) {
            batch.cancel();
        }
    }

    /**
     * Records that every record before the given {@code nextOffset} was processed successfully or skipped, without
     * resolving the reason the partition did not progress, if any.
     * <p>
     * The offset is committed with the given {@code leaderEpoch}, the leader epoch of the record before it, which lets
     * Kafka detect that the partition's log was truncated after an unclean leader election. It is empty when that
     * record is not known, for example for a position that a seek moved the consumer to.
     *
     * @param nextOffset  the offset of the first record that was not processed yet
     * @param leaderEpoch the leader epoch of the record before the {@code nextOffset}, if known
     */
    void processedBefore(long nextOffset, Optional<Integer> leaderEpoch) {
        pendingCommit = new OffsetAndMetadata(nextOffset, leaderEpoch, "");
    }

    /**
     * Records that the partition moved past the record it was held at, if any: every record before the given
     * {@code nextOffset} was processed successfully or skipped. Retry attempts start afresh, and the partition is no
     * longer reported as stopped.
     *
     * @param nextOffset  the offset of the first record that was not processed yet
     * @param leaderEpoch the leader epoch of the record before the {@code nextOffset}, if known
     */
    void movedTo(long nextOffset, Optional<Integer> leaderEpoch) {
        attempts = 0;
        stopped = null;
        processedBefore(nextOffset, leaderEpoch);
    }

    /**
     * Records the position a partition without a committed offset starts consuming from: the records before it are
     * not consumed.
     *
     * @param position the offset of the first record to consume
     */
    void startsAt(long position) {
        processedBefore(position, Optional.empty());
    }

    /**
     * Records that the record at the given {@code offset} is retried, because processing its event failed or did not
     * start. The partition is held at that record and reported as {@link StoppedPartition.Reason#RETRYING retrying}.
     *
     * @param offset      the offset of the record that is retried
     * @param progressed  whether records before it were processed since the previous failure, which makes it a
     *                    different record than the one retried before, if any
     * @param failure     the failure of the record
     * @param leaderEpoch the leader epoch of the record before it, if known
     * @return the number of times processing the record failed, counting this failure
     */
    int retrying(long offset, boolean progressed, Throwable failure, Optional<Integer> leaderEpoch) {
        if (progressed) {
            attempts = 0;
        }
        attempts++;
        stopped = new StoppedPartition(partition, offset, StoppedPartition.Reason.RETRYING, failure, attempts);
        processedBefore(offset, leaderEpoch);
        return attempts;
    }

    /**
     * Schedules resuming the partition, to retry its record, at the given time.
     *
     * @param nanoTime the time to resume at, as {@link System#nanoTime()} returns it
     */
    void retryAt(long nanoTime) {
        retryAt = nanoTime;
    }

    /**
     * Returns whether the scheduled retry is due at the given time, in which case it is no longer scheduled.
     *
     * @param now the current time, as {@link System#nanoTime()} returns it
     * @return {@code true} if the partition should resume now to retry its record
     */
    boolean retryDue(long now) {
        Long due = retryAt;
        if (due != null && due - now <= 0) {
            retryAt = null;
            return true;
        }
        return false;
    }

    /**
     * Records that the undecodable-record policy rejected the record at the given {@code offset}: the partition is
     * held at that record until it is assigned again.
     *
     * @param offset      the offset of the rejected record
     * @param rejection   why the record was rejected
     * @param leaderEpoch the leader epoch of the record before it, if known
     */
    void rejectedAt(long offset, Throwable rejection, Optional<Integer> leaderEpoch) {
        attempts = 0;
        retryAt = null;
        stopped = new StoppedPartition(partition, offset, StoppedPartition.Reason.UNDECODABLE_RECORD, rejection, 0);
        processedBefore(offset, leaderEpoch);
    }

    /**
     * Records that the committed offset of the partition no longer exists in it: the partition is held, without
     * committing, until it is assigned again.
     *
     * @param committedOffset the committed offset that no longer exists
     * @param cause           the failure reporting the gap
     */
    void retentionGapAt(long committedOffset, Throwable cause) {
        retryAt = null;
        attempts = 0;
        stopped = new StoppedPartition(partition, committedOffset, StoppedPartition.Reason.RETENTION_GAP, cause, 0);
    }

    /**
     * Records that the partition continues from its earliest available record after a retention gap: it is no longer
     * reported as stopped.
     */
    void resetToEarliest() {
        stopped = null;
    }

    /**
     * Returns why the partition does not progress, or {@code null} when it does. May be called from any thread.
     *
     * @return the reason the partition does not progress, or {@code null}
     */
    @Nullable StoppedPartition stopped() {
        return stopped;
    }

    /**
     * Returns the offset to commit, with its leader epoch, if it changed since the last call, and forgets it.
     *
     * @return the offset to commit, or empty when there is nothing to commit
     */
    Optional<OffsetAndMetadata> takePendingCommit() {
        Optional<OffsetAndMetadata> offset = Optional.ofNullable(pendingCommit);
        pendingCommit = null;
        return offset;
    }

    /**
     * Forgets the offset to commit, if any.
     */
    void discardPendingCommit() {
        pendingCommit = null;
    }

    /**
     * Forgets everything but the records claimed against the entitlement, after the consumer failed and the member
     * rejoins the group with a new consumer. Records claimed before are not claimed again when they are redelivered.
     */
    void reset() {
        inFlight = null;
        pendingCommit = null;
        attempts = 0;
        retryAt = null;
        stopped = null;
    }

    /**
     * Returns whether the record at the given {@code offset} was claimed against the entitlement before, as a record
     * that is retried was. Called by the threads that process the partition's records, one record at a time.
     *
     * @param offset the offset of the record that is processed
     * @return {@code true} if the record was claimed before
     */
    boolean isClaimed(long offset) {
        return offset <= claimedUpTo;
    }

    /**
     * Records that the record at the given {@code offset} was claimed against the entitlement, so that it is not
     * claimed again when it is retried or redelivered. Called by the threads that process the partition's records,
     * one record at a time.
     *
     * @param offset the offset of the record that was claimed
     */
    void claimed(long offset) {
        claimedUpTo = Math.max(claimedUpTo, offset);
    }
}
