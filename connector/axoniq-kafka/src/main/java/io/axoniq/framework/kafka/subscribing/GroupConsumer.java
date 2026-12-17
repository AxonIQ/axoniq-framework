/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import io.axoniq.framework.kafka.codec.KafkaEventCodec;
import io.axoniq.framework.kafka.codec.UndecodableRecordException;
import io.axoniq.framework.kafka.codec.UndecodableRecordSupport;
import io.axoniq.framework.kafka.common.KafkaConnectorUtils;
import io.axoniq.framework.kafka.common.KafkaResources;
import io.axoniq.framework.kafka.common.RetentionGapPolicy;
import io.axoniq.framework.kafka.common.TopicSubscription;
import io.axoniq.framework.kafka.subscribing.BatchProcessor.BatchResult;
import io.axoniq.framework.kafka.subscribing.PartitionState.Batch;
import io.axoniq.license.entitlement.EntitlementManager;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.WakeupException;
import org.axonframework.common.FutureUtils;
import org.axonframework.common.annotation.Internal;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiFunction;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * One member of a consumer group: a thread that polls a Kafka consumer and hands the records of each partition to the
 * subscriber, in order per partition and concurrently across partitions.
 * <p>
 * Kafka consumers are not thread-safe, so every call on the consumer happens on the polling thread: polling, pausing
 * and resuming partitions, seeking and committing offsets. While a partition's records are processed, the partition
 * is paused and the thread keeps polling, so that slow handlers never exceed {@code max.poll.interval.ms}. Once the
 * records are processed, the thread commits the offset after the last processed record and resumes the partition.
 * <p>
 * By default, every event is processed in a unit of work of its own, whose context carries the
 * {@link KafkaResources} of its record and the resources the codec decoded. With a
 * {@link KafkaSubscribableEventSourceConfiguration#maxBatchSize(int) maximum batch size} above 1, the events of
 * consecutive records of a partition are processed together, in one unit of work. A failed unit of work is dealt with
 * according to the {@link FailedRecordPolicy}, which applies to all of its records, and a record that yields no event
 * according to the
 * {@link io.axoniq.framework.kafka.codec.UndecodableRecordPolicy}. When that policy rejects a record, the member
 * stops consuming the record's partition at that record, whatever the {@link FailedRecordPolicy}. A record whose
 * processing cannot start, because the executor rejects its task, is retried after a backoff, without applying the
 * {@link FailedRecordPolicy}.
 * <p>
 * A failed offset commit is not fatal: the records it covers are delivered again, to this member or to the next owner
 * of the partition. When a partition is revoked while its records are processed, processing stops after the record in
 * progress, waiting at most the revocation timeout for it, and the progress is committed, so that the partition's next
 * owner continues right after it. A failure that retrying cannot resolve, such as invalid settings or failed
 * authentication or authorization, stops the member: it logs the failure once and completes its
 * {@link #failure() failure future} exceptionally. So does an {@link Error} on the polling thread. Any other failure,
 * including bootstrap servers that do not resolve (yet), ends the member's consumer; the member then creates a new
 * consumer and rejoins the group, after a backoff that grows with consecutive failures.
 * <p>
 * A partition without a committed offset, of a new consumer group or a new partition, is consumed from the configured
 * {@link InitialPosition}: its earliest record, by default, or its end. A committed offset that Kafka has already
 * deleted under the topic's retention settings is dealt with according to the {@link RetentionGapPolicy}. Both rely
 * on the consumer's {@code auto.offset.reset} setting being {@code none}, which the owning source sets unless
 * configured otherwise.
 * <p>
 * The polling thread must call {@code poll} at least every {@code max.poll.interval.ms} (5 minutes by default), or the
 * consumer leaves the group. Besides waiting for records, it blocks inside {@code poll} while Kafka takes partitions
 * away, for at most the revocation timeout plus the time to commit. Keep this well below
 * {@code max.poll.interval.ms}.
 * <p>
 * Internal, because it is created by and only reachable through {@link KafkaSubscribableEventSource}.
 *
 * @param <V> the type of record value
 * @author Allard Buijze
 * @since 5.5.0
 */
@Internal
class GroupConsumer<V> implements Runnable {

    private static final Logger logger = LoggerFactory.getLogger(GroupConsumer.class);
    /**
     * The longest time a commit may take. Together with {@link #CONSUMER_CLOSE_TIMEOUT} and the default revocation
     * timeout, it keeps a stopping member within the 30 seconds that Spring Boot gives a lifecycle phase by default.
     */
    static final Duration COMMIT_TIMEOUT = Duration.ofSeconds(10);
    /**
     * The longest time closing a consumer, and leaving the consumer group, may take.
     */
    static final Duration CONSUMER_CLOSE_TIMEOUT = Duration.ofSeconds(5);
    /**
     * The longest time a poll waits while records are processed, so that finished batches are committed, and their
     * partitions resumed, soon after they finish.
     */
    private static final Duration POLL_TIMEOUT_WHILE_PROCESSING = Duration.ofMillis(50);

    private final Supplier<Consumer<String, V>> consumerFactory;
    private final KafkaSubscribableEventSourceConfiguration configuration;
    private final BatchProcessor<V> batchProcessor;
    private final boolean appliesInitialPosition;

    // Changed on the polling thread only; concurrent, as other threads read the stopped partitions.
    private final Map<TopicPartition, PartitionState> partitionStates = new ConcurrentHashMap<>();
    private final Queue<BatchResult> completions = new ConcurrentLinkedQueue<>();
    private final CompletableFuture<Void> failure = new CompletableFuture<>();
    private final CompletableFuture<Void> terminated = new CompletableFuture<>();
    private final StopSignal stop = new StopSignal();
    private volatile boolean running = true;
    private volatile @Nullable Consumer<String, V> consumer;
    private volatile @Nullable Thread thread;

    /**
     * Constructs a group member polling with consumers from the given {@code consumerFactory}. The member owns and
     * closes those consumers, and asks for a new one only after a failure ended the previous one.
     *
     * @param consumerFactory       creates the consumers, configured with the group identifier, not subscribed yet
     * @param configuration         the settings of the owning source
     * @param codec                 the codec that decodes records
     * @param subscriber            the subscriber that processes the events
     * @param unitOfWorkFactory     the factory of the units of work events are processed in
     * @param executor              the executor that processes records, off the polling thread
     * @param entitlementManager    the entitlement manager processed events are claimed against
     */
    GroupConsumer(Supplier<Consumer<String, V>> consumerFactory,
                  KafkaSubscribableEventSourceConfiguration configuration,
                  KafkaEventCodec<V> codec,
                  BiFunction<List<? extends EventMessage>, @Nullable ProcessingContext, CompletableFuture<?>>
                          subscriber,
                  UnitOfWorkFactory unitOfWorkFactory,
                  Executor executor,
                  EntitlementManager entitlementManager) {
        this.consumerFactory = consumerFactory;
        this.configuration = configuration;
        this.batchProcessor = new BatchProcessor<>(
                configuration, codec, subscriber, unitOfWorkFactory, executor, entitlementManager, () -> running
        );
        // With another auto.offset.reset than none, Kafka positions partitions without a committed offset itself.
        this.appliesInitialPosition = "none".equalsIgnoreCase(String.valueOf(
                configuration.consumerProperties().getOrDefault(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none")
        ));
    }

    /**
     * Starts the polling thread, created by the configured
     * {@link KafkaSubscribableEventSourceConfiguration#threadFactory() thread factory}.
     */
    void start() {
        Thread pollingThread = configuration.threadFactory().newThread(this);
        thread = pollingThread;
        pollingThread.start();
    }

    /**
     * Asks the polling thread to stop, without waiting for it. The thread finishes the events in progress, waiting at
     * most the configured revocation timeout from now, also when it was already waiting for them because Kafka takes
     * partitions away, commits their offsets and leaves the consumer group. Events that did not finish in time are
     * left for the partitions' next owners. Stopping takes at most {@link #stopTimeout(Duration)}.
     *
     * @return a future that completes when the polling thread has stopped
     */
    CompletableFuture<Void> shutdown() {
        stop.request(configuration.revocationTimeout());
        running = false;
        Consumer<String, V> current = consumer;
        if (current != null) {
            current.wakeup();
        }
        Thread pollingThread = thread;
        if (pollingThread == null) {
            terminated.complete(null);
        } else {
            LockSupport.unpark(pollingThread);
        }
        return terminated;
    }

    /**
     * Returns how long a member may take to stop once asked to: the given {@code revocationTimeout} for the events in
     * progress, plus the time to commit their progress and to close the consumer.
     *
     * @param revocationTimeout the longest time a member waits for the events in progress
     * @return the longest time a member takes to stop
     */
    static Duration stopTimeout(Duration revocationTimeout) {
        return revocationTimeout.plus(COMMIT_TIMEOUT).plus(CONSUMER_CLOSE_TIMEOUT);
    }

    /**
     * Returns a future that completes exceptionally, with the failure, when this member stops because of a failure
     * that retrying cannot resolve, such as invalid settings or failed authentication or authorization. It completes
     * normally when the member stops for any other reason.
     *
     * @return the future reporting why this member stopped
     */
    CompletableFuture<Void> failure() {
        return failure;
    }

    /**
     * Returns the partitions this member owns, but does not progress on: those it stopped at a record that the
     * undecodable-record policy rejected or at a retention gap, and those whose record it retries.
     *
     * @return the partitions this member does not progress on
     */
    Collection<StoppedPartition> stoppedPartitions() {
        return partitionStates.values().stream()
                              .map(PartitionState::stopped)
                              .filter(Objects::nonNull)
                              .toList();
    }

    @Override
    public void run() {
        try {
            consumeUntilStopped();
            failure.complete(null);
        } catch (Throwable e) {
            // An Error, such as a class missing at runtime, ends the polling thread; reported as a failure, so that the
            // source stops its other consumers and reports it, rather than appearing to run while nothing consumes.
            running = false;
            logger.error("Consuming events from Kafka in consumer group [{}] failed unexpectedly. The consumer stopped "
                                 + "and does not rejoin the group.", configuration.groupId(), e);
            failure.completeExceptionally(e);
            if (e instanceof VirtualMachineError error) {
                throw error;
            }
        } finally {
            terminated.complete(null);
        }
    }

    private void consumeUntilStopped() {
        int failures = 0;
        while (running) {
            long sessionStart = System.nanoTime();
            Exception error = null;
            try {
                Consumer<String, V> session = consumerFactory.get();
                consumer = session;
                try {
                    consume(session);
                } finally {
                    KafkaConnectorUtils.closeQuietly(session, CONSUMER_CLOSE_TIMEOUT);
                }
            } catch (Exception e) {
                error = e;
            }
            if (error == null) {
                continue;
            }
            if (!running) {
                logger.debug("Consuming events from Kafka in consumer group [{}] failed while stopping.",
                             configuration.groupId(), error);
                break;
            }
            if (ConsumerFailures.isPermanent(error)) {
                running = false;
                logger.error("Consuming events from Kafka in consumer group [{}] failed in a way that retrying cannot "
                                     + "resolve. The consumer stopped and does not rejoin the group.",
                             configuration.groupId(), error);
                failure.completeExceptionally(error);
                break;
            }
            // A consumer that ran for a while before failing starts the backoff afresh.
            failures = System.nanoTime() - sessionStart > configuration.retryMaxBackoff().toNanos()
                    ? 1 : failures + 1;
            long delay = backoff(failures);
            if (ConsumerFailures.isFenced(error)) {
                logger.error("Consuming events from Kafka in consumer group [{}] failed: another consumer joined the "
                                     + "group with the same group.instance.id. Every consumer, in every application "
                                     + "instance, needs a group.instance.id of its own; instances configured with the "
                                     + "same one fence each other off indefinitely. The consumer rejoins the group in "
                                     + "{} ms.", configuration.groupId(), delay, error);
            } else {
                logger.error("Consuming events from Kafka in consumer group [{}] failed. The consumer rejoins the "
                                     + "group in {} ms.", configuration.groupId(), delay, error);
            }
            forget(partitionsInFlight());
            completions.clear();
            partitionStates.values().forEach(PartitionState::reset);
            pause(delay);
        }
    }

    private void consume(Consumer<String, V> session) {
        subscribe(session, configuration.subscription(), new RebalanceListener());
        while (running) {
            processCompletions();
            resumeDuePartitions();
            if (!running) {
                // The wake-up of a stop request that arrived during a commit was consumed by that commit; without this
                // check, the poll below would wait its full timeout.
                break;
            }
            ConsumerRecords<String, V> records;
            try {
                records = session.poll(pollTimeout());
            } catch (WakeupException e) {
                // Woken up by a stop request; the loop condition ends the loop.
                continue;
            } catch (RecordDeserializationException e) {
                handleUndeserializableRecord(e);
                continue;
            } catch (OffsetOutOfRangeException e) {
                handleRetentionGap(e);
                continue;
            }
            if (!running) {
                // Records of a poll that returns after the stop request are left for the partitions' next owners; they
                // continue from the committed offsets, which never pass these records.
                break;
            }
            for (TopicPartition partition : records.partitions()) {
                startProcessing(partition, records.records(partition));
            }
        }
        awaitInFlight(partitionsInFlight());
        processCompletions();
        // Events that did not finish in time are redelivered to the partitions' next owners. Cancelling their batches
        // keeps the revocation that closing the consumer triggers from waiting for them a second time.
        forget(partitionsInFlight());
    }

    /**
     * Returns how long the next poll may wait for records: the configured poll timeout, but no longer than
     * {@link #POLL_TIMEOUT_WHILE_PROCESSING} while records are processed, as their outcome is only handled between
     * polls.
     */
    private Duration pollTimeout() {
        Duration configured = configuration.pollTimeout();
        if (!completions.isEmpty()) {
            return Duration.ZERO;
        }
        return partitionsInFlight().isEmpty() || configured.compareTo(POLL_TIMEOUT_WHILE_PROCESSING) <= 0
                ? configured
                : POLL_TIMEOUT_WHILE_PROCESSING;
    }

    private static void subscribe(Consumer<?, ?> session,
                                  TopicSubscription subscription,
                                  ConsumerRebalanceListener listener) {
        switch (subscription) {
            case TopicSubscription.Topics(Set<String> names) -> session.subscribe(names, listener);
            case TopicSubscription.TopicPattern(Pattern pattern) -> session.subscribe(pattern, listener);
        }
    }

    private void pause(long millis) {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
        long remaining;
        while (running && (remaining = deadline - System.nanoTime()) > 0) {
            LockSupport.parkNanos(remaining);
            if (Thread.interrupted()) {
                // Nothing interrupts the polling thread but a request to stop; an interrupt left set would also make
                // parkNanos return at once, spinning for the rest of the backoff.
                logger.debug("The consumer of consumer group [{}] was interrupted; it stops.", configuration.groupId());
                running = false;
            }
        }
    }

    private Consumer<String, V> consumer() {
        return Objects.requireNonNull(consumer);
    }

    private PartitionState state(TopicPartition partition) {
        return partitionStates.computeIfAbsent(partition, PartitionState::new);
    }

    private @Nullable Batch inFlight(TopicPartition partition) {
        PartitionState state = partitionStates.get(partition);
        return state == null ? null : state.inFlight();
    }

    private Set<TopicPartition> partitionsInFlight() {
        Set<TopicPartition> inFlight = new HashSet<>();
        partitionStates.forEach((partition, state) -> {
            if (state.inFlight() != null) {
                inFlight.add(partition);
            }
        });
        return inFlight;
    }

    /**
     * Pauses the given {@code partition} and starts processing its fetched {@code records} on the executor. Once
     * processing ends, its {@link BatchResult} is queued for the polling thread, which handles it between polls.
     */
    private void startProcessing(TopicPartition partition, List<ConsumerRecord<String, V>> records) {
        consumer().pause(Set.of(partition));
        Batch batch = state(partition).startBatch();
        // The result is queued before the batch's future completes: the polling thread, which may wait for that future
        // when partitions are revoked, then always finds the result of a batch that finished within the wait.
        CompletableFuture<BatchResult> result = batchProcessor.process(batch, records)
                                                              .thenApply(outcome -> {
                                                                  completions.add(outcome);
                                                                  return outcome;
                                                              });
        batch.processing(result);
    }

    /**
     * Handles the batches that completed since the last call: commits their progress, resumes their partitions, and
     * applies the policies to their failed records.
     * <p>
     * Every offset committed here, and in the methods it calls, keeps one invariant, which the transitions of
     * {@link PartitionState} express: <b>a committed offset never passes a record that was not processed
     * successfully or skipped</b>, and a partition is resumed only at such an offset, so that no later poll and commit
     * can pass such a record either.
     */
    private void processCompletions() {
        BatchResult result;
        while ((result = completions.poll()) != null) {
            PartitionState state = partitionStates.get(result.partition());
            if (state == null || !state.isInFlight(result.batch())) {
                // The partition was revoked in the meantime; its new owner processes these records again.
                continue;
            }
            state.completed();
            switch (result.outcome()) {
                case PROCESSED -> handleProcessed(result);
                case FAILED -> handleFailure(result);
                case UNDECODABLE ->
                        stopAt(result.partition(), result.nextOffset(), result.leaderEpoch(),
                               Objects.requireNonNull(result.failure()));
                case NOT_STARTED -> retry(result, FutureUtils.unwrap(Objects.requireNonNull(result.failure())),
                                          "could not start, for example because the executor rejected it");
            }
        }
        flushCommits();
    }

    private void handleProcessed(BatchResult result) {
        TopicPartition partition = result.partition();
        if (result.index() > 0) {
            result.state().movedTo(result.nextOffset(), result.leaderEpoch());
        }
        if (!result.complete() && owns(partition)) {
            // Processing stopped part-way through the batch, because the member stops or the partition was revoked.
            // The consumer has already fetched past the whole batch, so it is moved back to the first record that was
            // not processed; otherwise, the next poll would skip that record.
            consumer().seek(partition, result.nextOffset());
        }
        resume(partition);
    }

    private void handleFailure(BatchResult result) {
        TopicPartition partition = result.partition();
        List<? extends ConsumerRecord<String, ?>> failed = result.failedRecords();
        Throwable failure = FutureUtils.unwrap(Objects.requireNonNull(result.failure()));
        if (configuration.failedRecordPolicy() == FailedRecordPolicy.SKIP) {
            logger.warn("Skipping the records at offsets [{}] to [{}] of partition [{}]: processing their events "
                                + "failed.",
                        failed.getFirst().offset(), failed.getLast().offset(), partition, failure);
            continueAfter(partition, failed.getLast().offset(), failed.getLast().leaderEpoch());
        } else {
            retry(result, failure, "failed");
        }
    }

    /**
     * Retries the records from the one at which processing ended, after the backoff: the whole unit of work that failed
     * is processed again. A unit of work whose processing could not start, for example because the executor rejected
     * its task, is retried this way too, without applying the {@link FailedRecordPolicy}: its events never ran.
     *
     * @param result  the outcome of the batch whose record is retried
     * @param failure the failure of the record
     * @param reason  how processing the record ended, for the log message
     */
    private void retry(BatchResult result, Throwable failure, String reason) {
        TopicPartition partition = result.partition();
        long offset = result.nextOffset();
        // A record before this one succeeded, so it is not the record retried before. The progress of the records
        // before the retried one is kept.
        int attempt = result.state().retrying(offset, result.index() > 0, failure, result.leaderEpoch());
        long delay = backoff(attempt);
        logger.warn("Processing the record at offset [{}] of partition [{}] {} (attempt {}). Retrying in {} ms.",
                    offset, partition, reason, attempt, delay, failure);
        if (owns(partition)) {
            consumer().pause(Set.of(partition));
            consumer().seek(partition, offset);
            result.state().retryAt(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(delay));
        }
    }

    private void handleUndeserializableRecord(RecordDeserializationException e) {
        TopicPartition partition = e.topicPartition();
        long offset = e.offset();
        try {
            UndecodableRecordSupport.handle(configuration.undecodableRecordPolicy(), partition, offset, e);
        } catch (UndecodableRecordException rejected) {
            if (inFlight(partition) == null) {
                stopAt(partition, offset, Optional.empty(), rejected);
            }
            // Otherwise, the consumer raises the same exception once the events in progress are done.
            return;
        }
        // The consumer cannot move past a record it cannot deserialize, so the position is moved explicitly.
        if (inFlight(partition) == null) {
            continueAfter(partition, offset, Optional.empty());
        } else if (owns(partition)) {
            consumer().seek(partition, offset + 1);
        }
    }

    /**
     * Applies the {@link RetentionGapPolicy} to partitions whose committed offset no longer exists in the partition,
     * usually because Kafka has deleted its records under the topic's retention settings. Under
     * {@link RetentionGapPolicy#FAIL}, the partition stays paused, without committing, until it is assigned again; it
     * then hits the gap again, until the consumer group's offsets are reset.
     */
    private void handleRetentionGap(OffsetOutOfRangeException e) {
        for (Map.Entry<TopicPartition, Long> gap : e.offsetOutOfRangePartitions().entrySet()) {
            TopicPartition partition = gap.getKey();
            if (configuration.retentionGapPolicy() == RetentionGapPolicy.RESET_TO_EARLIEST) {
                logger.warn("The committed offset [{}] of partition [{}] in consumer group [{}] no longer exists in "
                                    + "the partition, for example because Kafka deleted its records under the topic's "
                                    + "retention settings, or because the topic was deleted and created again. "
                                    + "Continuing from the earliest available record.",
                            gap.getValue(), partition, configuration.groupId());
                PartitionState state = partitionStates.get(partition);
                if (state != null) {
                    state.resetToEarliest();
                }
                if (owns(partition)) {
                    consumer().seekToBeginning(Set.of(partition));
                }
            } else {
                logger.error("Stopped consuming partition [{}] in consumer group [{}]: its committed offset [{}] no "
                                     + "longer exists in the partition, for example because Kafka deleted its records "
                                     + "under the topic's retention settings, or because the topic was deleted and "
                                     + "created again. Reset the consumer group's offsets to continue, or configure "
                                     + "the RESET_TO_EARLIEST retention gap policy.",
                             partition, configuration.groupId(), gap.getValue());
                state(partition).retentionGapAt(gap.getValue(), e);
                if (owns(partition)) {
                    consumer().pause(Set.of(partition));
                }
            }
        }
    }

    /**
     * Stops consuming the given {@code partition} at the record at the given {@code offset}, which the
     * undecodable-record policy rejected. Offsets are committed up to that record, never past it, and the partition
     * stays paused until it is assigned again, for example after a restart. Other partitions are not affected.
     */
    private void stopAt(TopicPartition partition, long offset, Optional<Integer> leaderEpoch, Throwable rejection) {
        logger.error("Stopped consuming partition [{}] at the record at offset [{}]: it cannot be decoded, and the "
                             + "undecodable-record policy is FAIL. The partition is consumed again from this record "
                             + "when it is assigned again, for example after a restart.",
                     partition, offset, rejection);
        state(partition).rejectedAt(offset, rejection, leaderEpoch);
        if (owns(partition)) {
            consumer().pause(Set.of(partition));
            consumer().seek(partition, offset);
        }
    }

    private long backoff(int attempt) {
        long initial = configuration.retryInitialBackoff().toMillis();
        long max = configuration.retryMaxBackoff().toMillis();
        long delay = initial << Math.min(attempt - 1, 30);
        return delay <= 0 ? max : Math.min(delay, max);
    }

    private void continueAfter(TopicPartition partition, long offset, Optional<Integer> leaderEpoch) {
        state(partition).movedTo(offset + 1, leaderEpoch);
        if (owns(partition)) {
            consumer().seek(partition, offset + 1);
        }
        resume(partition);
    }

    private void resumeDuePartitions() {
        long now = System.nanoTime();
        for (PartitionState state : partitionStates.values()) {
            if (state.retryDue(now)) {
                resume(state.partition());
            }
        }
    }

    private boolean owns(TopicPartition partition) {
        return consumer().assignment().contains(partition);
    }

    private void resume(TopicPartition partition) {
        if (owns(partition)) {
            consumer().resume(Set.of(partition));
        }
    }

    /**
     * Commits the offsets the partition states marked since the last commit, in one request. A commit that fails is not
     * retried: the records it covers are delivered again, to this member or to the partitions' next owners.
     */
    private void flushCommits() {
        Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
        for (PartitionState state : partitionStates.values()) {
            state.takePendingCommit()
                 .ifPresent(offset -> offsets.put(state.partition(), offset));
        }
        if (offsets.isEmpty()) {
            return;
        }
        try {
            try {
                consumer().commitSync(offsets, commitTimeout());
            } catch (WakeupException e) {
                // A stop request woke the consumer up outside of poll; the progress is still worth committing.
                consumer().commitSync(offsets, commitTimeout());
            }
        } catch (RetriableException | RebalanceInProgressException | CommitFailedException | WakeupException e) {
            logger.warn("Committing offsets {} failed. The records before them may be delivered again.", offsets, e);
        }
    }

    /**
     * Returns how long the next commit may take: the commit timeout, or, once the member is asked to stop, what is
     * left of the commit timeout after the stop deadline, so that all commits while stopping together stay within the
     * member's stop timeout. A commit that runs out of time is not fatal: the records it covers are delivered again.
     */
    private Duration commitTimeout() {
        return stop.remainingBeyondDeadline(COMMIT_TIMEOUT);
    }

    private void awaitInFlight(Collection<TopicPartition> partitions) {
        CompletableFuture<?>[] results = partitions.stream()
                                                   .map(this::inFlight)
                                                   .filter(Objects::nonNull)
                                                   .map(Batch::result)
                                                   .filter(Objects::nonNull)
                                                   .toArray(CompletableFuture<?>[]::new);
        // Once the member is asked to stop, the wait ends at the stop deadline at the latest, also when it began
        // before the stop request, so that all waits while stopping together stay within the revocation timeout.
        if (!stop.await(CompletableFuture.allOf(results), configuration.revocationTimeout())) {
            logger.debug("Events of partitions {} did not finish in time; they will be redelivered.", partitions);
        }
    }

    private void forget(Collection<TopicPartition> partitions) {
        partitions.forEach(partition -> {
            PartitionState state = partitionStates.remove(partition);
            if (state != null) {
                // Processing stops after the record in progress, so that only the partition's next owner continues.
                state.cancelInFlight();
            }
        });
    }

    /**
     * Commits the progress of partitions that Kafka takes away, after waiting a bounded time for their events in
     * progress. Runs on the polling thread, inside {@link Consumer#poll}.
     */
    private class RebalanceListener implements ConsumerRebalanceListener {

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            // The batches end after the record in progress, with their exact progress, so that the wait covers one
            // record per partition, and the next owner continues right after it.
            partitions.forEach(partition -> {
                Batch batch = inFlight(partition);
                if (batch != null) {
                    batch.cancel();
                }
            });
            awaitInFlight(partitions);
            processCompletions();
            forget(partitions);
        }

        /**
         * Positions the assigned partitions that have no committed offset yet, of a new consumer group or a new
         * partition, at the configured {@link InitialPosition}. The others continue from their committed offset.
         */
        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            if (!appliesInitialPosition || partitions.isEmpty()) {
                return;
            }
            Map<TopicPartition, OffsetAndMetadata> committed =
                    consumer().committed(new HashSet<>(partitions), COMMIT_TIMEOUT);
            List<TopicPartition> withoutOffset = partitions.stream()
                                                           .filter(partition -> committed.get(partition) == null)
                                                           .toList();
            if (withoutOffset.isEmpty()) {
                return;
            }
            if (configuration.initialPosition() == InitialPosition.EARLIEST) {
                consumer().seekToBeginning(withoutOffset);
            } else {
                consumer().seekToEnd(withoutOffset);
                commitEndPositions(withoutOffset);
            }
        }

        /**
         * Commits the position of the given {@code partitions}, which were just moved to their end. Otherwise, a
         * rebalance or restart before the first record is processed would move them to their end again, skipping the
         * records published in between.
         */
        private void commitEndPositions(List<TopicPartition> partitions) {
            try {
                for (TopicPartition partition : partitions) {
                    state(partition).startsAt(consumer().position(partition, COMMIT_TIMEOUT));
                }
            } catch (KafkaException exception) {
                partitions.forEach(partition -> state(partition).discardPendingCommit());
                logger.warn("Committing the end of the new partitions {} in consumer group [{}] failed. Until a record "
                                    + "is processed, a rebalance moves them to their end again.",
                            partitions, configuration.groupId(), exception);
                return;
            }
            flushCommits();
        }

        @Override
        public void onPartitionsLost(Collection<TopicPartition> partitions) {
            // Another member owns these partitions already: committing is no longer possible.
            forget(partitions);
        }
    }
}
