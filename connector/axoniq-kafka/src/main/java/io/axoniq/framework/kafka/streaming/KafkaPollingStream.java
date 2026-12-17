/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.streaming;

import io.axoniq.framework.kafka.codec.DecodedRecord;
import io.axoniq.framework.kafka.codec.KafkaEventCodec;
import io.axoniq.framework.kafka.codec.UndecodableRecordSupport;
import io.axoniq.framework.kafka.common.KafkaAxoniqAddon;
import io.axoniq.framework.kafka.common.KafkaConnectorUtils;
import io.axoniq.framework.kafka.common.KafkaResources;
import io.axoniq.framework.kafka.common.RetentionGapPolicy;
import io.axoniq.license.entitlement.EntitlementManager;
import io.axoniq.license.entitlement.EntitlementMessageType;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.OffsetOutOfRangeException;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.apache.kafka.common.errors.WakeupException;
import org.axonframework.common.ClockUtils;
import org.axonframework.messaging.core.Context;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.QueueMessageStream;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventstreaming.EventCriteria;
import org.axonframework.messaging.eventstreaming.Tag;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * The event stream of one
 * {@link KafkaStreamableEventSource#open(org.axonframework.messaging.eventstreaming.StreamingCondition,
 * org.axonframework.messaging.core.unitofwork.ProcessingContext) open} call: a dedicated thread polls a Kafka consumer
 * that is assigned every partition of the subscribed topics, and offers the decoded events to a bounded buffer that
 * the processor reads from.
 * <p>
 * Kafka consumers are not thread-safe, so the consumer is used by the polling thread only. When the buffer is full,
 * the thread pauses all partitions and keeps polling, which keeps the consumer alive without fetching more records,
 * and resumes them once the processor has made room.
 * <p>
 * Every event carries the cumulative {@link KafkaTrackingToken} in its context: the position after the event in its
 * own partition, and the latest position in all other partitions. Records that are skipped, because they carry no
 * event or do not match the stream's criteria, advance the token of the next event that is delivered.
 *
 * @param <V> the type of record value
 * @author Allard Buijze
 * @since 5.5.0
 */
class KafkaPollingStream<V> implements Runnable {

    private static final Logger logger = LoggerFactory.getLogger(KafkaPollingStream.class);
    private static final Duration PAUSED_POLL_TIMEOUT = Duration.ofMillis(20);
    /**
     * The longest time a lookup of partitions or of their earliest offsets may take. It is independent of the poll
     * timeout, as a first lookup may have to set up the connection, including TLS and authentication. Partitions are
     * looked up in the background, so a lookup never holds up polling or stopping; stopping the stream ends a lookup
     * of earliest offsets.
     */
    private static final Duration METADATA_TIMEOUT = Duration.ofSeconds(30);
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(5);

    private final Consumer<String, V> consumer;
    private final PartitionLookup partitionLookup;
    private final KafkaStreamableEventSourceConfiguration configuration;
    private final KafkaEventCodec<V> codec;
    private final EventCriteria criteria;
    private final EntitlementManager entitlementManager;
    private final QueueMessageStream<EventMessage> buffer;
    private final Deque<PendingEntry> pending = new ArrayDeque<>();
    private final StartPosition startPosition;
    private final CompletableFuture<Void> terminated = new CompletableFuture<>();
    private volatile boolean running = true;
    private volatile @Nullable Thread pollingThread;
    /**
     * The next offset to read in each partition, kept mutable so that reading a record does not copy all positions;
     * an immutable token is only created for the events that are delivered.
     */
    private final Map<TopicPartition, Long> positions;
    private Instant nextMetadataRefresh = Instant.MIN;
    /**
     * The partition lookup in progress, if any. The stream starts reading once the first lookup completes, and applies
     * the result of later lookups as they complete, without waiting for them.
     */
    private @Nullable CompletableFuture<Set<TopicPartition>> partitionLookupInProgress;
    private boolean partitionsLookedUp;

    /**
     * Where a stream starts reading.
     *
     * @param token  the position to start from, for partitions it mentions
     * @param latest whether partitions that exist when the stream opens start at their end rather than their
     *               beginning
     */
    record StartPosition(KafkaTrackingToken token, boolean latest) {

    }

    private record PendingEntry(EventMessage event, Context context) {

    }

    /**
     * Looks up the partitions of the subscribed topics, as they are now.
     */
    @FunctionalInterface
    interface PartitionLookup {

        /**
         * Starts looking up the partitions of the subscribed topics that exist, without waiting for the result.
         *
         * @return a future of the partitions of the subscribed topics, which completes exceptionally when the lookup
         * fails
         */
        CompletableFuture<Set<TopicPartition>> partitions();
    }

    /**
     * Constructs a stream reading with the given {@code consumer}, which this stream owns and closes.
     *
     * @param consumer           the consumer to read with, not assigned to any partition yet
     * @param partitionLookup    looks up the partitions of the subscribed topics, as they are now
     * @param configuration      the settings of the owning source
     * @param codec              the codec that decodes records
     * @param startPosition      where to start reading
     * @param criteria           the criteria that events must match to be delivered
     * @param entitlementManager the entitlement manager delivered events are claimed against
     */
    KafkaPollingStream(Consumer<String, V> consumer,
                       PartitionLookup partitionLookup,
                       KafkaStreamableEventSourceConfiguration configuration,
                       KafkaEventCodec<V> codec,
                       StartPosition startPosition,
                       EventCriteria criteria,
                       EntitlementManager entitlementManager) {
        this.consumer = consumer;
        this.partitionLookup = partitionLookup;
        this.configuration = configuration;
        this.codec = codec;
        this.startPosition = startPosition;
        this.positions = new HashMap<>(startPosition.token().positions());
        this.criteria = criteria;
        this.entitlementManager = entitlementManager;
        this.buffer = new QueueMessageStream<>(new ArrayBlockingQueue<>(configuration.bufferSize()));
    }

    /**
     * Starts the polling thread, created by the {@link KafkaStreamableEventSourceConfiguration#threadFactory() thread
     * factory} of the source, and returns the stream of events it reads. Closing the returned stream shuts this stream
     * down.
     *
     * @return the stream of events read from Kafka
     */
    MessageStream<EventMessage> start() {
        Thread thread = configuration.threadFactory().newThread(this);
        pollingThread = thread;
        thread.start();
        return buffer.onClose(this::shutdown);
    }

    /**
     * Stops the polling thread, which closes the consumer before it exits. Stopping does not wait for a lookup of
     * partitions in progress.
     *
     * @return a future that completes when the polling thread has closed the consumer and exited
     */
    CompletableFuture<Void> shutdown() {
        running = false;
        consumer.wakeup();
        Thread thread = pollingThread;
        if (thread != null) {
            // Ends the wait for partitions to read, if the stream has none yet.
            LockSupport.unpark(thread);
        }
        return terminated;
    }

    @Override
    public void run() {
        try {
            lookUpPartitions();
            while (running) {
                offerPending();
                applyPartitionLookup();
                if (consumer.assignment().isEmpty()) {
                    LockSupport.parkNanos(configuration.pollTimeout().toNanos());
                } else {
                    poll();
                }
                if (partitionLookupInProgress == null && !ClockUtils.instant().isBefore(nextMetadataRefresh)) {
                    lookUpPartitions();
                }
            }
            buffer.seal();
        } catch (WakeupException e) {
            if (running) {
                buffer.sealExceptionally(e);
            } else {
                buffer.seal();
            }
        } catch (Throwable e) {
            logger.warn("Reading events from Kafka failed. The event stream is closed.", e);
            buffer.sealExceptionally(e);
            if (e instanceof VirtualMachineError error) {
                throw error;
            }
        } finally {
            KafkaConnectorUtils.closeQuietly(consumer, CLOSE_TIMEOUT);
            terminated.complete(null);
        }
    }

    private void poll() {
        boolean backPressure = !pending.isEmpty();
        if (backPressure) {
            consumer.pause(consumer.assignment());
        } else if (!consumer.paused().isEmpty()) {
            consumer.resume(consumer.paused());
        }
        ConsumerRecords<String, V> records;
        try {
            records = consumer.poll(backPressure ? PAUSED_POLL_TIMEOUT : configuration.pollTimeout());
        } catch (OffsetOutOfRangeException e) {
            handleRetentionGap(e);
            return;
        } catch (RecordDeserializationException e) {
            skipUndeserializableRecord(e);
            return;
        }
        int delivered = 0;
        for (ConsumerRecord<String, V> record : records) {
            if (convert(record)) {
                delivered++;
            }
        }
        if (delivered > 0) {
            entitlementManager.claimMessage(KafkaAxoniqAddon.IDENTIFIER, EntitlementMessageType.EVENT, delivered);
        }
        offerPending();
    }

    /**
     * Converts the given {@code record} into an event with its context, and queues it for delivery when it carries an
     * event that matches the stream's criteria.
     *
     * @param record the record to convert
     * @return {@code true} if the record was queued for delivery
     */
    private boolean convert(ConsumerRecord<String, V> record) {
        positions.put(new TopicPartition(record.topic(), record.partition()), record.offset() + 1);
        Optional<DecodedRecord> decoded =
                UndecodableRecordSupport.decodeOrApplyPolicy(configuration.undecodableRecordPolicy(), codec, record);
        if (decoded.isEmpty()) {
            return false;
        }
        EventMessage event = decoded.get().event();
        Set<Tag> tags = Tag.fromContext(decoded.get().resources()).orElse(Set.of());
        if (!criteria.matches(event.type().qualifiedName(), tags)) {
            return false;
        }
        Context context = KafkaResources.addToContext(decoded.get().resources(), record);
        pending.add(new PendingEntry(event, TrackingToken.addToContext(context, KafkaTrackingToken.of(positions))));
        return true;
    }

    private void offerPending() {
        PendingEntry next;
        while ((next = pending.peek()) != null && buffer.offer(next.event(), next.context())) {
            pending.poll();
        }
    }

    private void skipUndeserializableRecord(RecordDeserializationException e) {
        // The consumer cannot move past a record it cannot deserialize, so the position is moved explicitly.
        TopicPartition partition = e.topicPartition();
        UndecodableRecordSupport.handle(configuration.undecodableRecordPolicy(), partition, e.offset(), e);
        positions.put(partition, e.offset() + 1);
        consumer.seek(partition, e.offset() + 1);
    }

    private void handleRetentionGap(OffsetOutOfRangeException e) {
        Map<TopicPartition, Long> requested = e.offsetOutOfRangePartitions();
        Map<TopicPartition, Long> beginnings = consumer.beginningOffsets(requested.keySet(), METADATA_TIMEOUT);
        Map<TopicPartition, Long> beyondEnd = new HashMap<>();
        requested.forEach((partition, offset) -> {
            Long beginning = beginnings.get(partition);
            if (beginning != null && offset >= beginning) {
                beyondEnd.put(partition, offset);
            }
        });
        if (!beyondEnd.isEmpty()) {
            // Not a retention gap: the partition holds fewer records than the token says were read, for example because
            // the topic was deleted and created again. Continuing would skip records, or read them again.
            throw new IllegalStateException(
                    "The positions " + beyondEnd + " lie beyond the end of their Kafka partitions, which hold fewer "
                            + "records than the processor has read. Was the topic deleted and created again? Reset "
                            + "the processor to read the topic anew.", e
            );
        }
        if (configuration.retentionGapPolicy() == RetentionGapPolicy.FAIL) {
            throw e;
        }
        logger.warn("The positions {} are no longer available in Kafka, as the records were deleted under the topic's "
                            + "retention settings. Continuing from the earliest available records.", requested);
        consumer.seekToBeginning(requested.keySet());
        for (TopicPartition partition : requested.keySet()) {
            positions.put(partition, consumer.position(partition));
        }
    }

    private void lookUpPartitions() {
        Thread poller = Thread.currentThread();
        CompletableFuture<Set<TopicPartition>> lookup =
                partitionLookup.partitions().orTimeout(METADATA_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        // Ends the wait for partitions to read, so that the stream starts reading as soon as the lookup completes.
        lookup.whenComplete((partitions, failure) -> LockSupport.unpark(poller));
        partitionLookupInProgress = lookup;
    }

    /**
     * Assigns the partitions that the lookup in progress found, if it has completed. A failure of the first lookup
     * fails the stream; after a failure of a later one, the partitions already assigned keep being read, and the next
     * refresh tries again.
     */
    private void applyPartitionLookup() {
        CompletableFuture<Set<TopicPartition>> lookup = partitionLookupInProgress;
        if (lookup == null || !lookup.isDone()) {
            return;
        }
        partitionLookupInProgress = null;
        nextMetadataRefresh = ClockUtils.instant().plus(configuration.metadataRefreshInterval());
        boolean initial = !partitionsLookedUp;
        try {
            assignPartitions(resultOf(lookup), initial);
            partitionsLookedUp = true;
        } catch (WakeupException e) {
            throw e;
        } catch (RuntimeException e) {
            if (initial) {
                throw e;
            }
            logger.warn("Refreshing the partitions of the subscribed Kafka topics failed. Retrying in {}.",
                        configuration.metadataRefreshInterval(), e);
        }
    }

    private static Set<TopicPartition> resultOf(CompletableFuture<Set<TopicPartition>> lookup) {
        if (lookup.state() == Future.State.SUCCESS) {
            return lookup.resultNow();
        }
        Throwable failure = lookup.exceptionNow();
        throw failure instanceof RuntimeException runtime
                ? runtime
                : new KafkaException("Looking up the partitions of the subscribed Kafka topics failed.", failure);
    }

    private void assignPartitions(Set<TopicPartition> partitions, boolean initial) {
        Set<TopicPartition> added = new HashSet<>(partitions);
        added.removeAll(consumer.assignment());
        if (added.isEmpty()) {
            return;
        }
        Set<TopicPartition> assignment = new HashSet<>(consumer.assignment());
        assignment.addAll(added);
        consumer.assign(assignment);
        boolean atEnd = initial && startPosition.latest();
        for (TopicPartition partition : added) {
            if (atEnd) {
                consumer.seekToEnd(Set.of(partition));
            } else if (positions.containsKey(partition)) {
                // Also at offset 0: records deleted before the token's position are a retention gap, which the
                // retention gap policy deals with.
                consumer.seek(partition, positions.get(partition));
            } else {
                // A partition the token does not mention, such as one added to a topic later, starts at its earliest
                // available record.
                consumer.seekToBeginning(Set.of(partition));
            }
        }
        if (atEnd) {
            // Resolving a position resolves those of all partitions, so every partition must have been sought first.
            for (TopicPartition partition : added) {
                positions.put(partition, consumer.position(partition));
            }
        }
        if (!initial) {
            logger.info("Started reading new Kafka partitions {}.", added);
        }
    }
}
