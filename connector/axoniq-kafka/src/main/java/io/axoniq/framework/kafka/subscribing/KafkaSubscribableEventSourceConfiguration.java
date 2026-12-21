/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import io.axoniq.framework.kafka.codec.KafkaEventCodec;
import io.axoniq.framework.kafka.codec.UndecodableRecordPolicy;
import io.axoniq.framework.kafka.common.RetentionGapPolicy;
import io.axoniq.framework.kafka.common.TopicSubscription;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.AxonThreadFactory;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;

import static io.axoniq.framework.kafka.common.KafkaConnectorUtils.requirePositive;
import static org.axonframework.common.BuilderUtils.assertNonBlank;
import static org.axonframework.common.BuilderUtils.assertStrictPositive;

/**
 * The settings of a {@link KafkaSubscribableEventSource}: which topics it consumes in which consumer group, how it
 * decodes records, and how it deals with failures.
 * <p>
 * Start from {@link #create(KafkaEventCodec, TopicSubscription, String)} and adjust the defaults with the {@code with}
 * methods, which return a modified copy. The defaults are:
 * <ul>
 *     <li>one consumer per application instance;</li>
 *     <li>failed records are retried ({@link FailedRecordPolicy#RETRY}), with a delay growing from
 *     {@link #DEFAULT_RETRY_INITIAL_BACKOFF} to {@link #DEFAULT_RETRY_MAX_BACKOFF};</li>
 *     <li>records that carry no event are skipped with a warning ({@link UndecodableRecordPolicy#SKIP_AND_LOG});</li>
 *     <li>every event is processed in a unit of work of its own ({@link #DEFAULT_MAX_BATCH_SIZE});</li>
 *     <li>a poll timeout of {@link #DEFAULT_POLL_TIMEOUT}, and a revocation timeout of
 *     {@link #DEFAULT_REVOCATION_TIMEOUT};</li>
 *     <li>a new consumer group starts at the earliest available records ({@link InitialPosition#EARLIEST});</li>
 *     <li>a committed offset lost to retention stops consumption of its partition
 *     ({@link RetentionGapPolicy#FAIL});</li>
 *     <li>events are processed on virtual threads, one per task, which the source creates and stops itself;</li>
 *     <li>the consumers poll on threads of an {@link AxonThreadFactory} named after the consumer group;</li>
 *     <li>no client settings besides those of the {@link io.axoniq.framework.kafka.common.KafkaClientFactory}.</li>
 * </ul>
 * <pre>{@code
 * KafkaSubscribableEventSourceConfiguration configuration =
 *         KafkaSubscribableEventSourceConfiguration.create(new DefaultKafkaEventCodec(eventConverter),
 *                                                          TopicSubscription.topics("parcels"),
 *                                                          "billing")
 *                                                  .withConsumerCount(4)
 *                                                  .withFailedRecordPolicy(FailedRecordPolicy.SKIP);
 * }</pre>
 *
 * @author Allard Buijze
 * @author Steven van Beelen
 * @since 5.5.0
 */
public final class KafkaSubscribableEventSourceConfiguration {

    /**
     * The default delay before the first retry of a failed record: 100 milliseconds.
     */
    public static final Duration DEFAULT_RETRY_INITIAL_BACKOFF = Duration.ofMillis(100);
    /**
     * The default longest delay between retries of a failed record: 30 seconds.
     */
    public static final Duration DEFAULT_RETRY_MAX_BACKOFF = Duration.ofSeconds(30);
    /**
     * The default poll timeout: 100 milliseconds.
     */
    public static final Duration DEFAULT_POLL_TIMEOUT = Duration.ofMillis(100);
    /**
     * The default revocation timeout: 10 seconds.
     */
    public static final Duration DEFAULT_REVOCATION_TIMEOUT = Duration.ofSeconds(10);
    /**
     * The default number of consumers each application instance runs in the consumer group: 1.
     */
    public static final int DEFAULT_CONSUMER_COUNT = 1;
    /**
     * The default largest number of records whose events are processed together, in one unit of work: 1, so that every
     * event is processed in a unit of work of its own.
     */
    public static final int DEFAULT_MAX_BATCH_SIZE = 1;
    /**
     * The default failed-record policy: {@link FailedRecordPolicy#RETRY}.
     */
    public static final FailedRecordPolicy DEFAULT_FAILED_RECORD_POLICY = FailedRecordPolicy.RETRY;
    /**
     * The default undecodable-record policy: {@link UndecodableRecordPolicy#SKIP_AND_LOG}.
     */
    public static final UndecodableRecordPolicy DEFAULT_UNDECODABLE_RECORD_POLICY =
            UndecodableRecordPolicy.SKIP_AND_LOG;
    /**
     * The default retention gap policy: {@link RetentionGapPolicy#FAIL}.
     */
    public static final RetentionGapPolicy DEFAULT_RETENTION_GAP_POLICY = RetentionGapPolicy.FAIL;
    /**
     * The default initial position: {@link InitialPosition#EARLIEST}.
     */
    public static final InitialPosition DEFAULT_INITIAL_POSITION = InitialPosition.EARLIEST;

    private final TopicSubscription subscription;
    private final String groupId;
    private final KafkaEventCodec<?> codec;
    private final int consumerCount;
    private final int maxBatchSize;
    private final FailedRecordPolicy failedRecordPolicy;
    private final Duration retryInitialBackoff;
    private final Duration retryMaxBackoff;
    private final UndecodableRecordPolicy undecodableRecordPolicy;
    private final Duration pollTimeout;
    private final Duration revocationTimeout;
    private final Map<String, Object> consumerProperties;
    private final RetentionGapPolicy retentionGapPolicy;
    private final InitialPosition initialPosition;
    private final @Nullable Executor executor;
    private final ThreadFactory threadFactory;

    private KafkaSubscribableEventSourceConfiguration(
            TopicSubscription subscription,
            String groupId,
            KafkaEventCodec<?> codec,
            int consumerCount,
            int maxBatchSize,
            FailedRecordPolicy failedRecordPolicy,
            Duration retryInitialBackoff,
            Duration retryMaxBackoff,
            UndecodableRecordPolicy undecodableRecordPolicy,
            Duration pollTimeout,
            Duration revocationTimeout,
            Map<String, Object> consumerProperties,
            RetentionGapPolicy retentionGapPolicy,
            InitialPosition initialPosition,
            @Nullable Executor executor,
            ThreadFactory threadFactory
    ) {
        this.subscription = subscription;
        this.groupId = groupId;
        this.codec = codec;
        this.consumerCount = consumerCount;
        this.maxBatchSize = maxBatchSize;
        this.failedRecordPolicy = failedRecordPolicy;
        this.retryInitialBackoff = retryInitialBackoff;
        this.retryMaxBackoff = retryMaxBackoff;
        this.undecodableRecordPolicy = undecodableRecordPolicy;
        this.pollTimeout = pollTimeout;
        this.revocationTimeout = revocationTimeout;
        this.consumerProperties = consumerProperties;
        this.retentionGapPolicy = retentionGapPolicy;
        this.initialPosition = initialPosition;
        this.executor = executor;
        this.threadFactory = threadFactory;
    }

    /**
     * Creates a configuration that consumes the topics of the given {@code subscription} in the consumer group with the
     * given {@code groupId}, decoding records with the given {@code codec}, with defaults for all other settings.
     *
     * @param codec        the codec that decodes records into events
     * @param subscription the topics to consume
     * @param groupId      the consumer group to join
     * @return a configuration with the given settings, and defaults otherwise
     * @throws AxonConfigurationException if the {@code groupId} is blank
     */
    public static KafkaSubscribableEventSourceConfiguration create(KafkaEventCodec<?> codec,
                                                                   TopicSubscription subscription,
                                                                   String groupId) {
        KafkaEventCodec<?> newCodec = Objects.requireNonNull(codec, "The codec must not be null.");
        TopicSubscription newSubscription = Objects.requireNonNull(subscription, "The subscription must not be null.");
        Objects.requireNonNull(groupId, "The groupId must not be null.");
        String newGroupId = assertNonBlank(groupId, "The groupId must not be blank.");
        ThreadFactory newThreadFactory = new AxonThreadFactory("KafkaSubscribableEventSource-" + groupId);
        return new KafkaSubscribableEventSourceConfiguration(
                newSubscription, newGroupId, newCodec, DEFAULT_CONSUMER_COUNT, DEFAULT_MAX_BATCH_SIZE,
                DEFAULT_FAILED_RECORD_POLICY, DEFAULT_RETRY_INITIAL_BACKOFF, DEFAULT_RETRY_MAX_BACKOFF,
                DEFAULT_UNDECODABLE_RECORD_POLICY, DEFAULT_POLL_TIMEOUT, DEFAULT_REVOCATION_TIMEOUT, Map.of(),
                DEFAULT_RETENTION_GAP_POLICY, DEFAULT_INITIAL_POSITION, null, newThreadFactory
        );
    }

    /**
     * Sets the number of consumers each application instance runs in the consumer group. The consumer group spreads the
     * partitions over all consumers of all instances, so more consumers than partitions leaves consumers idle. Defaults
     * to {@link #DEFAULT_CONSUMER_COUNT}.
     *
     * @param consumerCount the number of consumers per application instance, at least 1
     * @return a copy of this configuration with the changed setting
     * @throws AxonConfigurationException if the {@code consumerCount} is less than 1
     */
    public KafkaSubscribableEventSourceConfiguration withConsumerCount(int consumerCount) {
        assertStrictPositive(consumerCount, "The consumerCount must be at least 1.");
        int newConsumerCount = consumerCount;
        return new KafkaSubscribableEventSourceConfiguration(
                subscription, groupId, codec, newConsumerCount, maxBatchSize, failedRecordPolicy, retryInitialBackoff,
                retryMaxBackoff, undecodableRecordPolicy, pollTimeout, revocationTimeout, consumerProperties,
                retentionGapPolicy, initialPosition, executor, threadFactory
        );
    }

    /**
     * Sets the largest number of consecutive records of one partition whose events are handed to the subscriber
     * together, as one {@code List}, and processed in one unit of work. Defaults to {@link #DEFAULT_MAX_BATCH_SIZE}:
     * every event is processed in a unit of work of its own.
     * <p>
     * Processing several events in one unit of work trades precision for throughput, as handlers that write to a
     * database then use one transaction per batch instead of one per event:
     * <ul>
     *     <li>The context of a batch only carries the
     *     {@link io.axoniq.framework.kafka.common.KafkaResources#TOPIC_PARTITION partition} its records came from. The
     *     resources that describe a single record, its
     *     {@link io.axoniq.framework.kafka.common.KafkaResources#OFFSET offset},
     *     {@link io.axoniq.framework.kafka.common.KafkaResources#RECORD_KEY key} and
     *     {@link io.axoniq.framework.kafka.common.KafkaResources#RECORD_TIMESTAMP timestamp}, and the resources the
     *     codec decodes, such as tags, are only available when every event is processed on its own.</li>
     *     <li>A batch fails as a whole. Under {@link FailedRecordPolicy#RETRY}, all of its records are processed again,
     *     also those whose events were handled before the failure, so handlers must be idempotent. Under
     *     {@link FailedRecordPolicy#SKIP}, all of its records are skipped.</li>
     *     <li>Offsets are committed after whole batches only. When a partition is revoked, or the source stops, the
     *     batch in progress must finish within the {@link #withRevocationTimeout(Duration) revocation timeout};
     * otherwise
     *     the partition's next owner processes all of its records again.</li>
     * </ul>
     * <p>
     * A batch never mixes partitions and never spans polls: it holds at most the records one poll fetched from a
     * partition, so batches stay smaller than this size when the consumer's {@code max.poll.records} is smaller, or
     * when few records are available. Records that the
     * {@link #withUndecodableRecordPolicy(UndecodableRecordPolicy) undecodable-record policy} skips count towards the
     * batch size, but carry no event; a record it rejects ends the batch before it.
     *
     * @param maxBatchSize the largest number of records whose events are processed in one unit of work, at least 1
     * @return a copy of this configuration with the changed setting
     * @throws AxonConfigurationException if the {@code maxBatchSize} is less than 1
     */
    public KafkaSubscribableEventSourceConfiguration withMaxBatchSize(int maxBatchSize) {
        assertStrictPositive(maxBatchSize, "The maxBatchSize must be at least 1.");
        int newMaxBatchSize = maxBatchSize;
        return new KafkaSubscribableEventSourceConfiguration(
                subscription, groupId, codec, consumerCount, newMaxBatchSize, failedRecordPolicy, retryInitialBackoff,
                retryMaxBackoff, undecodableRecordPolicy, pollTimeout, revocationTimeout, consumerProperties,
                retentionGapPolicy, initialPosition, executor, threadFactory
        );
    }

    /**
     * Sets what to do with records whose event fails to be processed. Defaults to
     * {@link #DEFAULT_FAILED_RECORD_POLICY}.
     *
     * @param failedRecordPolicy what to do with records whose event fails to be processed
     * @return a copy of this configuration with the changed setting
     */
    public KafkaSubscribableEventSourceConfiguration withFailedRecordPolicy(FailedRecordPolicy failedRecordPolicy) {
        FailedRecordPolicy newFailedRecordPolicy =
                Objects.requireNonNull(failedRecordPolicy, "The failedRecordPolicy must not be null.");
        return new KafkaSubscribableEventSourceConfiguration(
                subscription, groupId, codec, consumerCount, maxBatchSize, newFailedRecordPolicy, retryInitialBackoff,
                retryMaxBackoff, undecodableRecordPolicy, pollTimeout, revocationTimeout, consumerProperties,
                retentionGapPolicy, initialPosition, executor, threadFactory
        );
    }

    /**
     * Sets the delays between retries of a failed record. Defaults to {@link #DEFAULT_RETRY_INITIAL_BACKOFF} and
     * {@link #DEFAULT_RETRY_MAX_BACKOFF}.
     *
     * @param initialBackoff the delay before the first retry, which must be positive and at most the
     *                       {@code maxBackoff}
     * @param maxBackoff     the longest delay between retries, which must be positive
     * @return a copy of this configuration with the changed setting
     * @throws AxonConfigurationException if a delay is zero or negative, or the {@code initialBackoff} exceeds the
     *                                    {@code maxBackoff}
     */
    public KafkaSubscribableEventSourceConfiguration withRetryBackoff(Duration initialBackoff,
                                                                      Duration maxBackoff) {
        requirePositive(initialBackoff, "retryInitialBackoff");
        requirePositive(maxBackoff, "retryMaxBackoff");
        if (initialBackoff.compareTo(maxBackoff) > 0) {
            throw new AxonConfigurationException(
                    "The retryInitialBackoff (" + initialBackoff + ") must not exceed the retryMaxBackoff ("
                            + maxBackoff + ")."
            );
        }
        Duration newRetryInitialBackoff = initialBackoff;
        Duration newRetryMaxBackoff = maxBackoff;
        return new KafkaSubscribableEventSourceConfiguration(
                subscription, groupId, codec, consumerCount, maxBatchSize, failedRecordPolicy, newRetryInitialBackoff,
                newRetryMaxBackoff, undecodableRecordPolicy, pollTimeout, revocationTimeout, consumerProperties,
                retentionGapPolicy, initialPosition, executor, threadFactory
        );
    }

    /**
     * Sets what to do with records that carry no event. See {@link UndecodableRecordPolicy#FAIL} for how a rejected
     * record stops its partition. Defaults to {@link #DEFAULT_UNDECODABLE_RECORD_POLICY}.
     *
     * @param undecodableRecordPolicy what to do with records that carry no event
     * @return a copy of this configuration with the changed setting
     */
    public KafkaSubscribableEventSourceConfiguration withUndecodableRecordPolicy(
            UndecodableRecordPolicy undecodableRecordPolicy
    ) {
        UndecodableRecordPolicy newUndecodableRecordPolicy =
                Objects.requireNonNull(undecodableRecordPolicy, "The undecodableRecordPolicy must not be null.");
        return new KafkaSubscribableEventSourceConfiguration(
                subscription, groupId, codec, consumerCount, maxBatchSize, failedRecordPolicy, retryInitialBackoff,
                retryMaxBackoff, newUndecodableRecordPolicy, pollTimeout, revocationTimeout, consumerProperties,
                retentionGapPolicy, initialPosition, executor, threadFactory
        );
    }

    /**
     * Sets what to do when the consumer group's committed offset in a partition no longer exists, because Kafka has
     * already deleted the records at that offset under the topic's retention settings.
     * <p>
     * Applies only while {@code auto.offset.reset} is {@code none}, the source's default; see
     * {@link #withConsumerProperties(Map)}. Defaults to {@link #DEFAULT_RETENTION_GAP_POLICY}.
     *
     * @param retentionGapPolicy what to do when a committed offset was lost to retention
     * @return a copy of this configuration with the changed setting
     */
    public KafkaSubscribableEventSourceConfiguration withRetentionGapPolicy(RetentionGapPolicy retentionGapPolicy) {
        RetentionGapPolicy newRetentionGapPolicy =
                Objects.requireNonNull(retentionGapPolicy, "The retentionGapPolicy must not be null.");
        return new KafkaSubscribableEventSourceConfiguration(
                subscription, groupId, codec, consumerCount, maxBatchSize, failedRecordPolicy, retryInitialBackoff,
                retryMaxBackoff, undecodableRecordPolicy, pollTimeout, revocationTimeout, consumerProperties,
                newRetentionGapPolicy, initialPosition, executor, threadFactory
        );
    }

    /**
     * Sets where the consumer group starts consuming a partition for which it has no committed offset. That is every
     * partition of a new consumer group, and partitions that are added to a topic later. Partitions with a committed
     * offset continue from there, whatever the initial position.
     * <p>
     * The initial position is independent of the
     * {@link #withRetentionGapPolicy(RetentionGapPolicy) retention gap policy}. Applies only while
     * {@code auto.offset.reset} is {@code none}, the source's default; see {@link #withConsumerProperties(Map)}.
     * Defaults to {@link #DEFAULT_INITIAL_POSITION}.
     *
     * @param initialPosition where to start consuming a partition without a committed offset
     * @return a copy of this configuration with the changed setting
     */
    public KafkaSubscribableEventSourceConfiguration withInitialPosition(InitialPosition initialPosition) {
        InitialPosition newInitialPosition =
                Objects.requireNonNull(initialPosition, "The initialPosition must not be null.");
        return new KafkaSubscribableEventSourceConfiguration(
                subscription, groupId, codec, consumerCount, maxBatchSize, failedRecordPolicy, retryInitialBackoff,
                retryMaxBackoff, undecodableRecordPolicy, pollTimeout, revocationTimeout, consumerProperties,
                retentionGapPolicy, newInitialPosition, executor, threadFactory
        );
    }

    /**
     * Sets the longest time a single poll of a consumer waits for records. Defaults to {@link #DEFAULT_POLL_TIMEOUT}.
     *
     * @param pollTimeout the longest time a single poll waits for records, which must be positive
     * @return a copy of this configuration with the changed setting
     * @throws AxonConfigurationException if the {@code pollTimeout} is zero or negative
     */
    public KafkaSubscribableEventSourceConfiguration withPollTimeout(Duration pollTimeout) {
        Duration newPollTimeout = requirePositive(pollTimeout, "pollTimeout");
        return new KafkaSubscribableEventSourceConfiguration(
                subscription, groupId, codec, consumerCount, maxBatchSize, failedRecordPolicy, retryInitialBackoff,
                retryMaxBackoff, undecodableRecordPolicy, newPollTimeout, revocationTimeout, consumerProperties,
                retentionGapPolicy, initialPosition, executor, threadFactory
        );
    }

    /**
     * Sets how long a consumer waits for the events in progress of a partition that Kafka assigns to another consumer.
     * Events that do not finish in time are processed again by the new owner of the partition.
     * <p>
     * The consumer waits inside its {@code poll}, so the revocation timeout, plus the time to commit the offsets, must
     * stay well below the consumer's {@code max.poll.interval.ms} (5 minutes by default).
     * <p>
     * The source also gives events in progress the revocation timeout when it stops; see
     * {@link KafkaSubscribableEventSource#shutdown()} for how long stopping takes. Defaults to
     * {@link #DEFAULT_REVOCATION_TIMEOUT}.
     *
     * @param revocationTimeout how long to wait for events in progress, which must be positive
     * @return a copy of this configuration with the changed setting
     * @throws AxonConfigurationException if the {@code revocationTimeout} is zero or negative
     */
    public KafkaSubscribableEventSourceConfiguration withRevocationTimeout(Duration revocationTimeout) {
        Duration newRevocationTimeout = requirePositive(revocationTimeout, "revocationTimeout");
        return new KafkaSubscribableEventSourceConfiguration(
                subscription, groupId, codec, consumerCount, maxBatchSize, failedRecordPolicy, retryInitialBackoff,
                retryMaxBackoff, undecodableRecordPolicy, pollTimeout, newRevocationTimeout, consumerProperties,
                retentionGapPolicy, initialPosition, executor, threadFactory
        );
    }

    /**
     * Sets the consumer settings specific to this source, which take precedence over those of the
     * {@link io.axoniq.framework.kafka.common.KafkaClientFactory}. The group identifier and disabling automatic offset
     * commits cannot be overridden: a {@code group.id} or {@code enable.auto.commit} given here is not used, and the
     * source logs a warning.
     * <p>
     * A {@code group.instance.id} enables static membership. Every consumer needs an identifier of its own, so with
     * more than one {@link #withConsumerCount(int) consumer}, the source suffixes it with each consumer's index:
     * {@code <group.instance.id>-0}, {@code <group.instance.id>-1}, and so on.
     * <p>
     * An {@code isolation.level} given here replaces the source's default of {@code read_committed}.
     * <p>
     * Setting {@code auto.offset.reset} to another value than {@code none} replaces the
     * {@link #withRetentionGapPolicy(RetentionGapPolicy) retention gap policy} and the
     * {@link #withInitialPosition(InitialPosition) initial position} with Kafka's own reset behavior. With
     * {@code latest}, a retention gap then silently skips to the end of the partition. Defaults to no consumer settings
     * besides those of the client factory.
     *
     * @param consumerProperties the consumer settings specific to this source, using the property names of the
     *                           {@code kafka-clients} library
     * @return a copy of this configuration with the changed setting
     */
    public KafkaSubscribableEventSourceConfiguration withConsumerProperties(Map<String, Object> consumerProperties) {
        Map<String, Object> newConsumerProperties = Map.copyOf(
                Objects.requireNonNull(consumerProperties, "The consumerProperties must not be null.")
        );
        return new KafkaSubscribableEventSourceConfiguration(
                subscription, groupId, codec, consumerCount, maxBatchSize, failedRecordPolicy, retryInitialBackoff,
                retryMaxBackoff, undecodableRecordPolicy, pollTimeout, revocationTimeout, newConsumerProperties,
                retentionGapPolicy, initialPosition, executor, threadFactory
        );
    }

    /**
     * Processes events on the given {@code executor}, instead of on virtual threads that the source creates.
     * <p>
     * The source hands the records of each partition to the executor as a chain of tasks, one record after the other,
     * and the records of different partitions concurrently. An executor with fewer threads than the partitions a
     * consumer processes at once makes partitions wait for each other. A record whose task the executor rejects is
     * retried after the retry backoff, without applying the {@link FailedRecordPolicy}: the offsets of the records
     * before it are committed, and processing continues at that record. The executor must run every task it is given,
     * or reject it by throwing a {@link java.util.concurrent.RejectedExecutionException}, on another thread than the
     * one submitting it. An executor that discards tasks silently would leave the record's partition paused, without
     * reporting it as stopped, until Kafka assigns the partition anew, and one that runs rejected tasks on the
     * submitting thread would process events on a polling thread, which then stops polling and risks being evicted from
     * the group. A {@link ThreadPoolExecutor} with a {@link ThreadPoolExecutor.DiscardPolicy DiscardPolicy},
     * {@link ThreadPoolExecutor.DiscardOldestPolicy DiscardOldestPolicy} or
     * {@link ThreadPoolExecutor.CallerRunsPolicy CallerRunsPolicy} is therefore rejected. The polling threads never run
     * on the executor; see {@link #withThreadFactory(ThreadFactory)}.
     * <p>
     * The application owns the executor: the source does not shut it down when it stops, so shut it down after the
     * source has stopped.
     *
     * @param executor the executor that processes events
     * @return a copy of this configuration with the changed setting
     * @throws AxonConfigurationException if the {@code executor} is a {@link ThreadPoolExecutor} that discards tasks it
     *                                    cannot run, or runs them on the submitting thread
     */
    public KafkaSubscribableEventSourceConfiguration withExecutor(Executor executor) {
        Objects.requireNonNull(executor, "The executor must not be null.");
        if (executor instanceof ThreadPoolExecutor pool) {
            RejectedExecutionHandler policy = pool.getRejectedExecutionHandler();
            if (policy instanceof ThreadPoolExecutor.DiscardPolicy
                    || policy instanceof ThreadPoolExecutor.DiscardOldestPolicy) {
                throw new AxonConfigurationException(
                        "The executor of the Kafka source for consumer group [" + groupId + "] discards tasks it "
                                + "cannot run, which would leave partitions paused without notice. Use a "
                                + "rejected-execution policy that throws, such as ThreadPoolExecutor.AbortPolicy."
                );
            }
            if (policy instanceof ThreadPoolExecutor.CallerRunsPolicy) {
                throw new AxonConfigurationException(
                        "The executor of the Kafka source for consumer group [" + groupId + "] runs tasks it cannot "
                                + "run on the submitting thread, which would process events on the polling thread. "
                                + "Use a rejected-execution policy that throws, such as ThreadPoolExecutor.AbortPolicy."
                );
            }
        }
        Executor newExecutor = executor;
        return new KafkaSubscribableEventSourceConfiguration(
                subscription, groupId, codec, consumerCount, maxBatchSize, failedRecordPolicy, retryInitialBackoff,
                retryMaxBackoff, undecodableRecordPolicy, pollTimeout, revocationTimeout, consumerProperties,
                retentionGapPolicy, initialPosition, newExecutor, threadFactory
        );
    }

    /**
     * Sets the factory of the threads on which the consumers poll Kafka, one thread per
     * {@link #withConsumerCount(int) consumer}. A polling thread runs for as long as its consumer does, so it is
     * created by a {@link ThreadFactory} rather than taken from a shared executor. Defaults to an
     * {@link AxonThreadFactory} that names its threads {@code KafkaSubscribableEventSource-<groupId>-<number>}.
     * <p>
     * Records are not processed on these threads; see {@link #withExecutor(Executor)}.
     * <p>
     * Like the threads of the framework's event processors, the default threads are not daemon threads: they keep the
     * JVM running until the source stops, which shutting down the configuration does. Give a factory that creates
     * daemon threads to let the JVM exit without that.
     *
     * @param threadFactory the factory of the consumers' polling threads
     * @return a copy of this configuration with the changed setting
     */
    public KafkaSubscribableEventSourceConfiguration withThreadFactory(ThreadFactory threadFactory) {
        ThreadFactory newThreadFactory = Objects.requireNonNull(threadFactory, "The threadFactory must not be null.");
        return new KafkaSubscribableEventSourceConfiguration(
                subscription, groupId, codec, consumerCount, maxBatchSize, failedRecordPolicy, retryInitialBackoff,
                retryMaxBackoff, undecodableRecordPolicy, pollTimeout, revocationTimeout, consumerProperties,
                retentionGapPolicy, initialPosition, executor, newThreadFactory
        );
    }

    /**
     * Returns the topics to consume.
     *
     * @return the topics to consume
     */
    public TopicSubscription subscription() {
        return subscription;
    }

    /**
     * Returns the consumer group to join.
     *
     * @return the identifier of the consumer group
     */
    public String groupId() {
        return groupId;
    }

    /**
     * Returns the codec that decodes records into events.
     *
     * @return the codec that decodes records into events
     */
    public KafkaEventCodec<?> codec() {
        return codec;
    }

    /**
     * Returns the number of consumers each application instance runs in the group.
     *
     * @return the number of consumers per application instance
     */
    public int consumerCount() {
        return consumerCount;
    }

    /**
     * Returns the largest number of consecutive records of one partition whose events are processed in one unit of
     * work.
     *
     * @return the largest number of records processed in one unit of work
     */
    public int maxBatchSize() {
        return maxBatchSize;
    }

    /**
     * Returns what to do with records whose event fails to be processed.
     *
     * @return the failed-record policy
     */
    public FailedRecordPolicy failedRecordPolicy() {
        return failedRecordPolicy;
    }

    /**
     * Returns the delay before the first retry of a failed record.
     *
     * @return the delay before the first retry
     */
    public Duration retryInitialBackoff() {
        return retryInitialBackoff;
    }

    /**
     * Returns the longest delay between retries of a failed record.
     *
     * @return the longest delay between retries
     */
    public Duration retryMaxBackoff() {
        return retryMaxBackoff;
    }

    /**
     * Returns what to do with records that carry no event.
     *
     * @return the undecodable-record policy
     */
    public UndecodableRecordPolicy undecodableRecordPolicy() {
        return undecodableRecordPolicy;
    }

    /**
     * Returns the longest time a single poll of a consumer waits for records.
     *
     * @return the poll timeout
     */
    public Duration pollTimeout() {
        return pollTimeout;
    }

    /**
     * Returns how long to wait for events in progress when Kafka takes partitions away.
     *
     * @return the revocation timeout
     */
    public Duration revocationTimeout() {
        return revocationTimeout;
    }

    /**
     * Returns the consumer settings specific to this source.
     *
     * @return the consumer settings, as an unmodifiable map
     */
    public Map<String, Object> consumerProperties() {
        return consumerProperties;
    }

    /**
     * Returns what to do when a committed offset was lost to retention.
     *
     * @return the retention gap policy
     */
    public RetentionGapPolicy retentionGapPolicy() {
        return retentionGapPolicy;
    }

    /**
     * Returns where the consumer group starts consuming a partition for which it has no committed offset.
     *
     * @return the initial position
     */
    public InitialPosition initialPosition() {
        return initialPosition;
    }

    /**
     * Returns the executor that processes events, when the application provides one.
     *
     * @return the executor that processes events, or {@code null} when the source processes events on virtual threads
     * it creates itself
     */
    public @Nullable Executor executor() {
        return executor;
    }

    /**
     * Returns the factory of the threads on which the consumers poll Kafka.
     *
     * @return the factory of the consumers' polling threads
     */
    public ThreadFactory threadFactory() {
        return threadFactory;
    }

    @Override
    public String toString() {
        return "KafkaSubscribableEventSourceConfiguration{subscription=" + subscription
                + ", groupId=" + groupId
                + ", codec=" + codec
                + ", consumerCount=" + consumerCount
                + ", maxBatchSize=" + maxBatchSize
                + ", failedRecordPolicy=" + failedRecordPolicy
                + ", retryInitialBackoff=" + retryInitialBackoff
                + ", retryMaxBackoff=" + retryMaxBackoff
                + ", undecodableRecordPolicy=" + undecodableRecordPolicy
                + ", pollTimeout=" + pollTimeout
                + ", revocationTimeout=" + revocationTimeout
                + ", consumerProperties=" + consumerProperties.keySet()
                + ", retentionGapPolicy=" + retentionGapPolicy
                + ", initialPosition=" + initialPosition
                + ", executor=" + executor
                + ", threadFactory=" + threadFactory + "}";
    }
}
