/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.streaming;

import io.axoniq.framework.kafka.codec.KafkaEventCodec;
import io.axoniq.framework.kafka.codec.UndecodableRecordPolicy;
import io.axoniq.framework.kafka.common.RetentionGapPolicy;
import io.axoniq.framework.kafka.common.TopicSubscription;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.AxonThreadFactory;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ThreadFactory;

import static io.axoniq.framework.kafka.common.KafkaConnectorUtils.requirePositive;
import static org.axonframework.common.BuilderUtils.assertStrictPositive;

/**
 * The settings of a {@link KafkaStreamableEventSource}: which topics it reads, how it decodes records, and how it reads
 * them.
 * <p>
 * Start from {@link #create(KafkaEventCodec, TopicSubscription)} and adjust the defaults with the {@code with} methods,
 * which return a modified copy. The defaults are:
 * <ul>
 *     <li>records that carry no event are skipped with a warning ({@link UndecodableRecordPolicy#SKIP_AND_LOG});</li>
 *     <li>a position lost to retention fails the stream ({@link RetentionGapPolicy#FAIL});</li>
 *     <li>a buffer of {@value #DEFAULT_BUFFER_SIZE} events between the Kafka consumer and the processor;</li>
 *     <li>a poll timeout of {@link #DEFAULT_POLL_TIMEOUT};</li>
 *     <li>new partitions, and new topics matching a pattern, are discovered every
 *     {@link #DEFAULT_METADATA_REFRESH_INTERVAL};</li>
 *     <li>no consumer settings besides those of the {@link io.axoniq.framework.kafka.common.KafkaClientFactory};</li>
 *     <li>the polling thread of each open stream is created by an {@link AxonThreadFactory} named
 *     {@value #DEFAULT_THREAD_GROUP_NAME}; the {@link io.axoniq.framework.kafka.configuration.KafkaConnector} names
 *     it after the source instead.</li>
 * </ul>
 * <pre>{@code
 * KafkaStreamableEventSourceConfiguration configuration =
 *         KafkaStreamableEventSourceConfiguration.create(new DefaultKafkaEventCodec(eventConverter),
 *                                                        TopicSubscription.topics("parcels"))
 *                                                .withRetentionGapPolicy(RetentionGapPolicy.RESET_TO_EARLIEST);
 * }</pre>
 *
 * @author Allard Buijze
 * @author Steven van Beelen
 * @since 5.5.0
 */
public final class KafkaStreamableEventSourceConfiguration {

    /**
     * The default number of events buffered between the Kafka consumer and the processor.
     */
    public static final int DEFAULT_BUFFER_SIZE = 1024;
    /**
     * The default poll timeout: 500 milliseconds.
     */
    public static final Duration DEFAULT_POLL_TIMEOUT = Duration.ofMillis(500);
    /**
     * The default metadata refresh interval: 30 seconds.
     */
    public static final Duration DEFAULT_METADATA_REFRESH_INTERVAL = Duration.ofSeconds(30);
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
     * The name of the thread group of the default thread factory: {@value}.
     */
    public static final String DEFAULT_THREAD_GROUP_NAME = "KafkaStreamableEventSource";

    private final TopicSubscription subscription;
    private final KafkaEventCodec<?> codec;
    private final UndecodableRecordPolicy undecodableRecordPolicy;
    private final RetentionGapPolicy retentionGapPolicy;
    private final int bufferSize;
    private final Duration pollTimeout;
    private final Duration metadataRefreshInterval;
    private final Map<String, Object> consumerProperties;
    private final ThreadFactory threadFactory;

    private KafkaStreamableEventSourceConfiguration(
            TopicSubscription subscription,
            KafkaEventCodec<?> codec,
            UndecodableRecordPolicy undecodableRecordPolicy,
            RetentionGapPolicy retentionGapPolicy,
            int bufferSize,
            Duration pollTimeout,
            Duration metadataRefreshInterval,
            Map<String, Object> consumerProperties,
            ThreadFactory threadFactory
    ) {
        this.subscription = subscription;
        this.codec = codec;
        this.undecodableRecordPolicy = undecodableRecordPolicy;
        this.retentionGapPolicy = retentionGapPolicy;
        this.bufferSize = bufferSize;
        this.pollTimeout = pollTimeout;
        this.metadataRefreshInterval = metadataRefreshInterval;
        this.consumerProperties = consumerProperties;
        this.threadFactory = threadFactory;
    }

    /**
     * Creates a configuration that reads the topics of the given {@code subscription} and decodes them with the given
     * {@code codec}, with defaults for all other settings.
     *
     * @param codec        the codec that decodes records into events
     * @param subscription the topics to read
     * @return a configuration with the given {@code codec} and {@code subscription}, and defaults otherwise
     */
    public static KafkaStreamableEventSourceConfiguration create(KafkaEventCodec<?> codec,
                                                                 TopicSubscription subscription) {
        KafkaEventCodec<?> newCodec = Objects.requireNonNull(codec, "The codec must not be null.");
        TopicSubscription newSubscription = Objects.requireNonNull(subscription, "The subscription must not be null.");
        return new KafkaStreamableEventSourceConfiguration(
                newSubscription, newCodec, DEFAULT_UNDECODABLE_RECORD_POLICY, DEFAULT_RETENTION_GAP_POLICY,
                DEFAULT_BUFFER_SIZE, DEFAULT_POLL_TIMEOUT, DEFAULT_METADATA_REFRESH_INTERVAL, Map.of(),
                new AxonThreadFactory(DEFAULT_THREAD_GROUP_NAME)
        );
    }

    /**
     * Sets what to do with records that carry no event. Defaults to {@link #DEFAULT_UNDECODABLE_RECORD_POLICY}.
     *
     * @param undecodableRecordPolicy what to do with records that carry no event
     * @return a copy of this configuration with the changed setting
     */
    public KafkaStreamableEventSourceConfiguration withUndecodableRecordPolicy(
            UndecodableRecordPolicy undecodableRecordPolicy
    ) {
        UndecodableRecordPolicy newUndecodableRecordPolicy =
                Objects.requireNonNull(undecodableRecordPolicy, "The undecodableRecordPolicy must not be null.");
        return new KafkaStreamableEventSourceConfiguration(
                subscription, codec, newUndecodableRecordPolicy, retentionGapPolicy, bufferSize, pollTimeout,
                metadataRefreshInterval, consumerProperties, threadFactory
        );
    }

    /**
     * Sets what to do when a position was lost to retention. Defaults to {@link #DEFAULT_RETENTION_GAP_POLICY}.
     *
     * @param retentionGapPolicy what to do when a position was lost to retention
     * @return a copy of this configuration with the changed setting
     */
    public KafkaStreamableEventSourceConfiguration withRetentionGapPolicy(RetentionGapPolicy retentionGapPolicy) {
        RetentionGapPolicy newRetentionGapPolicy =
                Objects.requireNonNull(retentionGapPolicy, "The retentionGapPolicy must not be null.");
        return new KafkaStreamableEventSourceConfiguration(
                subscription, codec, undecodableRecordPolicy, newRetentionGapPolicy, bufferSize, pollTimeout,
                metadataRefreshInterval, consumerProperties, threadFactory
        );
    }

    /**
     * Sets the number of events buffered between the Kafka consumer and the processor. Defaults to
     * {@link #DEFAULT_BUFFER_SIZE}.
     *
     * @param bufferSize the number of events buffered between the consumer and the processor, at least 1
     * @return a copy of this configuration with the changed setting
     * @throws AxonConfigurationException if the {@code bufferSize} is less than 1
     */
    public KafkaStreamableEventSourceConfiguration withBufferSize(int bufferSize) {
        assertStrictPositive(bufferSize, "The bufferSize must be at least 1.");
        int newBufferSize = bufferSize;
        return new KafkaStreamableEventSourceConfiguration(
                subscription, codec, undecodableRecordPolicy, retentionGapPolicy, newBufferSize, pollTimeout,
                metadataRefreshInterval, consumerProperties, threadFactory
        );
    }

    /**
     * Sets the longest time a single poll of the consumer waits for records. Defaults to
     * {@link #DEFAULT_POLL_TIMEOUT}.
     *
     * @param pollTimeout the longest time a single poll of the consumer waits for records, which must be positive
     * @return a copy of this configuration with the changed setting
     * @throws AxonConfigurationException if the {@code pollTimeout} is zero or negative
     */
    public KafkaStreamableEventSourceConfiguration withPollTimeout(Duration pollTimeout) {
        Duration newPollTimeout = requirePositive(pollTimeout, "pollTimeout");
        return new KafkaStreamableEventSourceConfiguration(
                subscription, codec, undecodableRecordPolicy, retentionGapPolicy, bufferSize, newPollTimeout,
                metadataRefreshInterval, consumerProperties, threadFactory
        );
    }

    /**
     * Sets how often every open stream looks for new partitions of its topics, and, with a topic pattern, for new
     * matching topics. Each lookup describes the named topics, or, with a topic pattern, lists all topics of the
     * cluster. Defaults to {@link #DEFAULT_METADATA_REFRESH_INTERVAL}.
     *
     * @param metadataRefreshInterval how often to look for new partitions and topics, which must be positive
     * @return a copy of this configuration with the changed setting
     * @throws AxonConfigurationException if the {@code metadataRefreshInterval} is zero or negative
     */
    public KafkaStreamableEventSourceConfiguration withMetadataRefreshInterval(Duration metadataRefreshInterval) {
        Duration newMetadataRefreshInterval = requirePositive(metadataRefreshInterval, "metadataRefreshInterval");
        return new KafkaStreamableEventSourceConfiguration(
                subscription, codec, undecodableRecordPolicy, retentionGapPolicy, bufferSize, pollTimeout,
                newMetadataRefreshInterval, consumerProperties, threadFactory
        );
    }

    /**
     * Sets the consumer settings specific to this source, which take precedence over those of the
     * {@link io.axoniq.framework.kafka.common.KafkaClientFactory}. Settings the source relies on cannot be overridden:
     * a {@code group.id}, an {@code enable.auto.commit} other than {@code false} or an {@code auto.offset.reset} other
     * than {@code none} given here is not used, and the source logs a warning. Defaults to no consumer settings besides
     * those of the client factory.
     *
     * @param consumerProperties the consumer settings specific to this source, using the property names of the
     *                           {@code kafka-clients} library
     * @return a copy of this configuration with the changed setting
     */
    public KafkaStreamableEventSourceConfiguration withConsumerProperties(Map<String, Object> consumerProperties) {
        Map<String, Object> newConsumerProperties = Map.copyOf(
                Objects.requireNonNull(consumerProperties, "The consumerProperties must not be null.")
        );
        return new KafkaStreamableEventSourceConfiguration(
                subscription, codec, undecodableRecordPolicy, retentionGapPolicy, bufferSize, pollTimeout,
                metadataRefreshInterval, newConsumerProperties, threadFactory
        );
    }

    /**
     * Sets the factory of the threads that poll Kafka, one for each open stream, which exits when the stream is closed
     * or the source shut down. Defaults to an {@link AxonThreadFactory} with thread group
     * {@value #DEFAULT_THREAD_GROUP_NAME}.
     * <p>
     * Like the threads of the framework's event processors, the default threads are not daemon threads: they keep the
     * JVM running until the source stops, which shutting down the configuration does. Give a factory that creates
     * daemon threads to let the JVM exit without that.
     *
     * @param threadFactory the factory of the polling threads
     * @return a copy of this configuration with the changed setting
     */
    public KafkaStreamableEventSourceConfiguration withThreadFactory(ThreadFactory threadFactory) {
        ThreadFactory newThreadFactory = Objects.requireNonNull(threadFactory, "The threadFactory must not be null.");
        return new KafkaStreamableEventSourceConfiguration(
                subscription, codec, undecodableRecordPolicy, retentionGapPolicy, bufferSize, pollTimeout,
                metadataRefreshInterval, consumerProperties, newThreadFactory
        );
    }

    /**
     * Returns the topics to read.
     *
     * @return the topics to read
     */
    public TopicSubscription subscription() {
        return subscription;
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
     * Returns what to do with records that carry no event.
     *
     * @return the undecodable-record policy
     */
    public UndecodableRecordPolicy undecodableRecordPolicy() {
        return undecodableRecordPolicy;
    }

    /**
     * Returns what to do when a position was lost to retention.
     *
     * @return the retention gap policy
     */
    public RetentionGapPolicy retentionGapPolicy() {
        return retentionGapPolicy;
    }

    /**
     * Returns the number of events buffered between the consumer and the processor.
     *
     * @return the buffer size
     */
    public int bufferSize() {
        return bufferSize;
    }

    /**
     * Returns the longest time a single poll of the consumer waits for records.
     *
     * @return the poll timeout
     */
    public Duration pollTimeout() {
        return pollTimeout;
    }

    /**
     * Returns how often to look for new partitions and topics.
     *
     * @return the metadata refresh interval
     */
    public Duration metadataRefreshInterval() {
        return metadataRefreshInterval;
    }

    /**
     * Returns the factory of the threads that poll Kafka, one for each open stream.
     *
     * @return the factory of the polling threads
     */
    public ThreadFactory threadFactory() {
        return threadFactory;
    }

    /**
     * Returns the consumer settings specific to this source, which take precedence over those of the client factory.
     *
     * @return the consumer settings, as an unmodifiable map
     */
    public Map<String, Object> consumerProperties() {
        return consumerProperties;
    }

    @Override
    public String toString() {
        return "KafkaStreamableEventSourceConfiguration{subscription=" + subscription
                + ", codec=" + codec
                + ", undecodableRecordPolicy=" + undecodableRecordPolicy
                + ", retentionGapPolicy=" + retentionGapPolicy
                + ", bufferSize=" + bufferSize
                + ", pollTimeout=" + pollTimeout
                + ", metadataRefreshInterval=" + metadataRefreshInterval
                + ", consumerProperties=" + consumerProperties.keySet()
                + ", threadFactory=" + threadFactory + "}";
    }
}
