/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.publishing;

import io.axoniq.framework.kafka.codec.KafkaEventCodec;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.axonframework.common.AxonConfigurationException;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;

import static org.axonframework.common.BuilderUtils.*;

/**
 * The settings of a {@link KafkaEventSink}: how it encodes events, where it publishes them, and how it confirms that
 * they reached Kafka.
 * <p>
 * Start from {@link #create(KafkaEventCodec, TopicResolver)} and adjust the defaults with the {@code with} methods,
 * which return a modified copy. The defaults are:
 * <ul>
 *     <li>records are published {@link RecordKeyResolver#none() without a key};</li>
 *     <li>the {@link ConfirmationMode#WAIT_FOR_ACK} confirmation mode, with an acknowledgement timeout of
 *     {@link #DEFAULT_ACK_TIMEOUT};</li>
 *     <li>no producer settings besides those of the {@link io.axoniq.framework.kafka.common.KafkaClientFactory};</li>
 *     <li>at most {@link #DEFAULT_MAX_IDLE_PRODUCERS} idle transactional producers;</li>
 *     <li>no commit executor: a Kafka transaction commits on the thread that commits the processing context.</li>
 * </ul>
 * <pre>{@code
 * KafkaEventSinkConfiguration configuration =
 *         KafkaEventSinkConfiguration.create(new DefaultKafkaEventCodec(eventConverter),
 *                                            TopicResolver.fixed("parcels"))
 *                                    .withRecordKeyResolver(RecordKeyResolver.fromMetadata("parcelId"))
 *                                    .withTransactionalIdPrefix("parcel-service-1-")
 *                                    .withConfirmationMode(ConfirmationMode.TRANSACTIONAL);
 * }</pre>
 *
 * @author Allard Buijze
 * @author Steven van Beelen
 * @since 5.5.0
 */
public final class KafkaEventSinkConfiguration {

    /**
     * The default time the {@link ConfirmationMode#WAIT_FOR_ACK} mode waits for Kafka to acknowledge records: 30
     * seconds.
     */
    public static final Duration DEFAULT_ACK_TIMEOUT = Duration.ofSeconds(30);
    /**
     * The default confirmation mode: {@link ConfirmationMode#WAIT_FOR_ACK}.
     */
    public static final ConfirmationMode DEFAULT_CONFIRMATION_MODE = ConfirmationMode.WAIT_FOR_ACK;
    /**
     * The default number of transactional producers a sink keeps idle in the {@link ConfirmationMode#TRANSACTIONAL}
     * mode: 10.
     */
    public static final int DEFAULT_MAX_IDLE_PRODUCERS = 10;

    private final KafkaEventCodec<?> codec;
    private final TopicResolver topicResolver;
    private final RecordKeyResolver recordKeyResolver;
    private final ConfirmationMode confirmationMode;
    private final Duration ackTimeout;
    private final @Nullable String transactionalIdPrefix;
    private final int maxIdleProducers;
    private final Map<String, Object> producerProperties;
    private final @Nullable Executor commitExecutor;

    private KafkaEventSinkConfiguration(
            KafkaEventCodec<?> codec,
            TopicResolver topicResolver,
            RecordKeyResolver recordKeyResolver,
            ConfirmationMode confirmationMode,
            Duration ackTimeout,
            @Nullable String transactionalIdPrefix,
            int maxIdleProducers,
            Map<String, Object> producerProperties,
            @Nullable Executor commitExecutor
    ) {
        this.codec = codec;
        this.topicResolver = topicResolver;
        this.recordKeyResolver = recordKeyResolver;
        this.confirmationMode = confirmationMode;
        this.ackTimeout = ackTimeout;
        this.transactionalIdPrefix = transactionalIdPrefix;
        this.maxIdleProducers = maxIdleProducers;
        this.producerProperties = producerProperties;
        this.commitExecutor = commitExecutor;
    }

    /**
     * Creates a configuration that encodes events with the given {@code codec} and publishes them to the topics the
     * given {@code topicResolver} resolves, with defaults for all other settings.
     *
     * @param codec         the codec that encodes events as records
     * @param topicResolver the resolver of the topic to publish each event to
     * @return a configuration with the given {@code codec} and {@code topicResolver}, and defaults otherwise
     */
    public static KafkaEventSinkConfiguration create(KafkaEventCodec<?> codec, TopicResolver topicResolver) {
        KafkaEventCodec<?> newCodec = Objects.requireNonNull(codec, "The codec must not be null.");
        TopicResolver newTopicResolver = Objects.requireNonNull(topicResolver, "The topicResolver must not be null.");
        return new KafkaEventSinkConfiguration(
                newCodec, newTopicResolver, RecordKeyResolver.none(), DEFAULT_CONFIRMATION_MODE, DEFAULT_ACK_TIMEOUT,
                null, DEFAULT_MAX_IDLE_PRODUCERS, Map.of(), null
        );
    }

    /**
     * Resolves the topic of each event with the given {@code topicResolver}.
     *
     * @param topicResolver the resolver of the topic to publish each event to
     * @return a copy of this configuration with the changed setting
     */
    public KafkaEventSinkConfiguration withTopicResolver(TopicResolver topicResolver) {
        TopicResolver newTopicResolver = Objects.requireNonNull(topicResolver, "The topicResolver must not be null.");
        return new KafkaEventSinkConfiguration(
                codec, newTopicResolver, recordKeyResolver, confirmationMode, ackTimeout, transactionalIdPrefix,
                maxIdleProducers, producerProperties, commitExecutor
        );
    }

    /**
     * Resolves record keys with the given {@code recordKeyResolver}. Defaults to {@link RecordKeyResolver#none()},
     * which publishes records without a key.
     *
     * @param recordKeyResolver the resolver of the key of each record
     * @return a copy of this configuration with the changed setting
     */
    public KafkaEventSinkConfiguration withRecordKeyResolver(RecordKeyResolver recordKeyResolver) {
        RecordKeyResolver newRecordKeyResolver =
                Objects.requireNonNull(recordKeyResolver, "The recordKeyResolver must not be null.");
        return new KafkaEventSinkConfiguration(
                codec, topicResolver, newRecordKeyResolver, confirmationMode, ackTimeout, transactionalIdPrefix,
                maxIdleProducers, producerProperties, commitExecutor
        );
    }

    /**
     * Sets how the sink confirms that records reached Kafka. The {@link ConfirmationMode#TRANSACTIONAL} mode also
     * requires a {@link #withTransactionalIdPrefix(String) transactional identifier prefix}. Defaults to
     * {@link #DEFAULT_CONFIRMATION_MODE}.
     *
     * @param confirmationMode how the sink confirms that records reached Kafka
     * @return a copy of this configuration with the changed setting
     */
    public KafkaEventSinkConfiguration withConfirmationMode(ConfirmationMode confirmationMode) {
        ConfirmationMode newConfirmationMode =
                Objects.requireNonNull(confirmationMode, "The confirmationMode must not be null.");
        return new KafkaEventSinkConfiguration(
                codec, topicResolver, recordKeyResolver, newConfirmationMode, ackTimeout, transactionalIdPrefix,
                maxIdleProducers, producerProperties, commitExecutor
        );
    }

    /**
     * Sets how long the {@link ConfirmationMode#WAIT_FOR_ACK} mode waits for Kafka to acknowledge records. Defaults to
     * {@link #DEFAULT_ACK_TIMEOUT}.
     *
     * @param ackTimeout how long to wait for Kafka to acknowledge records, which must be positive
     * @return a copy of this configuration with the changed setting
     * @throws AxonConfigurationException if the {@code ackTimeout} is zero or negative
     */
    public KafkaEventSinkConfiguration withAckTimeout(Duration ackTimeout) {
        Objects.requireNonNull(ackTimeout, "The ackTimeout must not be null.");
        assertThat(ackTimeout, Duration::isPositive, "The ackTimeout must be positive.");
        Duration newAckTimeout = ackTimeout;
        return new KafkaEventSinkConfiguration(
                codec, topicResolver, recordKeyResolver, confirmationMode, newAckTimeout, transactionalIdPrefix,
                maxIdleProducers, producerProperties, commitExecutor
        );
    }

    /**
     * Sets the prefix of the identifiers of this sink's transactional producers.
     * <p>
     * The prefix must be unique to each application instance and stable across its restarts: instances that share a
     * prefix fence off each other's producers. After a restart, open transactions under identifiers the instance no
     * longer uses expire after the producer's {@code transaction.timeout.ms}. Defaults to no prefix.
     *
     * @param transactionalIdPrefix the prefix of the transactional identifiers of this sink's producers
     * @return a copy of this configuration with the changed setting
     * @throws AxonConfigurationException if the {@code transactionalIdPrefix} is blank
     */
    public KafkaEventSinkConfiguration withTransactionalIdPrefix(String transactionalIdPrefix) {
        Objects.requireNonNull(transactionalIdPrefix, "The transactionalIdPrefix must not be null.");
        String newTransactionalIdPrefix =
                assertNonBlank(transactionalIdPrefix, "The transactionalIdPrefix must not be blank.");
        return new KafkaEventSinkConfiguration(
                codec, topicResolver, recordKeyResolver, confirmationMode, ackTimeout, newTransactionalIdPrefix,
                maxIdleProducers, producerProperties, commitExecutor
        );
    }

    /**
     * Sets how many transactional producers the {@link ConfirmationMode#TRANSACTIONAL} mode keeps idle, ready for the
     * next transaction.
     * <p>
     * The sink runs every Kafka transaction on a producer of its own, and creates a producer whenever a transaction
     * begins while all others are in use. The number of producers therefore follows the number of processing contexts
     * that publish at the same time, which this setting does not limit. A producer released while this many are idle
     * already is closed, keeping the producers with the lowest transactional identifiers. Defaults to
     * {@link #DEFAULT_MAX_IDLE_PRODUCERS}. The other confirmation modes ignore this setting.
     *
     * @param maxIdleProducers the most transactional producers to keep idle, which must be positive
     * @return a copy of this configuration with the changed setting
     * @throws AxonConfigurationException if the {@code maxIdleProducers} is zero or negative
     */
    public KafkaEventSinkConfiguration withMaxIdleProducers(int maxIdleProducers) {
        assertStrictPositive(maxIdleProducers, "The maxIdleProducers must be positive.");
        int newMaxIdleProducers = maxIdleProducers;
        return new KafkaEventSinkConfiguration(
                codec, topicResolver, recordKeyResolver, confirmationMode, ackTimeout, transactionalIdPrefix,
                newMaxIdleProducers, producerProperties, commitExecutor
        );
    }

    /**
     * Sets the producer settings specific to this sink, which take precedence over those of the
     * {@link io.axoniq.framework.kafka.common.KafkaClientFactory}. They must not set {@code transactional.id}: the sink
     * sets the transactional identifiers of its producers itself, from the
     * {@link #withTransactionalIdPrefix(String) transactional identifier prefix}. Defaults to no producer settings
     * besides those of the client factory.
     *
     * @param producerProperties the producer settings specific to this sink, using the property names of the
     *                           {@code kafka-clients} library
     * @return a copy of this configuration with the changed setting
     * @throws AxonConfigurationException if the {@code producerProperties} set {@code transactional.id}
     */
    public KafkaEventSinkConfiguration withProducerProperties(Map<String, Object> producerProperties) {
        Map<String, Object> copy = Map.copyOf(
                Objects.requireNonNull(producerProperties, "The producerProperties must not be null.")
        );
        assertThat(copy, properties -> !properties.containsKey(ProducerConfig.TRANSACTIONAL_ID_CONFIG),
                   "The producerProperties must not set " + ProducerConfig.TRANSACTIONAL_ID_CONFIG + ": the sink sets "
                           + "the transactional identifiers of its producers itself, from the transactional "
                           + "identifier prefix of the TRANSACTIONAL confirmation mode.");
        Map<String, Object> newProducerProperties = copy;
        return new KafkaEventSinkConfiguration(
                codec, topicResolver, recordKeyResolver, confirmationMode, ackTimeout, transactionalIdPrefix,
                maxIdleProducers, newProducerProperties, commitExecutor
        );
    }

    /**
     * Commits the Kafka transactions of the {@link ConfirmationMode#TRANSACTIONAL} mode on the given
     * {@code commitExecutor}.
     * <p>
     * By default, the commit runs on, and blocks, the thread that commits the processing context, for at most the
     * producer's {@code max.block.ms}. With a commit executor, that thread is released, and the processing context
     * completes its commit once the Kafka transaction has committed. Events published outside a processing context get
     * a transaction of their own, which then runs entirely on the commit executor: beginning it, sending the records
     * and committing it. The other confirmation modes ignore this setting.
     *
     * @param commitExecutor the executor on which to commit Kafka transactions
     * @return a copy of this configuration with the changed setting
     */
    public KafkaEventSinkConfiguration withCommitExecutor(Executor commitExecutor) {
        Executor newCommitExecutor = Objects.requireNonNull(commitExecutor, "The commitExecutor must not be null.");
        return new KafkaEventSinkConfiguration(
                codec, topicResolver, recordKeyResolver, confirmationMode, ackTimeout, transactionalIdPrefix,
                maxIdleProducers, producerProperties, newCommitExecutor
        );
    }

    /**
     * Returns the codec that encodes events as records.
     *
     * @return the codec that encodes events as records
     */
    public KafkaEventCodec<?> codec() {
        return codec;
    }

    /**
     * Returns the resolver of the topic to publish each event to.
     *
     * @return the topic resolver
     */
    public TopicResolver topicResolver() {
        return topicResolver;
    }

    /**
     * Returns the resolver of the key of each record.
     *
     * @return the record key resolver
     */
    public RecordKeyResolver recordKeyResolver() {
        return recordKeyResolver;
    }

    /**
     * Returns how the sink confirms that records reached Kafka.
     *
     * @return the confirmation mode
     */
    public ConfirmationMode confirmationMode() {
        return confirmationMode;
    }

    /**
     * Returns how long the {@link ConfirmationMode#WAIT_FOR_ACK} mode waits for acknowledgements.
     *
     * @return the acknowledgement timeout
     */
    public Duration ackTimeout() {
        return ackTimeout;
    }

    /**
     * Returns the prefix of the transactional identifiers of the producers of the
     * {@link ConfirmationMode#TRANSACTIONAL} mode.
     *
     * @return the transactional identifier prefix, or {@code null} when none is configured
     */
    public @Nullable String transactionalIdPrefix() {
        return transactionalIdPrefix;
    }

    /**
     * Returns how many transactional producers the {@link ConfirmationMode#TRANSACTIONAL} mode keeps idle.
     *
     * @return the most idle transactional producers
     */
    public int maxIdleProducers() {
        return maxIdleProducers;
    }

    /**
     * Returns the producer settings specific to this sink, which take precedence over those of the client factory.
     *
     * @return the producer settings, as an unmodifiable map
     */
    public Map<String, Object> producerProperties() {
        return producerProperties;
    }

    /**
     * Returns the executor on which the {@link ConfirmationMode#TRANSACTIONAL} mode commits Kafka transactions.
     *
     * @return the commit executor, or {@code null} to commit on the thread that commits the processing context
     */
    public @Nullable Executor commitExecutor() {
        return commitExecutor;
    }

    @Override
    public String toString() {
        return "KafkaEventSinkConfiguration{codec=" + codec
                + ", topicResolver=" + topicResolver
                + ", recordKeyResolver=" + recordKeyResolver
                + ", confirmationMode=" + confirmationMode
                + ", ackTimeout=" + ackTimeout
                + ", transactionalIdPrefix=" + transactionalIdPrefix
                + ", maxIdleProducers=" + maxIdleProducers
                + ", producerProperties=" + producerProperties.keySet()
                + ", commitExecutor=" + commitExecutor + "}";
    }
}
