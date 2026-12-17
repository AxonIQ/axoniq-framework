/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import io.axoniq.framework.kafka.common.ConsumerSettings;
import io.axoniq.framework.kafka.common.KafkaAxoniqAddon;
import io.axoniq.framework.kafka.common.KafkaClientFactory;
import io.axoniq.license.entitlement.EntitlementManager;
import org.axonframework.common.FutureUtils;
import org.axonframework.common.Registration;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.common.infra.DescribableComponent;
import org.axonframework.messaging.core.SubscribableEventSource;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.function.BiFunction;

/**
 * A {@link SubscribableEventSource} that consumes events from Kafka topics in a consumer group, for use by a
 * {@link org.axonframework.messaging.eventhandling.processing.subscribing.SubscribingEventProcessor}.
 * <p>
 * Kafka divides the work: it assigns the partitions of the subscribed topics to the members of the consumer group,
 * and moves them when members join or leave. Events of a partition are processed in order, and partitions are
 * processed concurrently, so the parallelism is the number of partitions, spread over all consumers of all
 * application instances. Progress is kept as committed offsets in Kafka: the offset after a record is committed only
 * once its event has been processed. A crash before the commit processes the event again, so events are delivered at
 * least once. Axon's sequencing policies, segments, token stores and processor resets do not apply, since all of
 * those are concerns of a
 * {@link org.axonframework.messaging.eventhandling.processing.streaming.StreamingEventProcessor}, which reads a
 * {@link org.axonframework.messaging.eventstreaming.StreamableEventSource} instead of a
 * {@link SubscribableEventSource}.
 * <p>
 * By default, every event is processed in a unit of work of its own, whose context carries the
 * {@link io.axoniq.framework.kafka.common.KafkaResources} of the record it came from. To process the events of
 * consecutive records of a partition together, in one unit of work, configure a
 * {@link KafkaSubscribableEventSourceConfiguration#maxBatchSize(int) maximum batch size}. Failed events are dealt with
 * by the source itself, according to the configured {@link FailedRecordPolicy}. Events are processed on virtual threads,
 * unless an executor is configured with
 * {@link KafkaSubscribableEventSourceConfiguration#executor(java.util.concurrent.Executor)}.
 * <p>
 * A source belongs to one subscriber: messages flow only while that subscriber is subscribed, and the consumer
 * group's progress is that subscriber's progress. A second subscriber is rejected with an
 * {@link IllegalStateException}: give each processor a source, with a consumer group, of its own.
 * <p>
 * Consumers start when the source is {@link #start() started} and a subscriber is present, and leave the consumer
 * group when the subscriber unsubscribes or the source {@link #shutdown() shuts down}.
 * <p>
 * Consumers retry transient failures, such as an unreachable broker, for as long as they run. A failure that retrying
 * cannot resolve, such as invalid settings or failed authentication or authorization, stops all consumers of the
 * source and is reported through its {@link #status() status}.
 * <p>
 * The source reads with {@code isolation.level=read_committed}: records of aborted Kafka transactions are skipped,
 * and consumption stops before the records of open ones. An {@code isolation.level} in the source's own
 * {@link KafkaSubscribableEventSourceConfiguration#consumerProperties(Map) consumer properties} changes this; one
 * in the settings of the {@link KafkaClientFactory} does not.
 * <p>
 * A new consumer group starts at the earliest record of each partition, unless configured to start at their end with
 * {@link KafkaSubscribableEventSourceConfiguration#initialPosition(InitialPosition)}. A committed offset that
 * Kafka has already deleted under the topic's retention settings is dealt with according to the configured
 * {@link io.axoniq.framework.kafka.common.RetentionGapPolicy}; by default, the source stops consuming that partition
 * until the consumer group's offsets are reset.
 * <p>
 * Example usage:
 * <pre>{@code
 * KafkaSubscribableEventSource source = new KafkaSubscribableEventSource(
 *         KafkaClientFactory.create(Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092")),
 *         KafkaSubscribableEventSourceConfiguration.create(new DefaultKafkaEventCodec(eventConverter),
 *                                                          TopicSubscription.topics("parcels"),
 *                                                          "billing")
 *                                                  .consumerCount(4),
 *         unitOfWorkFactory
 * );
 * }</pre>
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
public class KafkaSubscribableEventSource implements SubscribableEventSource, DescribableComponent {

    private static final Logger logger = LoggerFactory.getLogger(KafkaSubscribableEventSource.class);

    private final KafkaClientFactory clientFactory;
    private final KafkaSubscribableEventSourceConfiguration configuration;
    private final UnitOfWorkFactory unitOfWorkFactory;
    private final EntitlementManager entitlementManager;
    private @Nullable BiFunction<List<? extends EventMessage>, @Nullable ProcessingContext, CompletableFuture<?>>
            subscriber;
    private @Nullable ConsumerGroup<?> consumerGroup;
    private @Nullable Throwable failure;
    private CompletableFuture<Void> stopped = FutureUtils.emptyCompletedFuture();
    private boolean started;

    /**
     * Constructs a source that consumes events as the given {@code configuration} describes, with clients created by
     * the given {@code clientFactory}.
     *
     * @param clientFactory     the factory creating the Kafka clients of this source
     * @param configuration     the settings of this source
     * @param unitOfWorkFactory the factory of the units of work events are processed in
     */
    public KafkaSubscribableEventSource(KafkaClientFactory clientFactory,
                                        KafkaSubscribableEventSourceConfiguration configuration,
                                        UnitOfWorkFactory unitOfWorkFactory) {
        this(clientFactory, configuration, unitOfWorkFactory, EntitlementManager.INSTANCE);
    }

    /**
     * Constructs a source that registers the Kafka add-on with, and claims consumed events against, the given
     * {@code entitlementManager}.
     *
     * @param clientFactory      the factory creating the Kafka clients of this source
     * @param configuration      the settings of this source
     * @param unitOfWorkFactory  the factory of the units of work events are processed in
     * @param entitlementManager the entitlement manager consumed events are claimed against
     */
    KafkaSubscribableEventSource(KafkaClientFactory clientFactory,
                                 KafkaSubscribableEventSourceConfiguration configuration,
                                 UnitOfWorkFactory unitOfWorkFactory,
                                 EntitlementManager entitlementManager) {
        this.clientFactory = Objects.requireNonNull(clientFactory, "The clientFactory must not be null.");
        this.configuration = Objects.requireNonNull(configuration, "The configuration must not be null.");
        this.unitOfWorkFactory = Objects.requireNonNull(unitOfWorkFactory, "The unitOfWorkFactory must not be null.");
        this.entitlementManager = Objects.requireNonNull(entitlementManager,
                                                         "The entitlementManager must not be null.");
        entitlementManager.registerAddon(KafkaAxoniqAddon.class);
        warnAboutIgnoredSettings(configuration);
    }

    private static void warnAboutIgnoredSettings(KafkaSubscribableEventSourceConfiguration configuration) {
        ConsumerSettings.warnAboutIgnoredSubscribingSettings(configuration.consumerProperties(),
                                                             configuration.groupId(),
                                                             logger);
    }

    /**
     * Subscribes the given {@code eventsBatchConsumer} as the one subscriber of this source. Subscribing the same
     * subscriber again has no further effect. Consumers start once the source is also {@link #start() started}.
     *
     * @param eventsBatchConsumer the subscriber that processes the events of this source
     * @return a registration that unsubscribes the subscriber, stopping the consumers
     * @throws IllegalStateException if another subscriber is already subscribed
     */
    @Override
    public synchronized Registration subscribe(
            BiFunction<List<? extends EventMessage>, @Nullable ProcessingContext, CompletableFuture<?>>
                    eventsBatchConsumer
    ) {
        Objects.requireNonNull(eventsBatchConsumer, "The eventsBatchConsumer must not be null.");
        if (subscriber != null && subscriber != eventsBatchConsumer) {
            throw new IllegalStateException(
                    "The Kafka event source for consumer group [" + configuration.groupId() + "] already has a "
                            + "subscriber. Configure a source, with a consumer group of its own, for each processor."
            );
        }
        if (subscriber == null) {
            subscriber = eventsBatchConsumer;
            if (started) {
                startMembers();
            }
        }
        return () -> unsubscribe(eventsBatchConsumer);
    }

    private synchronized boolean unsubscribe(
            BiFunction<List<? extends EventMessage>, @Nullable ProcessingContext, CompletableFuture<?>> consumer
    ) {
        if (subscriber != consumer) {
            return false;
        }
        stopMembers();
        subscriber = null;
        return true;
    }

    /**
     * Starts consuming, once a subscriber is present. Applications configure the source to start in the
     * {@link org.axonframework.common.lifecycle.Phase#INBOUND_EVENT_CONNECTORS} phase, after subscribing processors
     * have subscribed.
     */
    public synchronized void start() {
        started = true;
        if (subscriber != null && consumerGroup == null) {
            startMembers();
        }
    }

    /**
     * Stops consuming, leaving the consumer group, and closes the source's clients. All consumers are asked to stop
     * at once. Events in progress are given the configured revocation timeout to
     * finish; their offsets are committed when they do. Events that do not finish in time are delivered again to the
     * next owner of their partition.
     * <p>
     * Stopping takes at most the revocation timeout plus 15 seconds. Give the
     * {@link org.axonframework.common.lifecycle.Phase#INBOUND_EVENT_CONNECTORS} phase at least that long: in Spring
     * Boot with {@code spring.lifecycle.timeout-per-shutdown-phase} (30 seconds by default), and otherwise with
     * {@link org.axonframework.common.configuration.LifecycleRegistry#registerLifecyclePhaseTimeout(long,
     * java.util.concurrent.TimeUnit)} (5 seconds by default).
     *
     * @return a future that completes when the source's consumers have stopped, or have been given up on after the
     * revocation timeout plus the time to commit their offsets and leave the group
     */
    public synchronized CompletableFuture<Void> shutdown() {
        started = false;
        stopMembers();
        return stopped;
    }

    /**
     * Returns the current status of this source: {@link KafkaSourceStatus.Running} while its consumers run,
     * {@link KafkaSourceStatus.Stopped} while they do not, and {@link KafkaSourceStatus.Failed} once a consumer failed
     * in a way that retrying cannot resolve, such as invalid settings or failed authentication or authorization.
     * While the consumers run, the status lists the partitions they own but do not progress on, see
     * {@link KafkaSourceStatus.Running#stoppedPartitions()}.
     * <p>
     * Such a failure is logged once. See {@link KafkaSourceStatus} for when each status applies.
     *
     * @return the current status of this source
     */
    public synchronized KafkaSourceStatus status() {
        if (failure != null) {
            return new KafkaSourceStatus.Failed(failure);
        }
        return consumerGroup != null
                ? new KafkaSourceStatus.Running(consumerGroup.stoppedPartitions())
                : KafkaSourceStatus.Stopped.INSTANCE;
    }

    private void startMembers() {
        CompletableFuture<Void> previousStop = stopped;
        if (!previousStop.isDone()) {
            // Consumers that join while the previous ones still leave the group would, with static membership, use
            // the same group.instance.id and fence each other off. They start once the previous ones have stopped.
            previousStop.whenComplete((result, exception) -> startMembersIfStillWanted());
            return;
        }
        failure = null;
        ConsumerGroup<?> starting = new ConsumerGroup<>(clientFactory,
                                                        configuration,
                                                        configuration.codec(),
                                                        unitOfWorkFactory,
                                                        entitlementManager);
        starting.failure().whenComplete((result, exception) -> {
            if (exception != null) {
                stopAfterFailure(starting, exception);
            }
        });
        try {
            starting.start(Objects.requireNonNull(subscriber));
        } catch (RuntimeException | Error e) {
            // Leaves nothing running: stops the consumers started so far, and closes the executor.
            try {
                stopped = CompletableFuture.allOf(stopped, starting.stop());
            } catch (RuntimeException | Error stopFailure) {
                e.addSuppressed(stopFailure);
            }
            throw e;
        }
        consumerGroup = starting;
    }

    /**
     * Starts the consumers that waited for the previous ones to stop, unless the source was shut down, the subscriber
     * unsubscribed or consumers were started in the meantime.
     */
    private synchronized void startMembersIfStillWanted() {
        if (!started || subscriber == null || consumerGroup != null) {
            return;
        }
        try {
            startMembers();
        } catch (RuntimeException | Error exception) {
            failure = exception;
            logger.error("Starting the consumers of consumer group [{}] failed.", configuration.groupId(), exception);
        }
    }

    /**
     * Stops all consumers of the given {@code failed} consumer group once one of them failed in a way that retrying
     * cannot resolve, so that the consumer group does not run partially, which is the hardest state to notice.
     */
    private synchronized void stopAfterFailure(ConsumerGroup<?> failed, Throwable error) {
        if (consumerGroup != failed) {
            // This group was stopped already, for example by a shutdown.
            return;
        }
        failure = error;
        logger.error("A consumer of consumer group [{}] failed in a way that retrying cannot resolve. All consumers of "
                             + "the source stop.", configuration.groupId());
        stopMembers();
    }

    private void stopMembers() {
        ConsumerGroup<?> current = consumerGroup;
        consumerGroup = null;
        if (current != null) {
            stopped = CompletableFuture.allOf(stopped, current.stop());
        }
    }

    @Override
    public void describeTo(ComponentDescriptor descriptor) {
        descriptor.describeProperty("subscription", configuration.subscription());
        descriptor.describeProperty("groupId", configuration.groupId());
        descriptor.describeProperty("codec", configuration.codec());
        descriptor.describeProperty("consumerCount", configuration.consumerCount());
        descriptor.describeProperty("maxBatchSize", configuration.maxBatchSize());
        descriptor.describeProperty("failedRecordPolicy", configuration.failedRecordPolicy());
        descriptor.describeProperty("retryInitialBackoff", configuration.retryInitialBackoff());
        descriptor.describeProperty("retryMaxBackoff", configuration.retryMaxBackoff());
        descriptor.describeProperty("undecodableRecordPolicy", configuration.undecodableRecordPolicy());
        descriptor.describeProperty("retentionGapPolicy", configuration.retentionGapPolicy());
        descriptor.describeProperty("initialPosition", configuration.initialPosition());
        descriptor.describeProperty("pollTimeout", configuration.pollTimeout());
        descriptor.describeProperty("revocationTimeout", configuration.revocationTimeout());
        Executor executor = configuration.executor();
        if (executor != null) {
            descriptor.describeProperty("executor", executor);
        }
        descriptor.describeProperty("threadFactory", configuration.threadFactory());
    }
}
