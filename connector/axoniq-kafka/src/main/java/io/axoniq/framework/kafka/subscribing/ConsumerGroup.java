/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import io.axoniq.framework.kafka.codec.KafkaEventCodec;
import io.axoniq.framework.kafka.common.ConsumerSettings;
import io.axoniq.framework.kafka.common.KafkaClientFactory;
import io.axoniq.license.entitlement.EntitlementManager;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;

/**
 * The members of a consumer group that one application instance runs for one subscription of a
 * {@link KafkaSubscribableEventSource}, with the executor that processes their records.
 * <p>
 * The group creates the {@link KafkaSubscribableEventSourceConfiguration#consumerCount(int) configured number} of
 * {@link ConsumerGroupMember members} when it {@link #start(BiFunction) starts}, and asks all of them to stop at once
 * when it {@link #stop() stops}. When the application provides no executor, the group creates one of its own, and
 * shuts it down once its members have stopped; an executor the application provides is not shut down.
 *
 * @param <V> the type of record value
 * @author Allard Buijze
 * @since 5.5.0
 */
final class ConsumerGroup<V> {

    private static final Logger logger = LoggerFactory.getLogger(ConsumerGroup.class);

    private final List<ConsumerGroupMember<V>> members = new ArrayList<>();
    private final CompletableFuture<Void> failure = new CompletableFuture<>();
    private final KafkaClientFactory clientFactory;
    private final KafkaSubscribableEventSourceConfiguration configuration;
    private final KafkaEventCodec<V> codec;
    private final UnitOfWorkFactory unitOfWorkFactory;
    private final EntitlementManager entitlementManager;
    private final Executor executor;
    // The executor the group creates itself when the application provides none; the group shuts it down.
    private final @Nullable ExecutorService ownedExecutor;

    /**
     * Constructs a group whose members consume as the given {@code configuration} describes. Creates, when the
     * application provides none, the executor that processes the records. Members are created and started by
     * {@link #start(BiFunction)}.
     *
     * @param clientFactory      the factory creating the consumers of the members
     * @param configuration      the settings of the source the group consumes for
     * @param codec              the codec that decodes records into events
     * @param unitOfWorkFactory  the factory of the units of work events are processed in
     * @param entitlementManager the entitlement manager consumed events are claimed against
     */
    ConsumerGroup(KafkaClientFactory clientFactory,
                  KafkaSubscribableEventSourceConfiguration configuration,
                  KafkaEventCodec<V> codec,
                  UnitOfWorkFactory unitOfWorkFactory,
                  EntitlementManager entitlementManager) {
        this.clientFactory = clientFactory;
        this.configuration = configuration;
        this.codec = codec;
        this.unitOfWorkFactory = unitOfWorkFactory;
        this.entitlementManager = entitlementManager;
        Executor configured = configuration.executor();
        this.ownedExecutor = configured == null ? Executors.newVirtualThreadPerTaskExecutor() : null;
        this.executor = configured == null ? ownedExecutor : configured;
    }

    /**
     * Creates the configured number of members, which hand the events they consume to the given
     * {@code subscriber}, and starts them once all are created. When this fails, the caller {@link #stop() stops}
     * this group, which stops the members started so far.
     *
     * @param subscriber the subscriber that processes the consumed events
     */
    void start(BiFunction<List<? extends EventMessage>, @Nullable ProcessingContext, CompletableFuture<?>> subscriber) {
        Map<String, Object> properties = ConsumerSettings.forSubscribing(configuration.consumerProperties(),
                                                                         configuration.groupId());
        for (int i = 0; i < configuration.consumerCount(); i++) {
            Map<String, Object> memberProperties = memberProperties(properties, i);
            // Every consumer the member creates, also after a failure, keeps the member's client identifier.
            KafkaClientFactory memberClientFactory = clientFactory.forClient(String.valueOf(i));
            ConsumerGroupMember<V> member = new ConsumerGroupMember<>(
                    () -> memberClientFactory.createConsumer(memberProperties,
                                                             new StringDeserializer(),
                                                             codec.valueSerde().deserializer()),
                    configuration,
                    codec,
                    subscriber,
                    unitOfWorkFactory,
                    executor,
                    entitlementManager
            );
            member.failure().whenComplete((result, exception) -> {
                if (exception != null) {
                    failure.completeExceptionally(exception);
                }
            });
            members.add(member);
        }
        members.forEach(ConsumerGroupMember::start);
    }

    /**
     * Returns a future that completes exceptionally once a member failed in a way that retrying cannot resolve, with
     * the failure of the first member that did.
     *
     * @return a future that completes exceptionally with the first failure of a member that retrying cannot resolve
     */
    CompletableFuture<Void> failure() {
        return failure;
    }

    /**
     * Returns the consumer settings of the member with the given {@code index}. Static membership requires a group
     * instance identifier of its own for every consumer, so a configured {@code group.instance.id} is suffixed with the
     * member's index when the source runs several consumers.
     */
    private Map<String, Object> memberProperties(Map<String, Object> properties, int index) {
        Object instanceId = properties.get(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG);
        if (instanceId == null || configuration.consumerCount() == 1) {
            return properties;
        }
        Map<String, Object> memberProperties = new HashMap<>(properties);
        memberProperties.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, instanceId + "-" + index);
        return memberProperties;
    }

    /**
     * Returns the partitions the members own but do not progress on, ordered by topic and partition.
     *
     * @return the partitions the members own but do not progress on
     */
    List<StoppedPartition> stoppedPartitions() {
        return members.stream()
                      .flatMap(member -> member.stoppedPartitions().stream())
                      .sorted(Comparator.comparing((StoppedPartition stopped) -> stopped.partition().topic())
                                        .thenComparingInt(stopped -> stopped.partition().partition()))
                      .toList();
    }

    /**
     * Asks all members to stop at once, and returns a future that completes when they have stopped, or have been
     * given up on after their stop timeout. The executor the group created is shut down afterwards.
     *
     * @return a future that completes when the members have stopped, or have been given up on
     */
    CompletableFuture<Void> stop() {
        Duration timeout = ConsumerGroupMember.stopTimeout(configuration.revocationTimeout());
        CompletableFuture<?>[] stopped = members.stream()
                                                .map(ConsumerGroupMember::shutdown)
                                                .toArray(CompletableFuture<?>[]::new);
        return CompletableFuture.allOf(stopped)
                                .orTimeout(timeout.toMillis(), TimeUnit.MILLISECONDS)
                                .handle((result, exception) -> {
                                    if (exception != null) {
                                        logger.warn("Consumers of consumer group [{}] did not stop within {}.",
                                                    configuration.groupId(), timeout);
                                    }
                                    if (ownedExecutor != null) {
                                        ownedExecutor.shutdown();
                                    }
                                    return null;
                                });
    }
}
