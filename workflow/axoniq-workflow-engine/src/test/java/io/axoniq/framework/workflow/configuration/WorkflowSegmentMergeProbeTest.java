/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.configuration.AbstractEventSourcedEntityRepositoryTestBase.TestContext;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.EventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.MergedTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.junit.jupiter.api.*;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Probe for PR 896: do the workflows of a segment still start after it was merged from 2 segments at different
 * positions? The processor then hands over merged tokens until the half that is behind has caught up.
 */
class WorkflowSegmentMergeProbeTest {

    private static final String MODULE = "merge-probe";
    private static final TrackingToken HALVES_10_EVENTS_APART =
            new MergedTrackingToken(new GlobalSequenceTrackingToken(-1), new GlobalSequenceTrackingToken(9));

    private final InMemoryTokenStore tokenStore = new InMemoryTokenStore();
    private final Set<String> started = ConcurrentHashMap.newKeySet();
    private AxonConfiguration node;

    @AfterEach
    void tearDown() {
        node.shutdown();
    }

    /**
     * What a node finds in the token store after its segments were merged while one was behind.
     */
    @RepeatedTest(3)
    void workflowsStartOnASegmentWithAStoredMergedToken() {
        // given
        UnitOfWorkTestUtils.SIMPLE_FACTORY
                .create()
                .executeWithResult(ctx -> tokenStore.initializeTokenSegments(MODULE, 1, HALVES_10_EVENTS_APART, ctx))
                .join();
        node = build(1);
        publishStarts(20);

        // when
        node.start();

        // then: events 10 to 19 are new for both halves, so at least those workflows start
        awaitStarted(IntStream.range(10, 20));
    }

    /**
     * An operator merges the segments while the processor works through 300 new workflows.
     */
    @RepeatedTest(3)
    void workflowsStartWhenTheSegmentsAreMergedUnderLoad() {
        // given
        node = build(2);
        node.start();
        var processor = processorIn(node);
        await().atMost(10, TimeUnit.SECONDS).until(() -> processor.processingStatus().size() == 2);
        publishStarts(300);

        // when
        assertThat(processor.mergeSegment(0).orTimeout(40, TimeUnit.SECONDS).join()).isTrue();

        // then
        awaitStarted(IntStream.range(0, 300));
    }

    private AxonConfiguration build(int segments) {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d
                                           .declarative(c -> ctx -> started.add(
                                                   String.valueOf(ctx.workflowPayload().get("orderId"))))
                                           .workflowName(MODULE)
                                           .on(c -> EventConditions.fromQualifiedName(new QualifiedName("start")))
                                           .notCustomized())
                                   .processorConfiguration(pc -> pc.initialSegmentCount(segments)
                                                                   .tokenClaimInterval(500))
                                   .contextFactory(c -> TestContext::new);
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> new InMemoryEventStorageEngine())
                .registerComponent(TokenStore.class, cfg -> tokenStore)
                .registerModule(module));
        return configurer.build();
    }

    private void publishStarts(int count) {
        for (int i = 0; i < count; i++) {
            var event = new GenericEventMessage(new MessageType("start"), Map.of("orderId", "order-" + i));
            node.getComponent(UnitOfWorkFactory.class)
                .create("publish-" + i)
                .executeWithResult(ctx -> node.getComponent(EventStore.class).publish(ctx, event))
                .orTimeout(5, TimeUnit.SECONDS)
                .join();
        }
    }

    private void awaitStarted(IntStream orders) {
        var expected = orders.mapToObj(i -> "order-" + i).toList();
        await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
            var missing = expected.stream().filter(order -> !started.contains(order)).toList();
            assertThat(missing).as("%d of %d workflows never started", missing.size(), expected.size()).isEmpty();
        });
    }

    private static PooledStreamingEventProcessor processorIn(Configuration configuration) {
        return processorsIn(configuration).findFirst().orElseThrow();
    }

    private static Stream<PooledStreamingEventProcessor> processorsIn(Configuration configuration) {
        return Stream.concat(
                configuration.getComponents(EventProcessor.class).values().stream()
                             .filter(PooledStreamingEventProcessor.class::isInstance)
                             .map(PooledStreamingEventProcessor.class::cast),
                configuration.getModuleConfigurations().stream()
                             .flatMap(WorkflowSegmentMergeProbeTest::processorsIn)
        );
    }
}
