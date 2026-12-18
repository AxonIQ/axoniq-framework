/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.configuration.AbstractEventSourcedEntityRepositoryTestBase.TestContext;
import io.axoniq.framework.workflow.dsl.api.EventCondition;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.PublishStepDefinition;
import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.runtime.association.Associations;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.EventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.modelling.repository.Repository;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static io.axoniq.framework.workflow.runtime.association.MetadataPropertyValueRetriever.metadataProperty;
import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.awaitility.Awaitility.await;

/**
 * Tests, on a real configuration with an in-memory event store, that a waiting workflow receives every event its wait
 * accepts: each kind of association, an event published by another workflow, and waits that move between nodes.
 *
 * @author Mateusz Nowak
 */
class WorkflowConfigurerWaitDeliveryTest {

    private static final String MODULE = "wait-delivery";
    private static final String WAIT_STEP = "awaitPaid";
    private static final QualifiedName PAID = new QualifiedName("paid");
    private static final int SEGMENT_COUNT = 4;

    private final InMemoryTokenStore tokenStore = new InMemoryTokenStore();
    private final InMemoryEventStorageEngine storageEngine = new InMemoryEventStorageEngine();
    private final List<AxonConfiguration> nodes = new ArrayList<>();

    @AfterEach
    void tearDown() {
        nodes.forEach(AxonConfiguration::shutdown);
    }

    /**
     * Waits for {@code paid}, matched in the way the start event's {@code mode} names, or publishes {@code paid} for
     * its order when the mode is {@code payer}.
     */
    private static void body(TestContext ctx) {
        var payload = ctx.workflowPayload();
        var orderId = String.valueOf(payload.get("orderId"));
        var mode = String.valueOf(payload.getOrDefault("mode", "payload"));
        if ("payer".equals(mode)) {
            ctx.awaitPublish(new PublishStepDefinition(
                    "publishPaid", new GenericEventMessage(new MessageType("paid"), Map.of("orderId", orderId))
            ));
            return;
        }
        EventCondition condition = switch (mode) {
            case "metadata" -> EventConditions.fromQualifiedName(
                    PAID, Associations.associate(metadataProperty("orderId"), "=", orderId)
            );
            case "both" -> EventConditions.fromQualifiedName(
                    PAID, Associations.associate(payloadProperty("orderId"), "=", orderId)
                                      .and(metadataProperty("channel"), "=", "web")
            );
            case "name" -> EventConditions.fromQualifiedName(PAID);
            default -> EventConditions.fromQualifiedName(
                    PAID, Associations.associate(payloadProperty("orderId"), "=", orderId)
            );
        };
        ctx.awaitEvent(new WaitForStepDefinition(
                new PrimitiveMetadata(WAIT_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                condition,
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5))
        ));
    }

    @Nested
    class AssociationKinds {

        @Test
        void aMetadataAssociationWakesTheWorkflow() {
            // given
            var node = startNode();
            var workflowId = startWaiting(node, "order-1", "metadata");

            // when
            publish(node, "paid", Map.of("other", "x"), Map.of("orderId", "order-1"));

            // then
            awaitCompleted(node, workflowId);
        }

        @Test
        void aPayloadAndAMetadataAssociationTogetherWakeTheWorkflow() {
            // given
            var node = startNode();
            var workflowId = startWaiting(node, "order-1", "both");

            // when
            publish(node, "paid", Map.of("orderId", "order-1"), Map.of("channel", "web"));

            // then
            awaitCompleted(node, workflowId);
        }

        @Test
        void aWaitWithoutAssociationsWakesOnTheEventNameAlone() {
            // given
            var node = startNode();
            var workflowId = startWaiting(node, "order-1", "name");

            // when
            publish(node, "paid", Map.of("orderId", "something-else"), Map.of());

            // then
            awaitCompleted(node, workflowId);
        }
    }

    @Test
    void waitsSurviveMovingBetweenTwoNodes() {
        // given
        var first = startNode();
        var second = startNode();

        // each round, either node may claim each released segment, so a few rounds cover both directions
        for (int round = 0; round < 5; round++) {
            var orderId = "order-" + round;
            var workflowId = startWaiting(first, orderId, "payload");

            // when: both nodes release every segment while the awaited event is appended
            var releases = new ArrayList<CompletableFuture<Void>>();
            for (var node : List.of(first, second)) {
                var processor = processorOf(node);
                processor.processingStatus().keySet().forEach(
                        segment -> releases.add(processor.releaseSegment(segment, 200, TimeUnit.MILLISECONDS))
                );
            }
            publish(first, "paid", Map.of("orderId", orderId), Map.of());
            releases.forEach(release -> release.orTimeout(10, TimeUnit.SECONDS).join());

            // then
            awaitCompleted(first, workflowId);
        }
    }

    @Test
    void anEventPublishedByAnotherWorkflowWakesTheWaitingWorkflow() {
        // given
        var node = startNode();
        var waiter = startWaiting(node, "order-1", "payload");

        // when
        var payer = publish(node, "start", Map.of("orderId", "order-1", "mode", "payer"), Map.of());

        // then
        awaitCompleted(node, payer);
        awaitCompleted(node, waiter);
    }

    private AxonConfiguration startNode() {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d
                                           .declarative(c -> WorkflowConfigurerWaitDeliveryTest::body)
                                           .workflowName(MODULE)
                                           .on(c -> EventConditions.fromQualifiedName(new QualifiedName("start")))
                                           .notCustomized()
                                   )
                                   .processorConfiguration(pc -> pc.initialSegmentCount(SEGMENT_COUNT)
                                                                   .claimExtensionThreshold(1000))
                                   .contextFactory(c -> TestContext::new);
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> storageEngine)
                .registerComponent(TokenStore.class, cfg -> tokenStore)
                .registerModule(module));
        var configuration = configurer.build();
        nodes.add(configuration);
        configuration.start();
        return configuration;
    }

    private String startWaiting(AxonConfiguration node, String orderId, String mode) {
        var workflowId = publish(node, "start", Map.of("orderId", orderId, "mode", mode), Map.of());
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(node, workflowId).containsStep(WAIT_STEP)
                       && durableState(node, workflowId).getStep(WAIT_STEP).status() == StepStatus.STARTED);
        return workflowId;
    }

    private static String publish(AxonConfiguration node, String name, Object payload, Map<String, String> metadata) {
        var event = new GenericEventMessage(new MessageType(name), payload, Metadata.from(metadata));
        node.getComponent(UnitOfWorkFactory.class)
            .create("publish-" + name)
            .executeWithResult(ctx -> node.getComponent(EventStore.class).publish(ctx, event)
                                          .thenApply(ignored -> event))
            .orTimeout(5, TimeUnit.SECONDS)
            .join();
        return event.identifier();
    }

    private static void awaitCompleted(AxonConfiguration node, String workflowId) {
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(node, workflowId).workflowStatus() == WorkflowStatus.COMPLETED);
    }

    private static PooledStreamingEventProcessor processorOf(Configuration configuration) {
        return findProcessor(configuration).orElseThrow();
    }

    private static Optional<PooledStreamingEventProcessor> findProcessor(Configuration configuration) {
        return configuration.getComponents(EventProcessor.class)
                            .values()
                            .stream()
                            .filter(processor -> processor instanceof PooledStreamingEventProcessor)
                            .map(PooledStreamingEventProcessor.class::cast)
                            .filter(processor -> MODULE.equals(processor.name()))
                            .findFirst()
                            .or(() -> configuration.getModuleConfigurations()
                                                   .stream()
                                                   .map(WorkflowConfigurerWaitDeliveryTest::findProcessor)
                                                   .flatMap(Optional::stream)
                                                   .findFirst());
    }

    @SuppressWarnings("unchecked")
    private static EventSourcedWorkflowState durableState(AxonConfiguration node, String workflowId) {
        var repository = (Repository<String, EventSourcedWorkflowState>) node
                .getComponents(Repository.class)
                .values()
                .stream()
                .filter(candidate -> candidate.entityType().equals(EventSourcedWorkflowState.class))
                .findFirst()
                .orElseThrow();
        return node.getComponent(UnitOfWorkFactory.class)
                   .create("read-" + workflowId)
                   .executeWithResult(ctx -> repository.loadOrCreate(workflowId, ctx)
                                                       .thenApply(managed -> managed.entity()))
                   .orTimeout(5, TimeUnit.SECONDS)
                   .join();
    }
}
