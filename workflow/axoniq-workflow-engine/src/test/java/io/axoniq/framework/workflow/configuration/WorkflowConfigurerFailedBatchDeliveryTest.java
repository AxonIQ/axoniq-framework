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
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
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
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingLifecycle;
import org.axonframework.messaging.core.unitofwork.UnitOfWork;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkConfiguration;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.EventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.modelling.repository.Repository;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.awaitility.Awaitility.await;

/**
 * Tests, on a real configuration with an in-memory event store, that a workflow still receives an event whose batch
 * failed before the engine handled it, for example because the transaction of the batch could not start. The event
 * processor releases the segment after such a batch, and the next claim has to deliver the event again.
 *
 * @author Stefan Dragisic
 */
class WorkflowConfigurerFailedBatchDeliveryTest {

    private static final String MODULE = "failed-batch";
    private static final String WAIT_STEP = "awaitPaid";
    /**
     * Runs after the event processor added the resources of a batch to its unit of work, and before the handlers run.
     */
    private static final ProcessingLifecycle.Phase BEFORE_HANDLING = () -> -1;

    private final AtomicBoolean failNextBatch = new AtomicBoolean();
    private @Nullable AxonConfiguration node;

    @AfterEach
    void tearDown() {
        if (node != null) {
            node.shutdown();
        }
    }

    @Test
    void aWaitingWorkflowReceivesAnEventWhoseBatchFailedBeforeTheEngineHandledIt() {
        // given
        var started = startNode();
        var workflowId = publish(started, "start");
        awaitWaiting(started, workflowId);

        // when
        failNextBatch.set(true);
        publish(started, "paid");
        awaitBatchFailed();

        // then
        await().atMost(20, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(started, workflowId).workflowStatus() == WorkflowStatus.COMPLETED);
    }

    @Test
    void aWorkflowStartsOnAnEventWhoseBatchFailedBeforeTheEngineHandledIt() {
        // given
        var started = startNode();

        // when: the first batch of the segment fails, so the engine handled no event since the claim
        failNextBatch.set(true);
        var workflowId = publish(started, "start");
        awaitBatchFailed();

        // then
        awaitWaiting(started, workflowId);
    }

    private AxonConfiguration startNode() {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d
                                           .declarative(c -> WorkflowConfigurerFailedBatchDeliveryTest::body)
                                           .workflowName(MODULE)
                                           .on(c -> EventConditions.fromQualifiedName(new QualifiedName("start")))
                                           .notCustomized()
                                   )
                                   .processorConfiguration(pc -> pc.initialSegmentCount(1)
                                                                   .tokenClaimInterval(500)
                                                                   .unitOfWorkFactory(new FailingBatchUnitOfWorkFactory(
                                                                           pc.unitOfWorkFactory()
                                                                   )))
                                   .contextFactory(c -> TestContext::new);
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> new InMemoryEventStorageEngine())
                .registerComponent(TokenStore.class, cfg -> new InMemoryTokenStore())
                .registerModule(module));
        var configuration = configurer.build();
        node = configuration;
        configuration.start();
        // The processor starts at the head of the stream, so it has to hold its segment before the first event.
        await().atMost(10, TimeUnit.SECONDS)
               .until(() -> !processorOf(configuration).processingStatus().isEmpty());
        return configuration;
    }

    private static void body(TestContext ctx) {
        ctx.awaitEvent(new WaitForStepDefinition(
                new PrimitiveMetadata(WAIT_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                EventConditions.fromQualifiedName(
                        new QualifiedName("paid"),
                        Associations.associate(
                                payloadProperty("orderId"), "=", String.valueOf(ctx.workflowPayload().get("orderId"))
                        )
                ),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5))
        ));
    }

    private static String publish(AxonConfiguration node, String name) {
        var event = new GenericEventMessage(new MessageType(name), Map.of("orderId", "order-1"));
        node.getComponent(UnitOfWorkFactory.class)
            .create("publish-" + name)
            .executeWithResult(ctx -> node.getComponent(EventStore.class).publish(ctx, event)
                                          .thenApply(ignored -> event))
            .orTimeout(5, TimeUnit.SECONDS)
            .join();
        return event.identifier();
    }

    private void awaitBatchFailed() {
        await().atMost(10, TimeUnit.SECONDS).untilFalse(failNextBatch);
    }

    private static void awaitWaiting(AxonConfiguration node, String workflowId) {
        await().atMost(20, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(node, workflowId).containsStep(WAIT_STEP)
                       && durableState(node, workflowId).getStep(WAIT_STEP).status() == StepStatus.STARTED);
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
                                                   .map(WorkflowConfigurerFailedBatchDeliveryTest::findProcessor)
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

    /**
     * Fails the next unit of work that carries a batch of events, once {@link #failNextBatch} is set, before the
     * handlers of that batch run.
     */
    private final class FailingBatchUnitOfWorkFactory implements UnitOfWorkFactory {

        private final UnitOfWorkFactory delegate;

        private FailingBatchUnitOfWorkFactory(UnitOfWorkFactory delegate) {
            this.delegate = delegate;
        }

        @Override
        public UnitOfWork create(String identifier,
                                 Function<UnitOfWorkConfiguration, UnitOfWorkConfiguration> customization) {
            var unitOfWork = delegate.create(identifier, customization);
            unitOfWork.runOn(BEFORE_HANDLING, ctx -> {
                if (ctx.containsResource(TrackingToken.BATCH_END_RESOURCE_KEY)
                        && failNextBatch.compareAndSet(true, false)) {
                    throw new IllegalStateException("The transaction of this batch could not start");
                }
            });
            return unitOfWork;
        }
    }
}
