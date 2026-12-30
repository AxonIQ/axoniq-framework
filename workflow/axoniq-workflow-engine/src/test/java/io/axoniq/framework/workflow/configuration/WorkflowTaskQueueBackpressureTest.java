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
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.WorkflowCancellationService;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationAccess;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.EventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.modelling.repository.Repository;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BiPredicate;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Tests, on a real configuration with an in-memory event store, that the event processor hands a workflow no further
 * events while as many tasks wait for that workflow as its task queue capacity allows.
 *
 * @author Stefan Dragisic
 */
class WorkflowTaskQueueBackpressureTest {

    private static final String MODULE = "task-queue-backpressure";
    private static final String WAIT_STEP = "awaitLastTick";
    private static final int TASK_QUEUE_CAPACITY = 5;
    private static final int BATCH_SIZE = 100;
    private static final int TICKS = 50;

    private final CountDownLatch workflowIsBusy = new CountDownLatch(1);
    private final CountDownLatch workflowMayContinue = new CountDownLatch(1);
    private final EventStorageEngine storageEngine = new InMemoryEventStorageEngine();
    private final AtomicInteger claimExtensions = new AtomicInteger();
    private final TokenStore tokenStore = new InMemoryTokenStore() {
        @Override
        public CompletableFuture<Void> extendClaim(String processorName,
                                                   int segmentId,
                                                   ProcessingContext context) {
            if (MODULE.equals(processorName)) {
                claimExtensions.incrementAndGet();
            }
            return super.extendClaim(processorName, segmentId, context);
        }
    };
    // Whether the workflow ends as soon as it is no longer busy, instead of waiting for the last tick.
    private volatile boolean endsWhenNoLongerBusy;
    private AxonConfiguration node;

    @AfterEach
    void tearDown() {
        workflowMayContinue.countDown();
        if (node != null) {
            node.shutdown();
        }
    }

    @Test
    void theProcessorIsHeldBackWhileTheTaskQueueIsFullAndContinuesOnceTheWorkflowCatchesUp() {
        // given - a busy workflow, so the tasks of its ticks wait in its queue
        node = startNode();
        var workflowId = startBusyWorkflow();
        long positionBeforeTheTicks = await().atMost(10, TimeUnit.SECONDS)
                                             .until(this::currentPosition, position -> position.isPresent())
                                             .orElseThrow();

        // when - far more ticks arrive than the task queue has room for
        publish("tick", TICKS);
        publish("tick", Map.of("last", "true"));

        // then - the processor stops at the tick that filled the queue, without failing the segment
        await().during(Duration.ofSeconds(1))
               .atMost(Duration.ofSeconds(5))
               .untilAsserted(() -> {
                   var status = processor().processingStatus().get(0);
                   assertThat(status).isNotNull();
                   assertThat(status.isErrorState()).isFalse();
                   assertThat(status.getCurrentPosition().orElseThrow())
                           .isLessThanOrEqualTo(positionBeforeTheTicks + 2 * TASK_QUEUE_CAPACITY);
               });

        // and when - the workflow catches up
        workflowMayContinue.countDown();

        // then - the processor hands over the remaining ticks, and the last one completes the workflow
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(workflowId).workflowStatus() == WorkflowStatus.COMPLETED);
        assertThat(processor().processingStatus().get(0).isErrorState()).isFalse();
    }

    @Test
    void everyTickIsHandledWhenTheTaskQueueFillsUpAgainAndAgain() {
        // given - a workflow that handles its ticks at once
        workflowMayContinue.countDown();
        node = startNode();
        var workflowId = startBusyWorkflow();

        // when - 10 batches of ticks, each of which fills the task queue
        publish("tick", 10 * BATCH_SIZE);
        publish("tick", Map.of("last", "true"));

        // then
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(workflowId).workflowStatus() == WorkflowStatus.COMPLETED);
    }

    @Test
    void theClaimOfTheSegmentIsExtendedWhileAnEventWaits() {
        // given
        node = startNode();
        startBusyWorkflow();
        publish("tick", TICKS);
        await().during(Duration.ofMillis(500)).atMost(5, TimeUnit.SECONDS).until(this::anEventWaits);

        // when / then
        int before = claimExtensions.get();
        await().atMost(5, TimeUnit.SECONDS).until(() -> claimExtensions.get() > before + 1);
        assertThat(anEventWaits()).isTrue();
    }

    @Test
    void aWorkflowIsCancelledWhileAnEventWaitsForIt() {
        // given
        node = startNode();
        var workflowId = startBusyWorkflow();
        publish("tick", TICKS);
        await().during(Duration.ofMillis(500)).atMost(5, TimeUnit.SECONDS).until(this::anEventWaits);

        // when
        find(node, WorkflowCancellationService.class).orElseThrow()
                                                     .requestWorkflowCancellation(workflowId, null)
                                                     .orTimeout(10, TimeUnit.SECONDS)
                                                     .join();

        // then
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(workflowId).workflowStatus() == WorkflowStatus.CANCELLED);
        await().atMost(10, TimeUnit.SECONDS).until(() -> !anEventWaits());
    }

    @Test
    void theProcessorContinuesWhenTheWorkflowEndsWhileAnEventWaitsForIt() {
        // given
        endsWhenNoLongerBusy = true;
        node = startNode();
        var workflowId = startBusyWorkflow();
        publish("tick", TICKS);
        await().during(Duration.ofMillis(500)).atMost(5, TimeUnit.SECONDS).until(this::anEventWaits);

        // when
        workflowMayContinue.countDown();

        // then
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(workflowId).workflowStatus() == WorkflowStatus.COMPLETED);
        await().atMost(10, TimeUnit.SECONDS).until(() -> !anEventWaits());
    }

    @Test
    void theSegmentIsReleasedWhenTheWorkflowDoesNotCatchUpInTime() {
        // given - a workflow that stays busy
        node = startNode();
        WorkflowEngineHibernationAccess.capacityTimeout(find(node, WorkflowEngine.class).orElseThrow(),
                                                        Duration.ofMillis(500));
        var workflowId = startBusyWorkflow();

        // when - its task queue fills up
        publish("tick", TICKS);
        publish("tick", Map.of("last", "true"));

        // then - the processor gives up on the event that waits
        await().atMost(10, TimeUnit.SECONDS).until(() -> {
            var status = processor().processingStatus().get(0);
            return status == null || status.isErrorState();
        });

        // and when - the workflow is no longer busy
        workflowMayContinue.countDown();

        // then - the next claim restores the workflow and hands it every tick again
        await().atMost(20, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(workflowId).workflowStatus() == WorkflowStatus.COMPLETED);
    }

    @Test
    void aNewWorkflowStartsAfterABatchWithMoreEventsForItThanItsTaskQueueCapacity() {
        // given - a node that stops, and a backlog whose first event takes long enough to get the others in 1 batch
        node = startNode();
        publish("unrelated", Map.of());
        await().atMost(10, TimeUnit.SECONDS).until(() -> currentPosition().isPresent());
        processor().shutdown().orTimeout(5, TimeUnit.SECONDS).join();
        publish("start", Map.of("slow", "true"));
        var workflowId = publish("start", Map.of());
        publish("tick", 2 * TASK_QUEUE_CAPACITY);
        node.shutdown();

        // when
        node = startNode();

        // then
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(workflowId).containsStep(WAIT_STEP));
    }

    @Test
    void aTaskQueueCapacityBelowOneIsRejected() {
        // given
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d
                                           .declarative(c -> this::body)
                                           .workflowName(MODULE)
                                           .on(c -> EventConditions.fromQualifiedName(new QualifiedName("start")))
                                           .notCustomized());

        // when / then
        assertThatThrownBy(() -> module.taskQueueCapacity(0)).isInstanceOf(AxonConfigurationException.class);
    }

    /**
     * Waits for the tick marked as the last one, and first stays busy in code of its own until the test lets it
     * continue. Meanwhile it takes no task from its queue. Then it starts one more step, or ends at once.
     */
    private void body(TestContext ctx) {
        var lastTick = ctx.waitForEvent(new WaitForStepDefinition(
                new PrimitiveMetadata(WAIT_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                condition("tick", event -> event.metadata().containsKey("last")),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5))
        ));
        workflowIsBusy.countDown();
        try {
            workflowMayContinue.await();
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
        if (endsWhenNoLongerBusy) {
            return;
        }
        ctx.waitForEvent(new WaitForStepDefinition(
                new PrimitiveMetadata("oneMoreStep", DefaultEventNameCustomizer.Builder.defaults()),
                EventConditions.never(),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5))
        ));
        lastTick.await();
    }

    private String startBusyWorkflow() {
        var workflowId = publish("start", Map.of());
        await().atMost(10, TimeUnit.SECONDS).until(() -> workflowIsBusy.getCount() == 0);
        return workflowId;
    }

    /**
     * Starts a workflow on every start event, except on a slow one, which only keeps the processor busy for a while.
     */
    private static EventCondition startCondition() {
        return condition("start", event -> {
            if (!event.metadata().containsKey("slow")) {
                return true;
            }
            LockSupport.parkNanos(Duration.ofSeconds(1).toNanos());
            return false;
        });
    }

    private static EventCondition condition(String eventName, Predicate<EventMessage> predicate) {
        return new EventCondition() {
            @Override
            public BiPredicate<EventMessage, ProcessingContext> predicate() {
                return (event, context) -> predicate.test(event);
            }

            @Override
            public QualifiedName qualifiedName() {
                return new QualifiedName(eventName);
            }
        };
    }

    private AxonConfiguration startNode() {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d
                                           .declarative(c -> this::body)
                                           .workflowName(MODULE)
                                           .on(c -> startCondition())
                                           .notCustomized()
                                   )
                                   .taskQueueCapacity(TASK_QUEUE_CAPACITY)
                                   .processorConfiguration(pc -> pc.initialSegmentCount(1)
                                                                   .batchSize(BATCH_SIZE)
                                                                   .tokenClaimInterval(500)
                                                                   .claimExtensionThreshold(200))
                                   .contextFactory(c -> TestContext::new);
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> storageEngine)
                .registerComponent(TokenStore.class, cfg -> tokenStore)
                .registerModule(module));
        var configuration = configurer.build();
        configuration.start();
        return configuration;
    }

    private void publish(String name, int count) {
        for (int i = 0; i < count; i++) {
            publish(name, Map.of());
        }
    }

    private String publish(String name, Map<String, String> metadata) {
        var event = new GenericEventMessage(new MessageType(name), Map.of("id", "1"), Metadata.from(metadata));
        node.getComponent(UnitOfWorkFactory.class)
            .create("publish-" + name)
            .executeWithResult(ctx -> node.getComponent(EventStore.class).publish(ctx, event)
                                          .thenApply(ignored -> event))
            .orTimeout(5, TimeUnit.SECONDS)
            .join();
        return event.identifier();
    }

    private OptionalLong currentPosition() {
        var status = processor().processingStatus().get(0);
        return status == null ? OptionalLong.empty() : status.getCurrentPosition();
    }

    /**
     * Whether the processor is behind the head of the event store.
     */
    private boolean anEventWaits() {
        long head = storageEngine.latestToken().orTimeout(5, TimeUnit.SECONDS).join().position().orElseThrow();
        return currentPosition().orElseThrow() < head;
    }

    private PooledStreamingEventProcessor processor() {
        return find(node, EventProcessor.class).map(PooledStreamingEventProcessor.class::cast).orElseThrow();
    }

    private static <T> Optional<T> find(Configuration configuration, Class<T> type) {
        return configuration.getComponents(type)
                            .values()
                            .stream()
                            .filter(component -> !(component instanceof EventProcessor processor)
                                    || MODULE.equals(processor.name()))
                            .findFirst()
                            .or(() -> configuration.getModuleConfigurations()
                                                   .stream()
                                                   .map(module -> find(module, type))
                                                   .flatMap(Optional::stream)
                                                   .findFirst());
    }

    @SuppressWarnings("unchecked")
    private EventSourcedWorkflowState durableState(String workflowId) {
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
