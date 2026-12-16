/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.dsl.api.EventCondition;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.ExecuteStepDefinition;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.dsl.api.retry.BackoffStrategy;
import io.axoniq.framework.workflow.dsl.api.retry.RetryPolicy;
import io.axoniq.framework.workflow.query.api.WorkflowStateQuery;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowConfiguration;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import io.axoniq.framework.workflow.runtime.api.manager.WorkflowManager;
import io.axoniq.framework.workflow.runtime.association.Associations;
import io.axoniq.framework.workflow.runtime.execution.AbstractWorkflowContext;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.PayloadPropertyWorkflowIdProvider;
import io.axoniq.framework.workflow.runtime.execution.WorkflowCancellationService;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.util.MetadataUtils;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.eventsourcing.eventstore.AppendCondition;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.TaggedEventMessage;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.EventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.messaging.eventstreaming.StreamingCondition;
import org.axonframework.modelling.repository.Repository;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.stream.IntStream;

import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * Tests, on a real configuration with an in-memory event store, that a workflow waiting only for an event or a deadline
 * leaves memory on a hibernation pass, and that the awaited event, its deadline, a cancellation or a segment claim
 * restores it from the event store.
 *
 * @author Stefan Dragisic
 */
class WorkflowHibernationBaseAndHeadReviewProbeTest {

    private static final String MODULE = "hibernation";
    private static final int SEGMENT_COUNT = 2;
    private static final String WAIT_STEP = "awaitPaid";
    private static final String SLEEP_STEP = "cooldown";
    private static final String EXECUTE_STEP = "charge";
    private static final String SHIP_STEP = "awaitShipped";

    private final InMemoryTokenStore tokenStore = new InMemoryTokenStore();
    // The owner of each claimed segment of the shared token store, so two configurations act as two nodes.
    private final Map<Integer, String> owners = new java.util.concurrent.ConcurrentHashMap<>();
    private final AtomicInteger claimReleases = new AtomicInteger();
    private final ControlledStorageEngine storageEngine =
            new ControlledStorageEngine(new InMemoryEventStorageEngine());
    private final List<AxonConfiguration> configurations = new ArrayList<>();
    // The hibernation interval of the next configuration, in milliseconds; 0 keeps the default.
    private long hibernationInterval;
    // The max claimed segments of the next configuration; 0 keeps the default.
    private int maxClaimedSegments;
    private boolean withoutHistory;
    private final CountDownLatch chargeDone = new CountDownLatch(1);
    private final AtomicInteger flakyChargeAttempts = new AtomicInteger();
    private final AtomicInteger compensations = new AtomicInteger();
    private final AtomicInteger bodyStarts = new AtomicInteger();

    @AfterEach
    void tearDown() {
        chargeDone.countDown();
        storageEngine.releaseHeldStart();
        configurations.forEach(AxonConfiguration::shutdown);
    }

    @Nested
    class BulkCancellation {

        @Test
        void stepCancellationOfAWorkflowOnAnotherNodeAnswersFalseWithHibernationOff() {
            // given: two nodes with one segment each, and a workflow waiting on the node that owns it
            maxClaimedSegments = 1;
            var nodeA = start(false, true);
            awaitClaimed(nodeA, 1);
            var nodeB = start(false, true);
            awaitClaimed(nodeB, 1);
            var workflowId = "order-1";
            publish(nodeA, "start", workflowId, "wait");
            awaitStepStarted(nodeA, workflowId, WAIT_STEP);
            var owner = inMemory(nodeA, workflowId) ? nodeA : nodeB;
            var other = owner == nodeA ? nodeB : nodeA;

            // when: the other node, which holds no execution of it, asks to cancel the step of every running workflow
            var answer = manager(other).findMany(WorkflowStateQuery.byWorkflowStatus(WorkflowStatus.STARTED))
                                       .requestStepCancellation(WAIT_STEP, null)
                                       .orTimeout(10, TimeUnit.SECONDS)
                                       .join();
            LockSupport.parkNanos(Duration.ofSeconds(1).toNanos());

            // then: nothing was cancelled, and the answer says so
            var stepStatus = durableState(nodeA, workflowId).getStep(WAIT_STEP).status();
            System.out.println("PROBE bulkStepCancellationOnOtherNode answer=" + answer + " stepStatus=" + stepStatus);
            assertThat(stepStatus).isEqualTo(StepStatus.STARTED);
            assertThat(answer).isFalse();
        }

        @Test
        void cancellationByIdOfAResidentWorkflowNeedsNoSourcingWithHibernationOff() {
            // given: a waiting workflow in memory, and an event store that can append and stream but not source
            var configuration = start(false);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            storageEngine.failSourcing(true);

            // when
            Throwable failure = null;
            try {
                manager(configuration).findMany(WorkflowStateQuery.byWorkflowId(workflowId))
                                      .requestWorkflowCancellation(null)
                                      .orTimeout(10, TimeUnit.SECONDS)
                                      .join();
            } catch (RuntimeException e) {
                failure = e;
            }
            storageEngine.failSourcing(false);

            // then
            System.out.println("PROBE cancellationWithoutSourcing failure=" + failure);
            assertThat(failure).as("cancellation of a resident workflow").isNull();
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.CANCELLED);
        }

        @Test
        void cancellationByStatusReachesAHibernatedWorkflowWithoutHistory() {
            // given: history disabled, and a waiting workflow that hibernated (in memory on a node without hibernation)
            withoutHistory = true;
            var hibernation = hibernationAvailable();
            var configuration = start(hibernation);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            if (hibernation) {
                awaitHibernatedViaReflection(configuration, workflowId);
            }

            // when
            manager(configuration).findMany(WorkflowStateQuery.byWorkflowStatus(WorkflowStatus.STARTED))
                                  .requestWorkflowCancellation(null)
                                  .orTimeout(10, TimeUnit.SECONDS)
                                  .join();

            // then
            try {
                awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.CANCELLED);
                System.out.println("PROBE cancellationByStatusWithoutHistory hibernation=" + hibernation
                                           + " status=CANCELLED");
            } catch (org.awaitility.core.ConditionTimeoutException e) {
                fail("hibernation=%s status=%s", hibernation,
                     durableState(configuration, workflowId).workflowStatus());
            }
        }

        private void awaitClaimed(AxonConfiguration configuration, int count) {
            await().atMost(10, TimeUnit.SECONDS)
                   .until(() -> engineProcessor(configuration).processingStatus().size() == count);
        }
    }

    @Nested
    class AwaitedEventWhileTheEventStoreCannotBeRead {

        @RepeatedTest(3)
        void completesTheWaitingWorkflowWhenOnlyTheWakeReadFails() {
            // given: a waiting workflow, hibernated where hibernation exists (head), in memory otherwise (base)
            var hibernation = hibernationAvailable();
            var configuration = start(hibernation);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            if (hibernation) {
                awaitHibernatedViaReflection(configuration, workflowId);
            }

            // when: only the next read fails, so the claim after a failed event reads normally
            storageEngine.failNextSourcing.set(true);
            publish(configuration, "paid", "order-1", "");

            // then
            try {
                awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
                System.out.println("PROBE awaitedEventOneFailedRead hibernation=" + hibernation
                                           + " status=COMPLETED failedSourcings=" + storageEngine.failedSourcings()
                                           + " claimReleases=" + claimReleases.get());
            } catch (org.awaitility.core.ConditionTimeoutException e) {
                fail("hibernation=%s status=%s failedSourcings=%s claimReleases=%s inMemory=%s", hibernation,
                     durableState(configuration, workflowId).workflowStatus(), storageEngine.failedSourcings(),
                     claimReleases.get(), inMemory(configuration, workflowId));
            }
        }

        @Test
        void completesTheWaitingWorkflow() {
            // given: a waiting workflow, hibernated where hibernation exists (head), in memory otherwise (base)
            var hibernation = hibernationAvailable();
            var configuration = start(hibernation);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            if (hibernation) {
                awaitHibernatedViaReflection(configuration, workflowId);
            }

            // when: the awaited event arrives while the event store can append and stream but not source, for a
            // moment
            storageEngine.failSourcing(true);
            publish(configuration, "paid", "order-1", "");
            LockSupport.parkNanos(Duration.ofSeconds(2).toNanos());
            storageEngine.failSourcing(false);

            // then
            try {
                awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
                System.out.println("PROBE awaitedEventWhileUnreadable hibernation=" + hibernation
                                           + " status=COMPLETED failedSourcings=" + storageEngine.failedSourcings());
            } catch (org.awaitility.core.ConditionTimeoutException e) {
                fail("hibernation=%s status=%s failedSourcings=%s paidStep=%s", hibernation,
                     durableState(configuration, workflowId).workflowStatus(), storageEngine.failedSourcings(),
                     durableState(configuration, workflowId).getStep(WAIT_STEP).status());
            }
        }
    }

    @Nested
    class DuplicateStartWithoutHibernation {

        @Test
        void isIgnoredWhileTheWorkflowIsInMemory() {
            // given: the workflow id is the order id, and the first start's workflow waits in memory
            var configuration = start(false, true);
            publish(configuration, "start", "order-1", "countWait");
            awaitStepStarted(configuration, "order-1", WAIT_STEP);

            // when: a second start event for the same order
            publish(configuration, "start", "order-1", "countWait");
            LockSupport.parkNanos(Duration.ofSeconds(1).toNanos());
            publish(configuration, "paid", "order-1", "");

            // then
            awaitWorkflowStatus(configuration, "order-1", WorkflowStatus.COMPLETED);
            var events = eventsOf("order-1");
            System.out.println("PROBE duplicateStartInMemory bodyStarts=" + bodyStarts.get() + " events=" + events);
            assertThat(bodyStarts.get()).isEqualTo(1);
        }

        @Test
        void isIgnoredWhileTheWorkflowRunsDurablyButIsNotInMemory() {
            // given: the waiting workflow is left out of memory by a claim that could not read the event store
            var configuration = start(false, true);
            publish(configuration, "start", "order-1", "countWait");
            awaitStepStarted(configuration, "order-1", WAIT_STEP);
            storageEngine.failSourcing(true);
            releaseAllSegments(configuration);
            await().atMost(10, TimeUnit.SECONDS)
                   .until(() -> engineProcessor(configuration).processingStatus().size() == SEGMENT_COUNT);
            LockSupport.parkNanos(Duration.ofSeconds(1).toNanos());
            storageEngine.failSourcing(false);
            var inMemoryAfterClaim = inMemory(configuration, "order-1");

            // when: a second start event for the same order, then the awaited event
            publish(configuration, "start", "order-1", "countWait");
            LockSupport.parkNanos(Duration.ofSeconds(2).toNanos());
            publish(configuration, "paid", "order-1", "");
            LockSupport.parkNanos(Duration.ofSeconds(3).toNanos());

            // then: the running workflow is not started a second time from an empty history
            var events = eventsOf("order-1");
            String status;
            try {
                status = String.valueOf(durableState(configuration, "order-1").workflowStatus());
            } catch (RuntimeException e) {
                status = "unreadable: " + e;
            }
            System.out.println("PROBE duplicateStartNotInMemory inMemoryAfterClaim=" + inMemoryAfterClaim
                                       + " bodyStarts=" + bodyStarts.get() + " status=" + status
                                       + " inMemoryNow=" + inMemory(configuration, "order-1") + " events=" + events);
            assertThat(bodyStarts.get()).as("status %s, events %s", status, events).isEqualTo(1);
        }

        /**
         * Returns the event names stored for the given workflow, in order.
         */
        private List<String> eventsOf(String workflowId) {
            var stream = storageEngine.stream(org.axonframework.messaging.eventstreaming.StreamingCondition.startingFrom(
                    storageEngine.firstToken().join()
            ));
            var names = new ArrayList<String>();
            var quietSince = System.nanoTime();
            while (System.nanoTime() - quietSince < Duration.ofMillis(500).toNanos()) {
                var next = stream.next();
                if (next.isPresent()) {
                    quietSince = System.nanoTime();
                    var event = next.get().message();
                    if (MetadataUtils.hasWorkflowId().test(event.metadata())
                            && workflowId.equals(MetadataUtils.getWorkflowId(event.metadata()))) {
                        names.add(event.type().name());
                    }
                } else {
                    LockSupport.parkNanos(Duration.ofMillis(10).toNanos());
                }
            }
            stream.close();
            return names;
        }
    }

    private static WorkflowManager manager(Configuration configuration) {
        return find(configuration, WorkflowManager.class).orElseThrow();
    }

    private static boolean hibernationAvailable() {
        try {
            Class.forName("io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationAccess");
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    private void awaitHibernatedViaReflection(AxonConfiguration configuration, String workflowId) {
        var engine = engine(configuration);
        await().atMost(5, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(50)).until(() -> {
            Class.forName("io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationAccess")
                 .getMethod("runIdleScan", WorkflowEngine.class)
                 .invoke(null, engine);
            return !inMemory(configuration, workflowId);
        });
    }

    /**
     * Runs the steps the start event asks for: a wait for the order's {@code paid} event or its next {@code start}
     * event, a sleep, an execute step that runs until the test lets it finish or that retries once, or a combinator of
     * them.
     */
    private void body(HibernationContext ctx) {
        var orderId = String.valueOf(ctx.workflowPayload().get("orderId"));
        switch (String.valueOf(ctx.workflowPayload().get("kind"))) {
            case "sleep" -> ctx.waitForEvent(sleep(Duration.ofSeconds(2))).await();
            case "countWait" -> {
                bodyStarts.incrementAndGet();
                ctx.awaitEvent(paidOrder(orderId));
            }
            case "sleepLong" -> ctx.waitForEvent(sleep(Duration.ofSeconds(8))).await();
            case "catchStepFailed" -> {
                try {
                    ctx.awaitEvent(paidOrder(orderId));
                } catch (io.axoniq.framework.workflow.dsl.api.StepFailedException e) {
                    compensations.incrementAndGet();
                    ctx.awaitExecute(compensate());
                }
            }
            case "retry" -> ctx.awaitExecute(flakyCharge());
            case "waitNextStart" -> ctx.awaitEvent(waitFor(WAIT_STEP,
                                                           EventConditions.fromQualifiedName(
                                                                   new QualifiedName("start"),
                                                                   Associations.associate(payloadProperty("orderId"),
                                                                                          "=",
                                                                                          orderId)
                                                           ),
                                                           Duration.ofMinutes(5)));
            case "allMatchWaitAndSleep" -> ctx.allMatch(result -> true,
                                                        ctx.waitForEvent(paidOrder(orderId)),
                                                        ctx.waitForEvent(sleep(Duration.ofMinutes(5))))
                                              .await();
            case "waitThenWait" -> {
                var paid = ctx.waitForEvent(paidOrder(orderId));
                var shipped = ctx.waitForEvent(waitFor(SHIP_STEP,
                                                       EventConditions.fromQualifiedName(
                                                               new QualifiedName("shipped"),
                                                               Associations.associate(payloadProperty("orderId"),
                                                                                      "=",
                                                                                      orderId)
                                                       ),
                                                       Duration.ofMinutes(5)));
                ctx.allMatch(result -> true, paid, shipped).await();
            }
            case "anyMatchWaitAndExecute" -> ctx.anyMatch(result -> true,
                                                          ctx.waitForEvent(paidOrder(orderId)),
                                                          ctx.execute(charge()))
                                                .await();
            default -> ctx.awaitEvent(paidOrder(orderId));
        }
    }

    private static WaitForStepDefinition paidOrder(String orderId) {
        return waitFor(WAIT_STEP,
                       EventConditions.fromQualifiedName(
                               new QualifiedName("paid"),
                               Associations.associate(payloadProperty("orderId"), "=", orderId)
                       ),
                       Duration.ofMinutes(5));
    }

    private static WaitForStepDefinition sleep(Duration duration) {
        return waitFor(SLEEP_STEP, EventConditions.never(), duration);
    }

    private ExecuteStepDefinition charge() {
        return new ExecuteStepDefinition(
                new PrimitiveMetadata(EXECUTE_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                Map.of(),
                (context, payload) -> {
                    try {
                        chargeDone.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    return Map.of();
                },
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(1)),
                RetryPolicy.maxRetries(0)
        );
    }

    private ExecuteStepDefinition compensate() {
        return new ExecuteStepDefinition(
                new PrimitiveMetadata("compensate", DefaultEventNameCustomizer.Builder.defaults()),
                Map.of(),
                (context, payload) -> Map.of(),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(1)),
                RetryPolicy.maxRetries(0)
        );
    }

    /**
     * An execute step whose first attempt fails, and which retries once after 2 seconds.
     */
    private ExecuteStepDefinition flakyCharge() {
        return new ExecuteStepDefinition(
                new PrimitiveMetadata(EXECUTE_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                Map.of(),
                (context, payload) -> {
                    if (flakyChargeAttempts.incrementAndGet() == 1) {
                        throw new IllegalStateException("The first charge attempt fails.");
                    }
                    return Map.of();
                },
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(1)),
                RetryPolicy.maxRetries(1).withBackoff(BackoffStrategy.fixed(Duration.ofSeconds(2)))
        );
    }

    private static WaitForStepDefinition waitFor(String stepName, EventCondition condition, Duration timeout) {
        return new WaitForStepDefinition(
                new PrimitiveMetadata(stepName, DefaultEventNameCustomizer.Builder.defaults()),
                condition,
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(timeout)
        );
    }

    private AxonConfiguration start(boolean hibernation) {
        return start(hibernation, false);
    }

    /**
     * Starts a configuration. The workflow id is the identifier of the start event, or its order id when
     * {@code idFromOrder} is set.
     */
    private AxonConfiguration start(boolean hibernation, boolean idFromOrder) {
        var module = WorkflowModule.configure(MODULE, HibernationContext.class)
                                   .definition(d -> {
                                       var definition = d.declarative(c -> this::body)
                                                         .workflowName(MODULE)
                                                         .on(c -> EventConditions.fromQualifiedName(
                                                                 new QualifiedName("start")
                                                         ));
                                       return idFromOrder
                                               ? definition.customized((c, wc) -> wc.workflowIdProvider(
                                                       new PayloadPropertyWorkflowIdProvider("orderId")))
                                               : definition.notCustomized();
                                   })
                                   // Claims a released segment again after half a second, instead of 5 seconds.
                                   .processorConfiguration(pc -> pc.initialSegmentCount(SEGMENT_COUNT)
                                                                   .tokenClaimInterval(500)
                                                                   .maxClaimedSegments(maxClaimedSegments > 0
                                                                           ? maxClaimedSegments : Short.MAX_VALUE))
                                   .contextFactory(c -> HibernationContext::new);
        if (hibernation) {
            try {
                module.getClass().getMethod("withHibernation").invoke(module);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        }
        if (withoutHistory) {
            module.withoutHistory();
        }
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> storageEngine)
                .registerComponent(TokenStore.class,
                                   cfg -> new FencingTokenStore(tokenStore, "node-" + configurations.size(), owners,
                                                                claimReleases))
                .registerModule(module));
        var configuration = configurer.build();
        configurations.add(configuration);
        configuration.start();
        return configuration;
    }

    /**
     * Starts a workflow of the given kind and returns its id once the given step is durably started.
     */
    private String startWorkflow(AxonConfiguration configuration, String kind, String orderId, String stepName) {
        // The default workflow id is the identifier of the start event.
        var workflowId = publish(configuration, "start", orderId, kind);
        awaitStepStarted(configuration, workflowId, stepName);
        return workflowId;
    }

    private void awaitStepStarted(AxonConfiguration configuration, String workflowId, String stepName) {
        await().atMost(5, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(configuration, workflowId).getStep(stepName).status() == StepStatus.STARTED);
    }

    /**
     * Releases every segment of the engine's processor, which claims them again after half a second.
     */
    private static void releaseAllSegments(AxonConfiguration configuration) {
        var processor = engineProcessor(configuration);
        IntStream.range(0, SEGMENT_COUNT)
                 .mapToObj(segment -> processor.releaseSegment(segment, 500, TimeUnit.MILLISECONDS))
                 .forEach(release -> release.orTimeout(5, TimeUnit.SECONDS).join());
    }

    private void awaitWorkflowStatus(AxonConfiguration configuration, String workflowId, WorkflowStatus status) {
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(configuration, workflowId).workflowStatus() == status);
    }

    private static boolean inMemory(Configuration configuration, String workflowId) {
        return engine(configuration).workflowExecutions()
                                    .stream()
                                    .map(WorkflowExecution::workflowId)
                                    .anyMatch(workflowId::equals);
    }

    private static String publish(AxonConfiguration configuration, String eventName, String orderId, String kind) {
        var event = new GenericEventMessage(new MessageType(eventName), Map.of("orderId", orderId, "kind", kind));
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish-" + eventName)
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, event)
                                                            .thenApply(ignored -> event))
                     .orTimeout(5, TimeUnit.SECONDS)
                     .join();
        return event.identifier();
    }

    private static WorkflowEngine engine(Configuration configuration) {
        return find(configuration, WorkflowEngine.class).orElseThrow();
    }

    private static WorkflowCancellationService cancellationService(Configuration configuration) {
        return find(configuration, WorkflowCancellationService.class).orElseThrow();
    }

    private static PooledStreamingEventProcessor engineProcessor(Configuration configuration) {
        return find(configuration, EventProcessor.class).filter(PooledStreamingEventProcessor.class::isInstance)
                                                        .map(PooledStreamingEventProcessor.class::cast)
                                                        .orElseThrow();
    }

    /**
     * Finds the only component of the given type, registered in the workflow module or one of its nested modules.
     */
    private static <T> Optional<T> find(Configuration configuration, Class<T> type) {
        return configuration.getComponents(type)
                            .values()
                            .stream()
                            .filter(component -> !(component instanceof PooledStreamingEventProcessor processor)
                                    || MODULE.equals(processor.name()))
                            .findFirst()
                            .or(() -> configuration.getModuleConfigurations()
                                                   .stream()
                                                   .map(module -> find(module, type))
                                                   .flatMap(Optional::stream)
                                                   .findFirst());
    }

    @SuppressWarnings("unchecked")
    private static EventSourcedWorkflowState durableState(AxonConfiguration configuration, String workflowId) {
        var repository = (Repository<String, EventSourcedWorkflowState>) configuration
                .getComponents(Repository.class)
                .values()
                .stream()
                .filter(candidate -> candidate.entityType().equals(EventSourcedWorkflowState.class))
                .findFirst()
                .orElseThrow();
        return configuration.getComponent(UnitOfWorkFactory.class)
                            .create("read-" + workflowId)
                            .executeWithResult(ctx -> repository.loadOrCreate(workflowId, ctx)
                                                                .thenApply(managed -> managed.entity()))
                            .orTimeout(5, TimeUnit.SECONDS)
                            .join();
    }

    /**
     * Delegates to an in-memory storage engine. It fails every sourcing while told to, the way an unreachable event
     * store would, while streaming keeps working, so the processor keeps handling events. It also holds the first
     * append of a given step's events until released, so the workflow waits for that step's STARTED event.
     */
    private static final class ControlledStorageEngine implements EventStorageEngine {

        private final EventStorageEngine delegate;
        private final AtomicInteger failedSourcings = new AtomicInteger();
        private final CountDownLatch startHeld = new CountDownLatch(1);
        private final CompletableFuture<Void> heldStartReleased = new CompletableFuture<>();
        private volatile boolean failSourcing;
        private final AtomicBoolean failNextSourcing = new AtomicBoolean();
        private volatile long sourcingDelayMillis;
        private final AtomicInteger delayedSourcings = new AtomicInteger();
        private volatile @Nullable String holdStartOf;

        private ControlledStorageEngine(EventStorageEngine delegate) {
            this.delegate = delegate;
        }

        private void failSourcing(boolean fail) {
            this.failSourcing = fail;
        }

        private int failedSourcings() {
            return failedSourcings.get();
        }

        private void holdStartOf(String stepName) {
            this.holdStartOf = stepName;
        }

        private boolean awaitHeldStart() throws InterruptedException {
            return startHeld.await(5, TimeUnit.SECONDS);
        }

        private void releaseHeldStart() {
            heldStartReleased.complete(null);
        }

        @Override
        public CompletableFuture<AppendTransaction<?>> appendEvents(AppendCondition condition,
                                                                    ProcessingContext processingContext,
                                                                    List<TaggedEventMessage<?>> events) {
            var stepName = holdStartOf;
            if (stepName != null && events.stream().anyMatch(
                    tagged -> stepName.equals(MetadataUtils.getStepName(tagged.event().metadata())))) {
                holdStartOf = null;
                startHeld.countDown();
                return heldStartReleased.thenCompose(
                        released -> delegate.appendEvents(condition, processingContext, events)
                );
            }
            return delegate.appendEvents(condition, processingContext, events);
        }

        @Override
        public MessageStream<EventMessage> source(SourcingCondition condition, ProcessingContext processingContext) {
            var delay = sourcingDelayMillis;
            if (delay > 0) {
                delayedSourcings.incrementAndGet();
                return new DelayedStream<>(delegate.source(condition, processingContext), delay);
            }
            if (failNextSourcing.compareAndSet(true, false)) {
                failedSourcings.incrementAndGet();
                return MessageStream.failed(new IllegalStateException("The event store is unreachable, once."));
            }
            if (failSourcing) {
                failedSourcings.incrementAndGet();
                return MessageStream.failed(new IllegalStateException("The event store is unreachable."));
            }
            return delegate.source(condition, processingContext);
        }

        @Override
        public MessageStream<EventMessage> stream(StreamingCondition condition) {
            return delegate.stream(condition);
        }

        @Override
        public CompletableFuture<TrackingToken> firstToken() {
            return delegate.firstToken();
        }

        @Override
        public CompletableFuture<TrackingToken> latestToken() {
            return delegate.latestToken();
        }

        @Override
        public CompletableFuture<TrackingToken> tokenAt(Instant at) {
            return delegate.tokenAt(at);
        }

        @Override
        public void describeTo(ComponentDescriptor descriptor) {
            descriptor.describeWrapperOf(delegate);
        }
    }

    /**
     * Gives each configuration its own claims on one shared in-memory token store, the way a JDBC token store fences
     * the claims of two nodes. The in-memory store alone lets every node claim every segment.
     */
    private static final class FencingTokenStore implements TokenStore {

        private final TokenStore delegate;
        private final String node;
        private final Map<Integer, String> owners;

        private final AtomicInteger releases;

        private FencingTokenStore(TokenStore delegate, String node, Map<Integer, String> owners,
                                  AtomicInteger releases) {
            this.releases = releases;
            this.delegate = delegate;
            this.node = node;
            this.owners = owners;
        }

        private <T> CompletableFuture<T> claimed(int segment, java.util.function.Supplier<CompletableFuture<T>> action) {
            var owner = owners.putIfAbsent(segment, node);
            if (owner != null && !owner.equals(node)) {
                return CompletableFuture.failedFuture(new org.axonframework.messaging.eventhandling.processing
                        .streaming.token.store.UnableToClaimTokenException(
                        "Segment " + segment + " is claimed by " + owner + ", not " + node));
            }
            return action.get();
        }

        @Override
        public CompletableFuture<List<Segment>> initializeTokenSegments(String processorName, int segmentCount,
                                                                        @Nullable TrackingToken initialToken,
                                                                        ProcessingContext context) {
            return delegate.initializeTokenSegments(processorName, segmentCount, initialToken, context);
        }

        @Override
        public CompletableFuture<Void> storeToken(@Nullable TrackingToken token, String processorName, int segment,
                                                  ProcessingContext context) {
            return claimed(segment, () -> delegate.storeToken(token, processorName, segment, context));
        }

        @Override
        public CompletableFuture<TrackingToken> fetchToken(String processorName, int segment,
                                                           ProcessingContext context) {
            return claimed(segment, () -> delegate.fetchToken(processorName, segment, context));
        }

        @Override
        public CompletableFuture<Void> extendClaim(String processorName, int segment, ProcessingContext context) {
            return claimed(segment, () -> delegate.extendClaim(processorName, segment, context));
        }

        @Override
        public CompletableFuture<Void> releaseClaim(String processorName, int segment, ProcessingContext context) {
            owners.remove(segment, node);
            releases.incrementAndGet();
            return delegate.releaseClaim(processorName, segment, context);
        }

        @Override
        public CompletableFuture<Void> initializeSegment(@Nullable TrackingToken token, String processorName,
                                                         Segment segment, ProcessingContext context) {
            return delegate.initializeSegment(token, processorName, segment, context);
        }

        @Override
        public CompletableFuture<Void> deleteToken(String processorName, int segment, ProcessingContext context) {
            return claimed(segment, () -> delegate.deleteToken(processorName, segment, context))
                    .thenRun(() -> owners.remove(segment, node));
        }

        @Override
        public CompletableFuture<Segment> fetchSegment(String processorName, int segmentId, ProcessingContext context) {
            return delegate.fetchSegment(processorName, segmentId, context);
        }

        @Override
        public CompletableFuture<List<Segment>> fetchSegments(String processorName, ProcessingContext context) {
            return delegate.fetchSegments(processorName, context);
        }

        @Override
        public CompletableFuture<List<Segment>> fetchAvailableSegments(String processorName,
                                                                       ProcessingContext context) {
            return delegate.fetchAvailableSegments(processorName, context).thenApply(
                    segments -> segments.stream()
                                        .filter(segment -> {
                                            var owner = owners.get(segment.getSegmentId());
                                            return owner == null || owner.equals(node);
                                        })
                                        .toList()
            );
        }

        @Override
        public CompletableFuture<String> retrieveStorageIdentifier(ProcessingContext context) {
            return delegate.retrieveStorageIdentifier(context);
        }
    }

    /**
     * Holds back a source stream until the delay passed, the way a slow event store answers late.
     */
    private static final class DelayedStream<M extends org.axonframework.messaging.core.Message>
            implements MessageStream<M> {

        private final MessageStream<M> delegate;
        private volatile boolean ready;
        private volatile @Nullable Runnable callback;

        private DelayedStream(MessageStream<M> delegate, long delayMillis) {
            this.delegate = delegate;
            CompletableFuture.delayedExecutor(delayMillis, TimeUnit.MILLISECONDS).execute(() -> {
                ready = true;
                var current = callback;
                if (current != null) {
                    current.run();
                }
            });
        }

        @Override
        public Optional<Entry<M>> next() {
            return ready ? delegate.next() : Optional.empty();
        }

        @Override
        public Optional<Entry<M>> peek() {
            return ready ? delegate.peek() : Optional.empty();
        }

        @Override
        public void setCallback(Runnable callback) {
            this.callback = callback;
            delegate.setCallback(() -> {
                if (ready) {
                    callback.run();
                }
            });
            if (ready) {
                callback.run();
            }
        }

        @Override
        public Optional<Throwable> error() {
            return ready ? delegate.error() : Optional.empty();
        }

        @Override
        public boolean isCompleted() {
            return ready && delegate.isCompleted();
        }

        @Override
        public boolean hasNextAvailable() {
            return ready && delegate.hasNextAvailable();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }

    /**
     * Workflow context of the test workflows.
     */
    static class HibernationContext extends AbstractWorkflowContext {

        HibernationContext(Map<String, @Nullable Object> payload,
                           String workflowId,
                           ProcessingContext processingContext,
                           WorkflowConfiguration<?> workflowConfiguration) {
            super(workflowId, payload, processingContext, workflowConfiguration);
        }
    }
}
