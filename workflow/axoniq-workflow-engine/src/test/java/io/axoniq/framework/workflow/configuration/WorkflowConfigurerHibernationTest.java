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
import io.axoniq.framework.workflow.runtime.execution.DefaultWorkflowScheduler;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.PayloadPropertyWorkflowIdProvider;
import io.axoniq.framework.workflow.runtime.execution.WorkflowCancellationService;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationAccess;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEventTags;
import io.axoniq.framework.workflow.runtime.execution.WorkflowScheduler;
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
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.EventTrackerStatus;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.messaging.eventstreaming.StreamingCondition;
import org.axonframework.modelling.repository.Repository;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledThreadPoolExecutor;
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
 * leaves memory on an idle scan, and that the awaited event, its deadline, a cancellation or a segment claim
 * restores it from the event store.
 *
 * @author Stefan Dragisic
 */
class WorkflowConfigurerHibernationTest {

    private static final String MODULE = "hibernation";
    private static final int SEGMENT_COUNT = 2;
    private static final String WAIT_STEP = "awaitPaid";
    private static final String SLEEP_STEP = "cooldown";
    private static final String EXECUTE_STEP = "charge";
    private static final String SHIP_STEP = "awaitShipped";

    private final InMemoryTokenStore tokenStore = new InMemoryTokenStore();
    private final ControlledStorageEngine storageEngine =
            new ControlledStorageEngine(new InMemoryEventStorageEngine());
    private final List<AxonConfiguration> configurations = new ArrayList<>();
    // The hibernation interval of the next configuration, in milliseconds; 0 keeps the default.
    private long hibernationInterval;
    // Whether the next configuration tracks workflow history.
    private boolean history = true;
    // The scheduler of the next configuration; null keeps the default.
    private @Nullable GatedScheduler scheduler;
    private @Nullable WorkflowScheduler probeScheduler;
    private final CountDownLatch chargeDone = new CountDownLatch(1);
    private final AtomicInteger flakyChargeAttempts = new AtomicInteger();

    @AfterEach
    void tearDown() {
        chargeDone.countDown();
        storageEngine.releaseHeldStart();
        storageEngine.releaseHeldSourcing();
        configurations.forEach(AxonConfiguration::shutdown);
        if (scheduler != null) {
            scheduler.shutdown();
        }
    }

    @Nested
    class SafeWorkflow {

        /** PROBE (re-review round 3): a workflow cancellation that races the hibernation of its workflow. */
        @Test
        void isCancelledByARequestThatRacesItsHibernation() throws Exception {
            // given: the request reaches the cancellation registered for the workflow while it hibernates
            scheduler = new GatedScheduler();
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            var request = new CompletableFuture<CompletableFuture<Void>>();
            var requestThread = java.util.concurrent.Executors.newSingleThreadExecutor();
            var inHook = new java.util.concurrent.atomic.AtomicReference<String>("not run");
            scheduler.onHibernationTimer = () -> {
                requestThread.execute(() -> request.complete(
                        cancellationService(configuration).requestWorkflowCancellation(workflowId, null)));
                try {
                    request.get(2, TimeUnit.SECONDS);
                    inHook.set("returned");
                } catch (InterruptedException e) {
                    // the request interrupted the workflow thread, as it does in a real race: keep the flag
                    inHook.set("returned, interrupted the workflow thread");
                    Thread.currentThread().interrupt();
                } catch (Exception e) {
                    // the request waits for the lock of the workflow
                    inHook.set("blocked by the workflow lock");
                }
            };

            // when
            awaitHibernated(configuration, workflowId);
            var result = request.get(10, TimeUnit.SECONDS)
                                .handle((ok, failure) -> failure == null ? "completed" : String.valueOf(failure))
                                .get(10, TimeUnit.SECONDS);
            var status = WorkflowStatus.STARTED;
            for (int i = 0; i < 50 && status != WorkflowStatus.CANCELLED; i++) {
                LockSupport.parkNanos(Duration.ofMillis(100).toNanos());
                try {
                    status = durableState(configuration, workflowId).workflowStatus();
                } catch (RuntimeException e) {
                    // read again
                }
            }
            requestThread.shutdownNow();
            System.out.println("PROBE cancellationRacingHibernation requestInHook=[" + inHook.get() + "]"
                                       + " result=" + result + " statusWithin5s=" + status);

            // then
            assertThat(result).isEqualTo("completed");
            assertThat(status).isEqualTo(WorkflowStatus.CANCELLED);
        }

        @Test
        void isRestoredAndCompletedByTheAwaitedEvent() {
            // given: a hibernated workflow, which left memory without writing an event
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            assertThat(durableState(configuration, workflowId).workflowStatus()).isEqualTo(WorkflowStatus.STARTED);

            // when
            publish(configuration, "paid", "order-1", "");

            // then
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
        }

        @Test
        void isRestoredAndCompletedAtItsDeadline() {
            // given: a sleep of 2 seconds
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "sleep", "order-1", SLEEP_STEP);
            awaitHibernated(configuration, workflowId);

            // when / then
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
            assertThat(durableState(configuration, workflowId).getStep(SLEEP_STEP).status())
                    .isEqualTo(StepStatus.TIMED_OUT);
        }

        @Test
        void isRestoredAndHasItsWaitCancelledByAStepCancellation() {
            // given
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);

            // when
            var cancelled = cancellationService(configuration).requestStepCancellation(workflowId, WAIT_STEP, null)
                                                              .orTimeout(10, TimeUnit.SECONDS)
                                                              .join();

            // then
            assertThat(cancelled).isTrue();
            await().atMost(10, TimeUnit.SECONDS)
                   .ignoreExceptions()
                   .until(() -> durableState(configuration, workflowId).getStep(WAIT_STEP).status()
                           == StepStatus.CANCELLED);
        }

        @Test
        void isRestoredAndCancelledThroughTheWorkflowManagerByAQueryForManyInstances() {
            // given
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);

            // when
            find(configuration, WorkflowManager.class).orElseThrow()
                                                      .findMany(WorkflowStateQuery.byWorkflowId(workflowId))
                                                      .requestWorkflowCancellation(null)
                                                      .orTimeout(10, TimeUnit.SECONDS)
                                                      .join();

            // then
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.CANCELLED);
        }

        @Test
        void isCancelledThroughTheWorkflowManagerByAStatusQueryWithoutHistory() {
            // given: a hibernated workflow, and no workflow history
            history = false;
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);

            // when
            find(configuration, WorkflowManager.class).orElseThrow()
                                                      .findMany(WorkflowStateQuery.byWorkflowStatus(
                                                              WorkflowStatus.STARTED
                                                      ))
                                                      .requestWorkflowCancellation(null)
                                                      .orTimeout(10, TimeUnit.SECONDS)
                                                      .join();

            // then
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.CANCELLED);
        }

        @Test
        void isWokenAgainWhenTheWakeAtItsDeadlineFails() {
            // given: a sleep of 2 seconds, an event store that cannot be read when the deadline expires, and a
            // hibernation interval of half a second, after which a failed wake is tried again
            hibernationInterval = 500;
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "sleep", "order-1", SLEEP_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.failSourcing(true);

            // when: the wake at the deadline fails, and the event store recovers afterwards
            await().atMost(5, TimeUnit.SECONDS).until(() -> storageEngine.failedSourcings() > 0);
            storageEngine.failSourcing(false);

            // then
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
        }

        @Test
        void failsACancellationWithTheCauseWhenItsWakeFails() {
            // given: a hibernated workflow, and an event store that cannot be read
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.failSourcing(true);

            // when
            var cancellation = cancellationService(configuration).requestWorkflowCancellation(workflowId, null)
                                                                 .orTimeout(10, TimeUnit.SECONDS);

            // then: the failed request names the failure of the event store
            assertThatThrownBy(cancellation::join)
                    .hasMessageContaining("could not be woken from hibernation")
                    .hasRootCauseMessage("The event store is unreachable.");
            storageEngine.failSourcing(false);
        }

        @Test
        void getsItsQueuedEventsAfterAWakeFailedToHandThemOver() throws InterruptedException {
            // given: a hibernated workflow that waits for its order to be paid, with as many payments queued as its
            // queue holds, and the load of the wake of the first payment held
            var configuration = start(true);
            var engine = engine(configuration);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.holdSourcingOf(workflowId);
            IntStream.range(0, WorkflowEngineHibernationAccess.maxQueuedEvents())
                     .forEach(i -> WorkflowEngineHibernationAccess.deliver(
                             engine,
                             workflowId,
                             new GenericEventMessage(new MessageType("paid"), Map.of("orderId", "order-1"))
                     ));
            assertThat(storageEngine.awaitHeldSourcing()).isTrue();

            // when: a cancellation wakes the workflow, and its request finds no room behind the queued payments
            var cancellation = cancellationService(configuration).requestWorkflowCancellation(workflowId, null)
                                                                 .orTimeout(10, TimeUnit.SECONDS);

            // then: the cancellation fails, and the next wake starts the workflow, which gets its payment
            assertThatThrownBy(cancellation::join)
                    .hasMessageContaining("could not be woken from hibernation")
                    .hasRootCauseMessage("Too many tasks to perform workflow instance");
            storageEngine.releaseHeldSourcing();
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
        }

        @Test
        void isForgottenByAnEngineShutdownWhileItHibernates() throws InterruptedException {
            // given: a workflow that is hibernating, with the timer of its hibernation held by the scheduler
            scheduler = new GatedScheduler();
            scheduler.holdHibernation();
            var configuration = start(true);
            var engine = engine(configuration);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            await().atMost(5, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(50)).until(() -> {
                WorkflowEngineHibernationAccess.runIdleScan(engine);
                return scheduler.holdsHibernation();
            });

            // when: the engine shuts down before the hibernation is recorded
            var shutDown = new CountDownLatch(1);
            Thread.ofPlatform().start(() -> {
                engine.shutdown();
                shutDown.countDown();
            });
            // The hibernation holds the segment lock, so the shutdown cannot finish before the hibernation does.
            assertThat(shutDown.await(500, TimeUnit.MILLISECONDS)).isFalse();
            scheduler.releaseHeldHibernation();
            assertThat(shutDown.await(5, TimeUnit.SECONDS)).isTrue();

            // then: an engine that shut down keeps no hibernated workflow, which would wake in it later
            assertThat(WorkflowEngineHibernationAccess.isHibernated(engine, workflowId)).isFalse();
        }

        @Test
        void isForgottenByASegmentReleaseWhileItsFailedWakeIsRetried() throws InterruptedException {
            // given: a sleep of 2 seconds, and an event store that cannot be read when the deadline expires, so the
            // wake fails and schedules its retry, which the scheduler holds
            scheduler = new GatedScheduler();
            var configuration = start(true);
            var engine = engine(configuration);
            var workflowId = startWorkflow(configuration, "sleep", "order-1", SLEEP_STEP);
            awaitHibernated(configuration, workflowId);
            scheduler.holdRetryWake();
            storageEngine.failSourcing(true);
            assertThat(scheduler.awaitHeldRetryWake()).as("The retry of the failed wake reached the scheduler.")
                                                      .isTrue();

            // when: a release of the segments starts while the retry is scheduled
            var released = new CountDownLatch(1);
            Thread.ofPlatform().start(() -> {
                IntStream.range(0, SEGMENT_COUNT).forEach(
                        segmentId -> WorkflowEngineHibernationAccess.startReleaseOf(
                                engine, new Segment(segmentId, SEGMENT_COUNT - 1)
                        )
                );
                released.countDown();
            });
            // The retry holds the lock of the workflow, so the release cannot finish before the retry does.
            assertThat(released.await(500, TimeUnit.MILLISECONDS)).isFalse();
            scheduler.releaseHeldRetryWake();
            assertThat(released.await(5, TimeUnit.SECONDS)).isTrue();

            // then: a node that no longer holds its segment keeps nothing of it
            assertThat(WorkflowEngineHibernationAccess.isHibernated(engine, workflowId)).isFalse();
        }

        @Test
        void receivesEveryAwaitedEventWhileIdleScansRun() throws InterruptedException {
            // given: workflows waiting for their order to be paid, and idle scans running without a pause
            var configuration = start(true);
            var orderIds = IntStream.range(0, 20).mapToObj(i -> "order-" + i).toList();
            var workflowIds = orderIds.stream()
                                      .map(orderId -> startWorkflow(configuration, "wait", orderId, WAIT_STEP))
                                      .toList();
            var engine = engine(configuration);
            var idleScansRunning = new AtomicBoolean(true);
            var idleScans = Thread.ofVirtual().start(() -> {
                while (idleScansRunning.get()) {
                    WorkflowEngineHibernationAccess.runIdleScan(engine);
                    LockSupport.parkNanos(Duration.ofMillis(1).toNanos());
                }
            });

            try {
                // when: each payment can arrive while its workflow is being ejected from memory
                orderIds.forEach(orderId -> publish(configuration, "paid", orderId, ""));

                // then
                workflowIds.forEach(workflowId -> awaitWorkflowStatus(configuration,
                                                                      workflowId,
                                                                      WorkflowStatus.COMPLETED));
            } finally {
                idleScansRunning.set(false);
                assertThat(idleScans.join(Duration.ofSeconds(5))).isTrue();
            }
        }

        @Test
        void leavesMemoryWhileACombinatorWaitsOnlyForAnEventAndADeadline() {
            // given
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "allMatchWaitAndSleep", "order-1", SLEEP_STEP);

            // when / then
            awaitHibernated(configuration, workflowId);
        }

        @Test
        void isRestoredByASegmentClaimAndCompletedByTheAwaitedEvent() {
            // given
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);

            // when: every segment is released and claimed again, which restores the workflow from the event store
            releaseAllSegments(configuration);
            publish(configuration, "paid", "order-1", "");

            // then
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
        }
    }

    @Nested
    class UnsafeWorkflow {

        @Test
        void staysInMemoryWhileACombinatorWaitsForARunningExecuteStep() {
            // given
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "anyMatchWaitAndExecute", "order-1", EXECUTE_STEP);

            // when
            awaitStaysInMemory(configuration, workflowId);
            chargeDone.countDown();

            // then
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
        }

        @Test
        void staysInMemoryWhileAnExecuteStepWaitsToRetry() {
            // given: an execute step whose first attempt fails, and which retries after 2 seconds
            var configuration = start(true);
            var workflowId = publish(configuration, "start", "order-1", "retry");
            await().atMost(5, TimeUnit.SECONDS).until(() -> flakyChargeAttempts.get() == 1);

            // when
            awaitStaysInMemory(configuration, workflowId);

            // then
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
        }

        @Test
        void staysInMemoryWhileAWaitPrimitiveWaitsForItsOwnStart() throws InterruptedException {
            // given: the workflow waits for its order's payment, and the start of its next wait is not stored yet
            var configuration = start(true);
            storageEngine.holdStartOf(SHIP_STEP);
            var workflowId = startWorkflow(configuration, "waitThenWait", "order-1", WAIT_STEP);
            assertThat(storageEngine.awaitHeldStart()).isTrue();

            // when: idle scans run while the second wait primitive waits for its STARTED event
            awaitStaysInMemory(configuration, workflowId);
            storageEngine.releaseHeldStart();

            // then
            awaitStepStarted(configuration, workflowId, SHIP_STEP);
            publish(configuration, "paid", "order-1", "");
            publish(configuration, "shipped", "order-1", "");
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
        }

        @Test
        void staysInMemoryWhileItsSegmentIsBeingReleased() {
            // given: the release of every segment has started, but has not stopped the workflow's execution yet
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            var engine = engine(configuration);
            IntStream.range(0, SEGMENT_COUNT).forEach(segmentId -> WorkflowEngineHibernationAccess.startReleaseOf(
                    engine, new Segment(segmentId, SEGMENT_COUNT - 1)
            ));

            // when / then: it is not hibernated on a node that no longer holds its segment
            awaitStaysInMemory(configuration, workflowId);
            assertThat(WorkflowEngineHibernationAccess.isHibernated(engine, workflowId)).isFalse();
        }

        @Test
        void staysInMemoryWhenHibernationIsDisabled() {
            // given
            var configuration = start(false);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);

            // when / then
            awaitStaysInMemory(configuration, workflowId);
        }
    }

    @Nested
    class HibernatedWorkflowOfAClaimedSegment {

        @Test
        void isRestoredByTheNextNodeAfterARestartAndHibernatesAgain() {
            // given: a hibernated workflow on a node that stops, which releases its segments
            var stopped = start(true);
            var workflowId = startWorkflow(stopped, "wait", "order-1", WAIT_STEP);
            awaitHibernated(stopped, workflowId);
            stopped.shutdown();

            // when: a new node starts on the same stores
            var restarted = start(true);

            // then: its claim loads the workflow into memory, and an idle scan sends it out again
            awaitRestoredAndHibernated(restarted, workflowId);
        }

        /** PROBE (merge of PR 799 head with its base after PR 708's open-waits fix): no test of the PR or the base. */
        @Test
        void isWokenByTheAwaitedEventAfterAClaimWhoseOpenWaitsFailedToLoad() {
            // given: a hibernated workflow, and an event store that cannot read the open waits
            var configuration = start(true);
            var engine = engine(configuration);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.failWaitAssociations = true;

            // when: the segments are claimed again (their open waits fail to load), idle scans run, then the payment
            releaseAllSegments(configuration);
            await().atMost(5, TimeUnit.SECONDS).until(() -> storageEngine.failedWaitAssociationLoads.get() > 0);
            var hibernatedAgain = false;
            for (int i = 0; i < 30 && !hibernatedAgain; i++) {
                WorkflowEngineHibernationAccess.runIdleScan(engine);
                java.util.concurrent.locks.LockSupport.parkNanos(java.time.Duration.ofMillis(100).toNanos());
                hibernatedAgain = WorkflowEngineHibernationAccess.isHibernated(engine, workflowId);
            }
            publish(configuration, "paid", "order-1", "");
            var completed = false;
            for (int i = 0; i < 50 && !completed; i++) {
                java.util.concurrent.locks.LockSupport.parkNanos(java.time.Duration.ofMillis(100).toNanos());
                try {
                    completed = durableState(configuration, workflowId).workflowStatus() == WorkflowStatus.COMPLETED;
                } catch (RuntimeException e) {
                    // read again
                }
            }
            System.out.println("PROBE mergeOpenWaitsFailed head=c8e4cc04ed"
                                       + " failedWaitLoads=" + storageEngine.failedWaitAssociationLoads.get()
                                       + " hibernatedAfterClaim=" + hibernatedAgain
                                       + " completedWithin5sOfPaid=" + completed
                                       + " status=" + durableState(configuration, workflowId).workflowStatus());

            // then
            assertThat(completed).as("the payment reaches the workflow").isTrue();
        }

        @Test
        void isWokenByTheAwaitedEventAfterTheClaim() {
            // given: the claim restored it, and it hibernated again
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            releaseAllSegments(configuration);
            awaitRestoredAndHibernated(configuration, workflowId);

            // when
            publish(configuration, "paid", "order-1", "");

            // then
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
        }

        @Test
        void isWokenByAWorkflowCancellationAfterTheClaim() {
            // given
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            releaseAllSegments(configuration);
            awaitRestoredAndHibernated(configuration, workflowId);

            // when
            cancellationService(configuration).requestWorkflowCancellation(workflowId, null)
                                              .orTimeout(10, TimeUnit.SECONDS)
                                              .join();

            // then
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.CANCELLED);
        }

        @Test
        void staysInMemoryAndIsWokenByTheAwaitedEventAfterAClaimWhoseOpenWaitsFailedToLoad() {
            // given: a hibernated workflow, and an event store that cannot read the open waits
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.failSourcingOfOpenWaits(true);

            // when: the claim restores it without the open waits of its segment
            releaseAllSegments(configuration);
            await().atMost(5, TimeUnit.SECONDS)
                   .until(() -> storageEngine.failedOpenWaitLoads() > 0 && inMemory(configuration, workflowId));

            // then: a segment without its open waits hands each event only to the workflows in memory
            awaitStaysInMemory(configuration, workflowId);
            publish(configuration, "paid", "order-1", "");
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
        }

        @Test
        void timesOutAtItsDeadlineAfterTheClaim() {
            // given: a sleep of 2 seconds
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "sleep", "order-1", SLEEP_STEP);
            awaitHibernated(configuration, workflowId);

            // when
            releaseAllSegments(configuration);

            // then
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
            assertThat(durableState(configuration, workflowId).getStep(SLEEP_STEP).status())
                    .isEqualTo(StepStatus.TIMED_OUT);
        }
    }

    @Nested
    class HibernatedWorkflowOfAResizedSegment {

        @Test
        void isCompletedByItsEventAndListedNowhereAfterItsSegmentSplits() {
            // given
            var configuration = start(true, true);
            var workflowIds = startHibernatedWorkflows(configuration);

            // when: segment 0 splits into segments 0 and 2, and every workflow then receives its payment
            var processor = engineProcessor(configuration);
            assertThat(processor.splitSegment(0).orTimeout(5, TimeUnit.SECONDS).join()).isTrue();
            awaitSegments(processor, Set.of(0, 1, 2));
            workflowIds.forEach(workflowId -> publish(configuration, "paid", workflowId, ""));

            // then: none is lost, and none stays listed as hibernated under the segment it had before
            awaitCompletedAndNotHibernated(configuration, workflowIds);
        }

        @Test
        void isCompletedByItsEventAndListedNowhereAfterItsSegmentMerges() {
            // given
            var configuration = start(true, true);
            var workflowIds = startHibernatedWorkflows(configuration);

            // when: segments 0 and 1 merge into segment 0, and every workflow then receives its payment
            var processor = engineProcessor(configuration);
            assertThat(processor.mergeSegment(0).orTimeout(5, TimeUnit.SECONDS).join()).isTrue();
            awaitSegments(processor, Set.of(0));
            workflowIds.forEach(workflowId -> publish(configuration, "paid", workflowId, ""));

            // then: none is lost, and none stays listed as hibernated under the segment it had before
            awaitCompletedAndNotHibernated(configuration, workflowIds);
        }

        @Test
        void isCompletedByItsEventWhenItHibernatesAfterTheSplitAndTheOtherHalfIsReleased() {
            // given: a workflow of segment 2 stays in memory while segment 0 splits into segments 0 and 2, which this
            // node both claims, and hibernates afterwards
            var configuration = start(true, true);
            var workflowId = "order-1";
            publish(configuration, "start", workflowId, "wait");
            awaitStepStarted(configuration, workflowId, WAIT_STEP);
            var processor = engineProcessor(configuration);
            assertThat(processor.splitSegment(0).orTimeout(5, TimeUnit.SECONDS).join()).isTrue();
            awaitSegments(processor, Set.of(0, 1, 2));
            awaitHibernated(configuration, workflowId);
            var engine = engine(configuration);

            // when
            WorkflowEngineHibernationAccess.startReleaseOf(engine, new Segment(0, 3));

            // then: it stays hibernated, and its event, which segment 2 delivers, completes it
            assertThat(WorkflowEngineHibernationAccess.isHibernated(engine, workflowId)).isTrue();
            publish(configuration, "paid", workflowId, "");
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
        }

        @Test
        void isForgottenWithTheMergedSegmentWhenItHibernatesAfterTheMerge() {
            // given: a workflow of segment 1 stays in memory while segments 0 and 1 merge into segment 0, and
            // hibernates afterwards
            var configuration = start(true, true);
            var workflowId = "order-2";
            publish(configuration, "start", workflowId, "wait");
            awaitStepStarted(configuration, workflowId, WAIT_STEP);
            var processor = engineProcessor(configuration);
            assertThat(processor.mergeSegment(0).orTimeout(5, TimeUnit.SECONDS).join()).isTrue();
            awaitSegments(processor, Set.of(0));
            awaitHibernated(configuration, workflowId);
            var engine = engine(configuration);

            // when
            WorkflowEngineHibernationAccess.startReleaseOf(engine, Segment.ROOT_SEGMENT);

            // then: it does not stay hibernated on a node that no longer holds its segment
            assertThat(WorkflowEngineHibernationAccess.isHibernated(engine, workflowId)).isFalse();
        }

        /**
         * Starts 8 workflows whose id is their order id, so they spread over the segments the same way in every run,
         * and waits until each one hibernated.
         */
        private List<String> startHibernatedWorkflows(AxonConfiguration configuration) {
            var workflowIds = IntStream.rangeClosed(1, 8).mapToObj(i -> "order-" + i).toList();
            workflowIds.forEach(workflowId -> {
                publish(configuration, "start", workflowId, "wait");
                awaitStepStarted(configuration, workflowId, WAIT_STEP);
            });
            workflowIds.forEach(workflowId -> awaitHibernated(configuration, workflowId));
            return workflowIds;
        }

        private static void awaitSegments(PooledStreamingEventProcessor processor, Set<Integer> segmentIds) {
            await().atMost(10, TimeUnit.SECONDS)
                   .until(() -> processor.processingStatus().keySet().equals(segmentIds));
        }

        private void awaitCompletedAndNotHibernated(AxonConfiguration configuration, List<String> workflowIds) {
            workflowIds.forEach(workflowId -> awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED));
            var engine = engine(configuration);
            assertThat(workflowIds).noneMatch(workflowId -> WorkflowEngineHibernationAccess.isHibernated(
                    engine, workflowId
            ));
        }
    }

    @Nested
    class StartOfAHibernatedWorkflow {

        @Test
        void wakesItWhenItAwaitsThatEventInsteadOfStartingADuplicate() {
            // given: the workflow id is the order id, and the workflow waits for the next start event of its order
            var configuration = start(true, true);
            publish(configuration, "start", "order-1", "waitNextStart");
            awaitStepStarted(configuration, "order-1", WAIT_STEP);
            awaitHibernated(configuration, "order-1");

            // when
            publish(configuration, "start", "order-1", "waitNextStart");

            // then
            awaitWorkflowStatus(configuration, "order-1", WorkflowStatus.COMPLETED);
        }

        @Test
        void isIgnoredSoTheWorkflowStaysCancellable() {
            // given: the workflow id is the order id, so a second start event of the order is a duplicate
            var configuration = start(true, true);
            publish(configuration, "start", "order-1", "wait");
            awaitStepStarted(configuration, "order-1", WAIT_STEP);
            awaitHibernated(configuration, "order-1");

            // when
            publish(configuration, "start", "order-1", "wait");

            // then: no duplicate execution appears, and a cancellation still reaches the hibernated workflow
            await().during(Duration.ofSeconds(1))
                   .atMost(3, TimeUnit.SECONDS)
                   .until(() -> !inMemory(configuration, "order-1"));
            cancellationService(configuration).requestWorkflowCancellation("order-1", null)
                                              .orTimeout(10, TimeUnit.SECONDS)
                                              .join();
            awaitWorkflowStatus(configuration, "order-1", WorkflowStatus.CANCELLED);
        }
    }

    @Nested
    class EventForAHibernatedWorkflow {

        @Test
        void neitherFailsNorPassesTheStoredTokenWhileTheWakeFails() {
            // given: a hibernated workflow that waits for its order to be paid and shipped, an event store that cannot
            // be read, and a hibernation interval of half a second, after which a failed wake is tried again
            hibernationInterval = 500;
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "waitThenWait", "order-1", WAIT_STEP);
            awaitStepStarted(configuration, workflowId, SHIP_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.failSourcing(true);

            // when: both events arrive while every wake fails
            publish(configuration, "paid", "order-1", "");
            publish(configuration, "shipped", "order-1", "");
            await().atMost(5, TimeUnit.SECONDS).until(() -> storageEngine.failedSourcings() > 1);

            // then: the processor keeps its segments, the segment holds its checkpoint, and the workflow gets both
            // events once the event store recovers
            awaitProcessorKeepsItsSegments(configuration);
            assertThat(holdsAnyCheckpoint(configuration)).isTrue();
            storageEngine.failSourcing(false);
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
            await().atMost(5, TimeUnit.SECONDS).until(() -> !holdsAnyCheckpoint(configuration));
        }

        @Test
        void isWokenAgainWithinSecondsWhenItsWakeFailsOnce() {
            // given: a hibernated workflow that waits for its order to be paid, the default hibernation interval of 30
            // seconds, and an event store that cannot be read
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.failSourcing(true);

            // when: the payment arrives, its wake fails once, and the event store recovers right after
            publish(configuration, "paid", "order-1", "");
            await().atMost(5, TimeUnit.SECONDS).until(() -> storageEngine.failedSourcings() > 0);
            storageEngine.failSourcing(false);

            // then: the wake is tried again long before the next hibernation interval
            await().atMost(5, TimeUnit.SECONDS)
                   .ignoreExceptions()
                   .until(() -> durableState(configuration, workflowId).workflowStatus() == WorkflowStatus.COMPLETED);
        }

        @Test
        void isReadAgainWhenTheQueueOfTheWorkflowIsFull() {
            // given: a hibernated workflow that waits for its order to be paid, and an event store that cannot be read,
            // so no wake hands the queued events over
            var configuration = start(true);
            var engine = engine(configuration);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.failSourcing(true);

            // when: 1 more payment arrives than the queue of the workflow holds
            IntStream.rangeClosed(0, WorkflowEngineHibernationAccess.maxQueuedEvents())
                     .forEach(i -> publish(configuration, "paid", "order-1", ""));

            // then: the processor releases the segment, which forgets the workflow, and the workflow gets the payment
            // once the event store recovers and the segment is claimed again
            await().atMost(10, TimeUnit.SECONDS)
                   .until(() -> !WorkflowEngineHibernationAccess.isHibernated(engine, workflowId));
            storageEngine.failSourcing(false);
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
        }

        @Test
        void isCancelledByACancellationThatArrivesWhileItsWakeLoads() throws InterruptedException {
            // given: a hibernated workflow that waits for its order to be paid and shipped, woken by its payment, with
            // the load of that wake held
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "waitThenWait", "order-1", WAIT_STEP);
            awaitStepStarted(configuration, workflowId, SHIP_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.holdSourcingOf(workflowId);
            publish(configuration, "paid", "order-1", "");
            assertThat(storageEngine.awaitHeldSourcing()).isTrue();

            // when
            cancellationService(configuration).requestWorkflowCancellation(workflowId, null)
                                              .orTimeout(10, TimeUnit.SECONDS)
                                              .join();
            storageEngine.releaseHeldSourcing();

            // then: the held wake finds the workflow woken already, and adds no execution of its own
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.CANCELLED);
            await().during(Duration.ofMillis(500))
                   .atMost(3, TimeUnit.SECONDS)
                   .until(() -> !inMemory(configuration, workflowId));
        }

        @Test
        void isReplayedToTheWorkflowWhenItsSegmentIsReleasedWhileTheWakeLoads() throws InterruptedException {
            // given: a hibernated workflow, woken by its payment, with the load of that wake held
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.holdSourcingOf(workflowId);
            publish(configuration, "paid", "order-1", "");
            assertThat(storageEngine.awaitHeldSourcing()).isTrue();

            // when: every segment is released while the wake loads, which forgets the hibernated workflow here
            releaseAllSegments(configuration);
            storageEngine.releaseHeldSourcing();

            // then: the claim that follows hands the payment to the restored workflow again, because the stored token
            // stayed before it
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
        }
    }

    /**
     * Runs the steps the start event asks for: a wait for the order's {@code paid} event or its next {@code start}
     * event, a sleep, an execute step that runs until the test lets it finish or that retries once, or a combinator of
     * them.
     */
    @Nested
    class ProbeFailedHandOver {

        @Test
        void aCancellationAskedAgainAfterAFailedHandOverIsNotReportedDoneWhileTheWorkflowIsHibernated()
                throws InterruptedException {
            // given: a hibernated workflow with a full queue of payments and the load of its first wake held, so the
            // wake of a cancellation fails to hand its request over
            var configuration = start(true);
            var engine = engine(configuration);
            var manager = find(configuration, WorkflowManager.class).orElseThrow();
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.holdSourcingOf(workflowId);
            IntStream.range(0, WorkflowEngineHibernationAccess.maxQueuedEvents())
                     .forEach(i -> WorkflowEngineHibernationAccess.deliver(
                             engine,
                             workflowId,
                             new GenericEventMessage(new MessageType("paid"), Map.of("orderId", "order-1"))
                     ));
            assertThat(storageEngine.awaitHeldSourcing()).isTrue();
            var first = manager.findOne(WorkflowStateQuery.byWorkflowId(workflowId))
                               .requestWorkflowCancellation(null)
                               .orTimeout(10, TimeUnit.SECONDS);
            assertThatThrownBy(first::join).hasMessageContaining("could not be woken from hibernation");

            // when: the caller asks again right away
            String second;
            try {
                manager.findOne(WorkflowStateQuery.byWorkflowId(workflowId))
                       .requestWorkflowCancellation(null)
                       .orTimeout(10, TimeUnit.SECONDS)
                       .join();
                second = "completed";
            } catch (RuntimeException e) {
                second = "failed: " + e.getMessage();
            }
            var hibernatedWhenAskedAgain = WorkflowEngineHibernationAccess.isHibernated(engine, workflowId);
            storageEngine.releaseHeldSourcing();
            await().atMost(15, TimeUnit.SECONDS).ignoreExceptions()
                   .until(() -> durableState(configuration, workflowId).workflowStatus().isTerminal());
            var status = durableState(configuration, workflowId).workflowStatus();
            System.out.println("PROBE-R4 failedHandOver secondRequest=" + second
                                       + " hibernatedWhenAskedAgain=" + hibernatedWhenAskedAgain
                                       + " finalStatus=" + status);

            // then: the workflow was still hibernated, so the request must fail and be asked again, not be
            // reported as done
            assertThat(hibernatedWhenAskedAgain).isTrue();
            assertThat(second).startsWith("failed");
        }
    }

    @Nested
    class ProbeSchedulerThreads {

        @Test
        void retryOfAWakeWhoseAsyncLoadTimesOutIsScheduledOnTheWakeThread() throws Exception {
            // given: a recording scheduler, a hibernated workflow and a store whose read of it never completes
            var retryThreads = new java.util.concurrent.CopyOnWriteArrayList<String>();
            var delegateTimer = new ScheduledThreadPoolExecutor(4);
            var delegate = new DefaultWorkflowScheduler(Clock.systemUTC(), delegateTimer);
            probeScheduler = deadline -> {
                if (StackWalker.getInstance().walk(f -> f.anyMatch(fr -> fr.getMethodName().equals("retryWake")))) {
                    var t = Thread.currentThread();
                    retryThreads.add((t.isVirtual() ? "virtual:" : "platform:") + t.getName());
                }
                return delegate.schedule(deadline);
            };
            hibernationInterval = 60_000;
            var configuration = start(true);
            var engine = engine(configuration);
            io.axoniq.framework.workflow.runtime.execution.WorkflowEngineProbeAccess.restoreTimeout(
                    engine, Duration.ofMillis(300));
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.neverCompleteSourcingOf = workflowId;

            // when: the awaited event wakes it, and the load times out
            publish(configuration, "paid", "order-1", "wait");

            // then
            await().atMost(10, TimeUnit.SECONDS).until(() -> !retryThreads.isEmpty());
            System.out.println("PROBE-B1 retryWakeThreads=" + retryThreads);
            storageEngine.neverCompleteSourcingOf = null;
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
            delegateTimer.shutdownNow();
            assertThat(retryThreads).noneMatch(name -> name.contains("CompletableFutureDelayScheduler"));
        }

        @Test
        void idleScanOfManyWorkflowsInMemoryTakesMilliseconds() {
            // given: many idle workflows in memory, no scan run yet
            hibernationInterval = 600_000;
            var configuration = start(true);
            var engine = engine(configuration);
            int count = Integer.getInteger("probe.workflows", 2000);
            for (int i = 0; i < count; i++) {
                publish(configuration, "start", "order-" + i, "wait");
            }
            await().atMost(120, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200))
                   .until(() -> engine.workflowExecutions().size() == count);
            await().atMost(60, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200))
                   .until(() -> engine.workflowExecutions().stream()
                                      .allMatch(e -> !e.hasTasks()));

            // when: an idle scan runs, the work it does on the timer thread
            var timings = new ArrayList<Long>();
            for (int round = 0; round < 3; round++) {
                long startNanos = System.nanoTime();
                WorkflowEngineHibernationAccess.runIdleScan(engine);
                timings.add((System.nanoTime() - startNanos) / 1_000_000);
            }

            // then
            System.out.println("PROBE-B2 workflowsInMemory=" + count + " scanMillis=" + timings
                                       + " timerThreads=4 (WorkflowConfigurationDefaults.DEFAULT_WORKFLOW_TIMER_THREAD_COUNT)");
        }
    }

    private void body(HibernationContext ctx) {
        var orderId = String.valueOf(ctx.workflowPayload().get("orderId"));
        switch (String.valueOf(ctx.workflowPayload().get("kind"))) {
            case "sleep" -> ctx.waitForEvent(sleep(Duration.ofSeconds(2))).await();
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
                                                                   .tokenClaimInterval(500))
                                   .contextFactory(c -> HibernationContext::new);
        if (hibernation) {
            // left out otherwise, so the disabled case runs on the default
            var settings = WorkflowHibernationConfiguration.builder();
            if (hibernationInterval > 0) {
                settings.idleScanInterval(Duration.ofMillis(hibernationInterval))
                        .awakenRetryInterval(Duration.ofMillis(hibernationInterval));
            }
            module.withHibernation(settings.build());
        }
        if (!history) {
            module.withoutHistory();
        }
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> storageEngine)
                .registerComponent(TokenStore.class, cfg -> tokenStore)
                .registerModule(module));
        var recordingScheduler = probeScheduler;
        if (recordingScheduler != null) {
            configurer.componentRegistry(cr -> cr.registerComponent(WorkflowScheduler.class,
                                                                    cfg -> recordingScheduler));
        }
        var gatedScheduler = scheduler;
        if (gatedScheduler != null) {
            configurer.componentRegistry(cr -> cr.registerComponent(WorkflowScheduler.class, cfg -> gatedScheduler));
        }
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
     * Runs idle scans until the workflow left memory. An idle scan that finds the workflow before it is safe, for
     * example before it received its own STARTED event, is dropped, so a later idle scan hibernates it.
     */
    private void awaitHibernated(AxonConfiguration configuration, String workflowId) {
        var engine = engine(configuration);
        await().atMost(5, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(50)).until(() -> {
            WorkflowEngineHibernationAccess.runIdleScan(engine);
            return !inMemory(configuration, workflowId);
        });
    }

    /**
     * Runs idle scans for a second, and fails as soon as the workflow left memory.
     */
    private static void awaitStaysInMemory(AxonConfiguration configuration, String workflowId) {
        var engine = engine(configuration);
        await().during(Duration.ofSeconds(1)).atMost(3, TimeUnit.SECONDS).until(() -> {
            WorkflowEngineHibernationAccess.runIdleScan(engine);
            return inMemory(configuration, workflowId);
        });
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

    /**
     * Waits until the claim of the workflow's segment loaded it into memory, then runs idle scans until it
     * hibernated again.
     */
    private void awaitRestoredAndHibernated(AxonConfiguration configuration, String workflowId) {
        await().atMost(5, TimeUnit.SECONDS)
               .pollInterval(Duration.ofMillis(10))
               .until(() -> inMemory(configuration, workflowId));
        awaitHibernated(configuration, workflowId);
        assertThat(WorkflowEngineHibernationAccess.isHibernated(engine(configuration), workflowId)).isTrue();
    }

    /**
     * Fails as soon as the engine's processor drops one of its segments or reports an error, within a second.
     */
    private static void awaitProcessorKeepsItsSegments(AxonConfiguration configuration) {
        var processor = engineProcessor(configuration);
        await().during(Duration.ofSeconds(1)).atMost(3, TimeUnit.SECONDS).until(() -> {
            var status = processor.processingStatus();
            return status.size() == SEGMENT_COUNT
                    && status.values().stream().noneMatch(EventTrackerStatus::isErrorState);
        });
    }

    private static boolean holdsAnyCheckpoint(AxonConfiguration configuration) {
        var engine = engine(configuration);
        return IntStream.range(0, SEGMENT_COUNT)
                        .mapToObj(segmentId -> new Segment(segmentId, SEGMENT_COUNT - 1))
                        .anyMatch(engine::holdsCheckpoint);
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
     * store would, while streaming keeps working, so the processor keeps handling events. It can also fail only the
     * sourcing of the open waits, which a segment claim loads. It also holds the first
     * append of a given step's events until released, so the workflow waits for that step's STARTED event, and the
     * first sourcing of a given workflow until released, so its wake keeps loading.
     */
    private static final class ControlledStorageEngine implements EventStorageEngine {

        private final EventStorageEngine delegate;
        private final AtomicInteger failedSourcings = new AtomicInteger();
        private final AtomicInteger failedOpenWaitLoads = new AtomicInteger();
        private final CountDownLatch startHeld = new CountDownLatch(1);
        private final CompletableFuture<Void> heldStartReleased = new CompletableFuture<>();
        private final CountDownLatch sourcingHeld = new CountDownLatch(1);
        private final CompletableFuture<Void> heldSourcingReleased = new CompletableFuture<>();
        private volatile boolean failSourcing;
        private volatile boolean failSourcingOfOpenWaits;
        private volatile @Nullable String holdStartOf;
        private volatile @Nullable String holdSourcingOf;

        private ControlledStorageEngine(EventStorageEngine delegate) {
            this.delegate = delegate;
        }

        private void failSourcing(boolean fail) {
            this.failSourcing = fail;
        }

        private int failedSourcings() {
            return failedSourcings.get();
        }

        private void failSourcingOfOpenWaits(boolean fail) {
            this.failSourcingOfOpenWaits = fail;
        }

        private int failedOpenWaitLoads() {
            return failedOpenWaitLoads.get();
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

        private volatile @Nullable String neverCompleteSourcingOf;

        private void holdSourcingOf(String workflowId) {
            this.holdSourcingOf = workflowId;
        }

        private boolean awaitHeldSourcing() throws InterruptedException {
            return sourcingHeld.await(5, TimeUnit.SECONDS);
        }

        private void releaseHeldSourcing() {
            heldSourcingReleased.complete(null);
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

        private volatile boolean failWaitAssociations;
        private final AtomicInteger failedWaitAssociationLoads = new AtomicInteger();

        @Override
        public MessageStream<EventMessage> source(SourcingCondition condition, ProcessingContext processingContext) {
            if (failSourcingOfOpenWaits && sources(condition, WorkflowEventTags.TAG_VALUE_EVENT_TYPE_WAIT_STEP)) {
                failedOpenWaitLoads.incrementAndGet();
                return MessageStream.failed(new IllegalStateException("The open waits cannot be read."));
            }
            if (failWaitAssociations && sources(condition, io.axoniq.framework.workflow.runtime.execution.WorkflowEventTags.TAG_VALUE_EVENT_TYPE_WAIT_STEP)) {
                failedWaitAssociationLoads.incrementAndGet();
                return MessageStream.failed(new IllegalStateException("PROBE: the open waits cannot be read."));
            }
            if (failSourcing) {
                failedSourcings.incrementAndGet();
                return MessageStream.failed(new IllegalStateException("The event store is unreachable."));
            }
            var neverCompleting = neverCompleteSourcingOf;
            if (neverCompleting != null && sources(condition, neverCompleting)) {
                return MessageStream.fromFuture(new CompletableFuture<EventMessage>());
            }
            var workflowId = holdSourcingOf;
            if (workflowId != null && sources(condition, workflowId)) {
                holdSourcingOf = null;
                sourcingHeld.countDown();
                // Blocks the thread that loads the workflow, the way a slow event store would.
                heldSourcingReleased.orTimeout(10, TimeUnit.SECONDS).join();
            }
            return delegate.source(condition, processingContext);
        }

        private static boolean sources(SourcingCondition condition, String tagValue) {
            return condition.criteria()
                            .flatten()
                            .stream()
                            .flatMap(criterion -> criterion.tags().stream())
                            .anyMatch(tag -> tagValue.equals(tag.value()));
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
     * Delegates to a {@link DefaultWorkflowScheduler}. While told to, it holds the next timer that the retry of a
     * failed wake schedules until released, so the retry keeps the lock of its workflow meanwhile. It holds the next
     * timer that a hibernation schedules the same way, so the hibernation keeps the segment lock meanwhile.
     */
    private static final class GatedScheduler implements WorkflowScheduler {

        private final ScheduledThreadPoolExecutor timerExecutor = new ScheduledThreadPoolExecutor(1);
        private final WorkflowScheduler delegate = new DefaultWorkflowScheduler(Clock.systemUTC(), timerExecutor);
        private final CountDownLatch retryWakeHeld = new CountDownLatch(1);
        private final CountDownLatch retryWakeReleased = new CountDownLatch(1);
        private volatile boolean holdRetryWake;
        private final CountDownLatch hibernationHeld = new CountDownLatch(1);
        private final CountDownLatch hibernationReleased = new CountDownLatch(1);
        private volatile boolean holdHibernation;

        private void holdHibernation() {
            holdHibernation = true;
        }

        private boolean holdsHibernation() {
            return hibernationHeld.getCount() == 0;
        }

        private void releaseHeldHibernation() {
            hibernationReleased.countDown();
        }

        private void holdRetryWake() {
            holdRetryWake = true;
        }

        private boolean awaitHeldRetryWake() throws InterruptedException {
            return retryWakeHeld.await(10, TimeUnit.SECONDS);
        }

        private void releaseHeldRetryWake() {
            retryWakeReleased.countDown();
        }

        private void shutdown() {
            releaseHeldRetryWake();
            releaseHeldHibernation();
            timerExecutor.shutdownNow();
        }

        // PROBE: runs once inside the next hibernation, between its safe point check and the stand-in registration.
        private volatile @Nullable Runnable onHibernationTimer;

        @Override
        public ScheduledTask schedule(Instant deadline) {
            var hook = onHibernationTimer;
            if (hook != null && StackWalker.getInstance().walk(
                    frames -> frames.anyMatch(frame -> frame.getMethodName().equals("recordHibernation")))) {
                onHibernationTimer = null;
                hook.run();
            }
            if (holdRetryWake && StackWalker.getInstance().walk(
                    frames -> frames.anyMatch(frame -> frame.getMethodName().equals("retryWake")))) {
                holdRetryWake = false;
                retryWakeHeld.countDown();
                try {
                    retryWakeReleased.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (holdHibernation && StackWalker.getInstance().walk(
                    frames -> frames.anyMatch(frame -> frame.getMethodName().equals("recordHibernation")))) {
                holdHibernation = false;
                hibernationHeld.countDown();
                try {
                    hibernationReleased.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return delegate.schedule(deadline);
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
