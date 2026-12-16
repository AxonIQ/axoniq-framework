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
import io.axoniq.framework.workflow.runtime.execution.HibernationProbeBridge;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationAccess;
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
class WorkflowConfigurerHibernationReviewProbeTest {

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
    private final CountDownLatch chargeDone = new CountDownLatch(1);
    private final AtomicInteger flakyChargeAttempts = new AtomicInteger();
    private final AtomicInteger compensations = new AtomicInteger();

    @AfterEach
    void tearDown() {
        chargeDone.countDown();
        storageEngine.releaseHeldStart();
        configurations.forEach(AxonConfiguration::shutdown);
    }

    @Nested
    class StuckWorkflowRecovery {

        @Test
        void staysStuckWithoutARelease() {
            // given
            var configuration = start(true);
            var workflowId = stuckWorkflow(configuration);

            // when: 20 seconds pass, with hibernation passes running
            var engine = engine(configuration);
            var until = System.nanoTime() + Duration.ofSeconds(20).toNanos();
            while (System.nanoTime() < until) {
                WorkflowEngineHibernationAccess.runIdleScan(engine);
                LockSupport.parkNanos(Duration.ofMillis(500).toNanos());
            }

            // then
            reportStuck("noRelease20s", configuration, workflowId);
        }

        @Test
        void loosesAnEventThatArrivesWhileStuckAndRecoversOnARelease() {
            // given
            var configuration = start(true);
            var workflowId = stuckWorkflow(configuration);

            // when: the awaited event arrives while the workflow is stuck, then the segments are released
            publish(configuration, "paid", "order-1", "");
            LockSupport.parkNanos(Duration.ofSeconds(2).toNanos());
            var released = System.nanoTime();
            releaseAllSegments(configuration);

            // then: the sleep times out after the claim; the event that arrived while stuck is gone, a new one
            // completes the workflow
            var recoveredIn = awaitSleepTimedOut(configuration, workflowId, released);
            LockSupport.parkNanos(Duration.ofSeconds(3).toNanos());
            var afterRecovery = durableState(configuration, workflowId);
            System.out.println("PROBE-STUCK eventWhileStuckThenRelease recoveredInMs=" + recoveredIn
                                       + " status=" + afterRecovery.workflowStatus()
                                       + " waitStep=" + stepStatus(afterRecovery, WAIT_STEP));
            publish(configuration, "paid", "order-1", "");
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
            System.out.println("PROBE-STUCK eventWhileStuckThenRelease secondPaid status=COMPLETED");
        }

        @Test
        void recoversOnAReleaseAndClaim() {
            var configuration = start(true);
            var workflowId = stuckWorkflow(configuration);
            var released = System.nanoTime();
            releaseAllSegments(configuration);
            recovered("releaseAndClaim", configuration, workflowId, released);
        }

        @Test
        void recoversOnASplit() {
            var configuration = start(true);
            var workflowId = stuckWorkflow(configuration);
            var processor = engineProcessor(configuration);
            var split = System.nanoTime();
            for (int segment = 0; segment < SEGMENT_COUNT; segment++) {
                processor.splitSegment(segment).orTimeout(10, TimeUnit.SECONDS).join();
            }
            recovered("split", configuration, workflowId, split);
        }

        @Test
        void recoversOnARestart() {
            var stopped = start(true);
            var workflowId = stuckWorkflow(stopped);
            var restartedAt = System.nanoTime();
            stopped.shutdown();
            var restarted = start(true);
            recovered("restart", restarted, workflowId, restartedAt);
        }

        private void recovered(String row, AxonConfiguration configuration, String workflowId, long since) {
            var recoveredIn = awaitSleepTimedOut(configuration, workflowId, since);
            try {
                await().atMost(20, TimeUnit.SECONDS).ignoreExceptions().until(
                        () -> durableState(configuration, workflowId).getStep(WAIT_STEP).status() == StepStatus.STARTED);
            } catch (org.awaitility.core.ConditionTimeoutException e) {
                var engine = engine(configuration);
                fail("%s: sleep timed out after %s ms, but the wait did not start within 20 s: status %s, in memory %s,"
                             + " held but not running %s, hibernated %s",
                     row, recoveredIn, durableState(configuration, workflowId).workflowStatus(),
                     inMemory(configuration, workflowId), HibernationProbeBridge.isHeldButNotRunning(engine, workflowId),
                     WorkflowEngineHibernationAccess.isHibernated(engine, workflowId));
            }
            await().atMost(10, TimeUnit.SECONDS).ignoreExceptions().until(() -> {
                publish(configuration, "paid", "order-1", "");
                return true;
            });
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
            System.out.println("PROBE-STUCK " + row + " recoveredInMs=" + recoveredIn
                                       + " then paid: status=COMPLETED");
        }

        private long awaitSleepTimedOut(AxonConfiguration configuration, String workflowId, long since) {
            await().atMost(30, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(100)).ignoreExceptions()
                   .until(() -> durableState(configuration, workflowId).getStep(SLEEP_STEP).status()
                           == StepStatus.TIMED_OUT);
            return Duration.ofNanos(System.nanoTime() - since).toMillis();
        }

        /**
         * Starts a workflow that sleeps 2 seconds and then waits for its payment, lets it hibernate, and makes the
         * deadline wake's read answer after the restore timeout, so the workflow is stuck: held in memory, not running.
         */
        private String stuckWorkflow(AxonConfiguration configuration) {
            hibernationInterval = 60_000;
            var engine = engine(configuration);
            HibernationProbeBridge.setRestoreTimeout(engine, Duration.ofMillis(300));
            var workflowId = startWorkflow(configuration, "sleepThenWait", "order-1", SLEEP_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.delayOnce = true;
            storageEngine.sourcingDelayMillis = 800;
            await().atMost(10, TimeUnit.SECONDS)
                   .until(() -> HibernationProbeBridge.isHeldButNotRunning(engine, workflowId));
            return workflowId;
        }

        private void reportStuck(String row, AxonConfiguration configuration, String workflowId) {
            var engine = engine(configuration);
            var state = durableState(configuration, workflowId);
            System.out.println("PROBE-STUCK " + row + " heldButNotRunning="
                                       + HibernationProbeBridge.isHeldButNotRunning(engine, workflowId)
                                       + " status=" + state.workflowStatus()
                                       + " sleepStep=" + stepStatus(state, SLEEP_STEP));
        }

        private String stepStatus(EventSourcedWorkflowState state, String step) {
            var found = state.getStep(step);
            return found == null ? "absent" : String.valueOf(found.status());
        }
    }

    @Nested
    class LateWakeLoad {

        @RepeatedTest(3)
        void deadlineWakeWhoseLoadOutlivesTheRestoreTimeoutStillTimesOutTheWait() {
            // given: a hibernated sleep of 2 seconds, a restore timeout of 300 ms, and a retry after 3 seconds
            hibernationInterval = 3000;
            var configuration = start(true);
            var engine = engine(configuration);
            HibernationProbeBridge.setRestoreTimeout(engine, Duration.ofMillis(300));
            var workflowId = startWorkflow(configuration, "sleep", "order-1", SLEEP_STEP);
            awaitHibernated(configuration, workflowId);

            // when: the event store answers the deadline wake after 800 ms, so the wake times out and its load
            // still finishes, before the retry
            storageEngine.sourcingDelayMillis = 800;
            await().atMost(5, TimeUnit.SECONDS).until(() -> storageEngine.delayedSourcings.get() > 0);
            LockSupport.parkNanos(Duration.ofMillis(1500).toNanos());
            storageEngine.sourcingDelayMillis = 0;

            // then
            assertCompletes(configuration, workflowId, Duration.ofSeconds(12));
        }

        @Test
        void deadlineWakeWhoseLoadIsSlowButWithinTheRestoreTimeoutTimesOutTheWait() {
            // given: the control: the same, with a restore timeout of 2 seconds
            hibernationInterval = 3000;
            var configuration = start(true);
            var engine = engine(configuration);
            HibernationProbeBridge.setRestoreTimeout(engine, Duration.ofSeconds(2));
            var workflowId = startWorkflow(configuration, "sleep", "order-1", SLEEP_STEP);
            awaitHibernated(configuration, workflowId);

            // when: the event store answers after 800 ms, inside the restore timeout
            storageEngine.sourcingDelayMillis = 800;
            await().atMost(5, TimeUnit.SECONDS).until(() -> storageEngine.delayedSourcings.get() > 0);
            LockSupport.parkNanos(Duration.ofMillis(1500).toNanos());
            storageEngine.sourcingDelayMillis = 0;

            // then
            assertCompletes(configuration, workflowId, Duration.ofSeconds(12));
        }

        @RepeatedTest(3)
        void eventWakeWhoseLoadOutlivesTheRestoreTimeoutStillCompletesTheWorkflow() {
            // given
            hibernationInterval = 3000;
            var configuration = start(true);
            var engine = engine(configuration);
            HibernationProbeBridge.setRestoreTimeout(engine, Duration.ofMillis(300));
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);

            // when: the event store answers the wake by the awaited event after 800 ms, and later reads at normal
            // speed, so the claim that follows the failed event is not slowed down as well
            storageEngine.delayOnce = true;
            storageEngine.sourcingDelayMillis = 800;
            publish(configuration, "paid", "order-1", "");
            await().atMost(5, TimeUnit.SECONDS).until(() -> storageEngine.delayedSourcings.get() > 0);
            LockSupport.parkNanos(Duration.ofMillis(1500).toNanos());
            storageEngine.sourcingDelayMillis = 0;

            // then
            assertCompletes(configuration, workflowId, Duration.ofSeconds(15));
        }

        private void assertCompletes(AxonConfiguration configuration, String workflowId, Duration within) {
            var engine = engine(configuration);
            try {
                await().atMost(within).ignoreExceptions().until(
                        () -> durableState(configuration, workflowId).workflowStatus() == WorkflowStatus.COMPLETED
                );
            } catch (org.awaitility.core.ConditionTimeoutException e) {
                fail("Workflow %s did not complete within %s: durable status %s, held in memory but not running %s, "
                             + "hibernated %s, context of the held execution [%s], claim releases %s",
                     workflowId, within, durableState(configuration, workflowId).workflowStatus(),
                     HibernationProbeBridge.isHeldButNotRunning(engine, workflowId),
                     WorkflowEngineHibernationAccess.isHibernated(engine, workflowId),
                     HibernationProbeBridge.contextOf(engine, workflowId), claimReleases.get());
            }
        }
    }

    @Nested
    class SplitWithTheNewHalfOnAnotherNode {

        @Test
        void forgetsTheHibernatedWorkflowsTheNewHalfOwns() {
            // given: node A holds both segments and cannot claim a third, its workflows hibernated, and node B runs
            maxClaimedSegments = 2;
            var nodeA = start(true, true);
            var processorA = engineProcessor(nodeA);
            awaitSegments(processorA, Set.of(0, 1));
            var workflowIds = startHibernated(nodeA, "wait");
            var moved = movedToSegmentTwo(workflowIds);
            var nodeB = start(true, true);

            // when: A splits segment 0 into 0 and 2, and B claims segment 2
            assertThat(processorA.splitSegment(0).orTimeout(5, TimeUnit.SECONDS).join()).isTrue();
            awaitSegmentTwoOn(engineProcessor(nodeB), processorA);

            // then: A no longer keeps the workflows that segment 2 owns hibernated
            var engineA = engine(nodeA);
            assertThat(moved).as("moved %s of %s", moved, workflowIds)
                             .noneMatch(workflowId -> WorkflowEngineHibernationAccess.isHibernated(engineA,
                                                                                                    workflowId));
        }

        @Test
        void doesNotWakeTheWorkflowsOfTheNewHalfOnTheOldNodeAtTheirDeadline() {
            // given
            maxClaimedSegments = 2;
            var nodeA = start(true, true);
            var processorA = engineProcessor(nodeA);
            awaitSegments(processorA, Set.of(0, 1));
            var workflowIds = startHibernated(nodeA, "sleepLong");
            var moved = movedToSegmentTwo(workflowIds);
            var nodeB = start(true, true);

            // when: segment 2 moves to B, and the 8 second sleeps expire
            assertThat(processorA.splitSegment(0).orTimeout(5, TimeUnit.SECONDS).join()).isTrue();
            awaitSegmentTwoOn(engineProcessor(nodeB), processorA);
            var wokenOnA = new java.util.concurrent.ConcurrentSkipListSet<String>();
            await().pollInterval(Duration.ofMillis(20)).atMost(20, TimeUnit.SECONDS).until(() -> {
                moved.stream().filter(workflowId -> inMemory(nodeA, workflowId)).forEach(wokenOnA::add);
                return moved.stream().allMatch(workflowId -> {
                    try {
                        return durableState(nodeA, workflowId).workflowStatus().isTerminal();
                    } catch (RuntimeException e) {
                        return false;
                    }
                });
            });
            LockSupport.parkNanos(Duration.ofSeconds(1).toNanos());
            moved.stream().filter(workflowId -> inMemory(nodeA, workflowId)).forEach(wokenOnA::add);

            // then: only B, which owns segment 2, ran them
            var statuses = moved.stream()
                                .collect(java.util.stream.Collectors.toMap(
                                        workflowId -> workflowId,
                                        workflowId -> durableState(nodeA, workflowId).workflowStatus()
                                ));
            assertThat(wokenOnA).as("statuses %s", statuses).isEmpty();
        }

        private static void awaitSegmentTwoOn(PooledStreamingEventProcessor nodeB, PooledStreamingEventProcessor nodeA) {
            try {
                await().atMost(10, TimeUnit.SECONDS).until(() -> nodeB.processingStatus().containsKey(2)
                        && !nodeA.processingStatus().containsKey(2));
            } catch (org.awaitility.core.ConditionTimeoutException e) {
                fail("Segment 2 did not move to node B: A holds %s, B holds %s",
                     nodeA.processingStatus().keySet(), nodeB.processingStatus().keySet());
            }
        }

        private List<String> startHibernated(AxonConfiguration configuration, String kind) {
            var workflowIds = IntStream.rangeClosed(1, 8).mapToObj(i -> "order-" + i).toList();
            workflowIds.forEach(workflowId -> {
                publish(configuration, "start", workflowId, kind);
                awaitStepStarted(configuration, workflowId, "sleepLong".equals(kind) ? SLEEP_STEP : WAIT_STEP);
            });
            workflowIds.forEach(workflowId -> awaitHibernated(configuration, workflowId));
            return workflowIds;
        }

        private List<String> movedToSegmentTwo(List<String> workflowIds) {
            var moved = workflowIds.stream()
                                   .filter(workflowId -> HibernationProbeBridge.ownedBy(new Segment(2, 3), workflowId))
                                   .toList();
            assertThat(moved).isNotEmpty();
            return moved;
        }
    }

    @Nested
    class BodyCatchingStepFailedException {

        @Test
        void runsItsCatchBlockButRecordsNoCompensationWhenItsWorkflowHibernates() {
            // given: a body that compensates when the wait for its payment throws a StepFailedException
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "catchStepFailed", "order-1", WAIT_STEP);

            // when
            awaitHibernated(configuration, workflowId);
            LockSupport.parkNanos(Duration.ofSeconds(2).toNanos());

            // then: the catch block ran on the stopped execution, and its compensation step was not recorded
            assertThat(compensations.get()).isEqualTo(1);
            assertThat(durableState(configuration, workflowId).getStep("compensate")).isNull();
        }

        @Test
        void runsItsCatchBlockButRecordsNoCompensationWhenItsSegmentIsReleasedWithoutHibernation() {
            // given: the same body, on a node without hibernation
            var configuration = start(false);
            var workflowId = startWorkflow(configuration, "catchStepFailed", "order-1", WAIT_STEP);

            // when: the segment is released, which stops the body the same way
            releaseAllSegments(configuration);
            LockSupport.parkNanos(Duration.ofSeconds(2).toNanos());

            // then: the same as a hibernation, which only makes it happen at every pass instead of at a release
            assertThat(compensations.get()).isEqualTo(1);
            assertThat(durableState(configuration, workflowId).getStep("compensate")).isNull();
        }
    }

    private static void awaitSegments(PooledStreamingEventProcessor processor, Set<Integer> segmentIds) {
        await().atMost(10, TimeUnit.SECONDS)
               .until(() -> processor.processingStatus().keySet().equals(segmentIds));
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
            case "sleepLong" -> ctx.waitForEvent(sleep(Duration.ofSeconds(8))).await();
            case "sleepThenWait" -> {
                ctx.waitForEvent(sleep(Duration.ofSeconds(2))).await();
                ctx.awaitEvent(paidOrder(orderId));
            }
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
            // left out otherwise, so the disabled case runs on the default
            var settings = WorkflowHibernationConfiguration.defaults();
            module.withHibernation(hibernationInterval > 0
                                           ? WorkflowHibernationConfiguration.builder().idleScanInterval(java.time.Duration.ofMillis(hibernationInterval)).awakenRetryInterval(java.time.Duration.ofMillis(hibernationInterval)).build()
                                           : settings);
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
     * Runs hibernation passes until the workflow left memory. A pass that finds the workflow before it is safe, for
     * example before it received its own STARTED event, is dropped, so a later pass hibernates it.
     */
    private void awaitHibernated(AxonConfiguration configuration, String workflowId) {
        var engine = engine(configuration);
        await().atMost(5, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(50)).until(() -> {
            WorkflowEngineHibernationAccess.runIdleScan(engine);
            return !inMemory(configuration, workflowId);
        });
    }

    /**
     * Runs hibernation passes for a second, and fails as soon as the workflow left memory.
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
     * Waits until the claim of the workflow's segment loaded it into memory, then runs hibernation passes until it
     * hibernated again.
     */
    private void awaitRestoredAndHibernated(AxonConfiguration configuration, String workflowId) {
        await().atMost(5, TimeUnit.SECONDS)
               .pollInterval(Duration.ofMillis(10))
               .until(() -> inMemory(configuration, workflowId));
        awaitHibernated(configuration, workflowId);
        assertThat(WorkflowEngineHibernationAccess.isHibernated(engine(configuration), workflowId)).isTrue();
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
        private volatile long sourcingDelayMillis;
        // Delays only the next sourcing, so a claim after a failed event wake reads at normal speed.
        private volatile boolean delayOnce;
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
            if (delay > 0 && delayOnce) {
                sourcingDelayMillis = 0;
            }
            if (delay > 0) {
                delayedSourcings.incrementAndGet();
                return new DelayedStream<>(delegate.source(condition, processingContext), delay);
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
