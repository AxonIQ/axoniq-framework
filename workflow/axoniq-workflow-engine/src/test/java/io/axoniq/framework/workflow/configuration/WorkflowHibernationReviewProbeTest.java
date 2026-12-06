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
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationAccess;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngineProbeAccess;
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
class WorkflowHibernationReviewProbeTest {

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
    private final GatedScheduler scheduler = new GatedScheduler();
    private final CountDownLatch chargeDone = new CountDownLatch(1);
    private final AtomicInteger flakyChargeAttempts = new AtomicInteger();

    @AfterEach
    void tearDown() {
        chargeDone.countDown();
        storageEngine.releaseHeldStart();
        configurations.forEach(AxonConfiguration::shutdown);
    }


    @Nested
    class Probes {

        /** P1: a wake whose load outlives the restore timeout, on a store that answers late. */
        @Test
        void wakeWhoseLoadCompletesAfterTheRestoreTimeoutStillCompletesTheWorkflow() {
            // given: a sleep of 2 seconds, a restore timeout of 300 ms, a retry interval of 1.5 s, and a store whose
            // next sourcing answers after 1.2 s (once), then is fast again
            hibernationInterval = 1500;
            var configuration = start(true);
            var engine = engine(configuration);
            var workflowId = startWorkflow(configuration, "sleep", "order-1", SLEEP_STEP);
            awaitHibernated(configuration, workflowId);
            WorkflowEngineProbeAccess.restoreTimeout(engine, Duration.ofMillis(300));
            storageEngine.delayNextSourcing(Duration.ofMillis(1200));

            // when: the deadline wake times out, its load completes late, and the retry runs
            await().atMost(6, TimeUnit.SECONDS).until(() -> storageEngine.delayedSourcings() == 1);
            LockSupport.parkNanos(Duration.ofSeconds(5).toNanos());
            WorkflowEngineProbeAccess.restoreTimeout(engine, Duration.ofSeconds(30));

            // then
            var execution = engine.workflowExecutions().stream()
                                  .filter(e -> e.workflowId().equals(workflowId)).findFirst();
            System.out.println("PROBE P1 inMemory=" + execution.isPresent()
                                       + " running=" + execution.map(WorkflowExecution::isRunning).orElse(null)
                                       + " hibernated=" + WorkflowEngineHibernationAccess.isHibernated(engine, workflowId)
                                       + " durableStatus=" + durableState(configuration, workflowId).workflowStatus()
                                       + " sleepStep=" + durableState(configuration, workflowId).getStep(SLEEP_STEP).status());
            assertThat(durableState(configuration, workflowId).workflowStatus())
                    .as("5 s after its 2 s sleep ended, with the store fast again")
                    .isEqualTo(WorkflowStatus.COMPLETED);
        }

        /** P1 control: the same slow sourcing, inside the restore timeout. */
        @Test
        void wakeWhoseLoadIsSlowButInsideTheRestoreTimeoutCompletesTheWorkflow() {
            hibernationInterval = 1500;
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "sleep", "order-1", SLEEP_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.delayNextSourcing(Duration.ofMillis(1200));
            await().atMost(6, TimeUnit.SECONDS).until(() -> storageEngine.delayedSourcings() == 1);
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
        }

        /** P2: the retry of a failed wake replaces the hibernation record while a release waits for the lock. */
        @Test
        void releaseForgetsAHibernatedWorkflowWhoseFailedWakeIsBeingRescheduled() throws Exception {
            // given: a sleep of 2 seconds, and a store that cannot be read when the deadline expires
            hibernationInterval = 3000;
            var configuration = start(true);
            var engine = engine(configuration);
            var workflowId = startWorkflow(configuration, "sleep", "order-1", SLEEP_STEP);
            awaitHibernated(configuration, workflowId);
            scheduler.holdRetryWake();
            storageEngine.failSourcing(true);

            // when: the failed wake is scheduling its retry (it holds the workflow lock), a release of every segment
            // starts and waits for that lock, and then the retry is scheduled
            assertThat(scheduler.awaitRetryWakeHeld()).as("retryWake reached the scheduler").isTrue();
            var release = Thread.ofPlatform().start(() -> IntStream.range(0, SEGMENT_COUNT).forEach(
                    segmentId -> WorkflowEngineProbeAccess.release(engine, new Segment(segmentId, SEGMENT_COUNT - 1))
            ));
            LockSupport.parkNanos(Duration.ofMillis(500).toNanos());
            scheduler.releaseRetryWake();
            release.join(Duration.ofSeconds(10));
            storageEngine.failSourcing(false);
            var hibernatedAfterRelease = WorkflowEngineHibernationAccess.isHibernated(engine, workflowId);
            // the retry fires one interval later
            LockSupport.parkNanos(Duration.ofMillis(4500).toNanos());
            var execution = engine.workflowExecutions().stream()
                                  .filter(e -> e.workflowId().equals(workflowId)).findFirst();
            System.out.println("PROBE P2 hibernatedAfterRelease=" + hibernatedAfterRelease
                                       + " afterRetry: inMemory=" + execution.isPresent()
                                       + " running=" + execution.map(WorkflowExecution::isRunning).orElse(null)
                                       + " hibernated=" + WorkflowEngineHibernationAccess.isHibernated(engine, workflowId)
                                       + " durableStatus=" + durableState(configuration, workflowId).workflowStatus());

            // then
            assertThat(hibernatedAfterRelease)
                    .as("a released segment's hibernated workflows are forgotten on this node")
                    .isFalse();
        }

        /**
         * Adapted from the sketch attack: a release reads the record, waits for the workflow lock, and meanwhile the
         * workflow is hibernated again under the same segment id by a later parking (built by reflection, a state no
         * public API was seen to reach). The release must not drop that later record.
         */
        @Test
        void staleReleaseKeepsTheRecordOfALaterParking() throws Exception {
            // given
            hibernationInterval = 60_000;
            var configuration = start(true);
            var engine = engine(configuration);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            var supportField = WorkflowEngine.class.getDeclaredField("hibernationSupport");
            supportField.setAccessible(true);
            var support = supportField.get(engine);
            var locks = (org.axonframework.common.lock.LockFactory) fieldAny(support, "lockFactory", "locks");
            @SuppressWarnings("unchecked")
            var hibernations = (Map<String, Object>) field(support, "hibernations");
            var older = hibernations.get(workflowId);
            var segmentAccessor = older.getClass().getDeclaredMethod("segment");
            segmentAccessor.setAccessible(true);
            var segment = (Segment) segmentAccessor.invoke(older);
            var scheduler = (io.axoniq.framework.workflow.runtime.execution.WorkflowScheduler) field(support, "scheduler");
            var held = locks.obtainLock(workflowId);
            var releaseMethod = support.getClass().getDeclaredMethod("release", Segment.class);
            releaseMethod.setAccessible(true);
            var release = CompletableFuture.runAsync(() -> {
                try {
                    releaseMethod.invoke(support, segment);
                } catch (ReflectiveOperationException e) {
                    throw new IllegalStateException(e);
                }
            });
            LockSupport.parkNanos(Duration.ofMillis(500).toNanos());

            // when: while the release waits, a later parking replaces the record under the same segment id
            var constructor = older.getClass().getDeclaredConstructors()[0];
            constructor.setAccessible(true);
            var timer = scheduler.schedule(Instant.now().plus(Duration.ofHours(1)));
            var newer = constructor.getParameterCount() == 2
                    ? constructor.newInstance(segment, timer)
                    : constructor.newInstance(segment, timer, new Object());
            hibernations.put(workflowId, newer);
            held.release();
            release.orTimeout(5, TimeUnit.SECONDS).join();

            // then
            var kept = WorkflowEngineHibernationAccess.isHibernated(engine, workflowId);
            System.out.println("PROBE staleRelease laterRecordKept=" + kept);
            assertThat(kept).as("the later parking's record survives a stale release").isTrue();
        }

        /**
         * Adapted from the second sketch attack: the retry of a wake that belonged to an earlier parking runs while
         * the workflow is hibernated again under a later parking with its own deadline timer. The retry must leave
         * that timer alone. On the real path the earlier wake loaded the workflow, its commit then outlived the
         * restore timeout, and a pass hibernated the workflow again before the failure was handled.
         */
        @Test
        void aRetryOfAnEarlierWakeKeepsTheTimerOfALaterParking() throws Exception {
            // given
            hibernationInterval = 60_000;
            var configuration = start(true);
            var engine = engine(configuration);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            var supportField = WorkflowEngine.class.getDeclaredField("hibernationSupport");
            supportField.setAccessible(true);
            var support = supportField.get(engine);
            @SuppressWarnings("unchecked")
            var hibernations = (Map<String, Object>) field(support, "hibernations");
            var later = hibernations.get(workflowId);
            var timerAccessor = later.getClass().getDeclaredMethod("wakeTimer");
            timerAccessor.setAccessible(true);
            var timerBefore = timerAccessor.invoke(later);

            // when: the retry of an earlier parking's failed wake runs
            java.lang.reflect.Method retry;
            var threeArg = java.util.Arrays.stream(support.getClass().getDeclaredMethods())
                                           .filter(m -> m.getName().equals("retryWake") && m.getParameterCount() == 3)
                                           .findFirst();
            if (threeArg.isPresent()) {
                // head bca365b928: retryWake(String, Hibernation, Throwable); the earlier hibernation is another object
                var constructor = later.getClass().getDeclaredConstructors()[0];
                constructor.setAccessible(true);
                var segmentAccessor = later.getClass().getDeclaredMethod("segment");
                segmentAccessor.setAccessible(true);
                var earlierTimer = ((io.axoniq.framework.workflow.runtime.execution.WorkflowScheduler) field(support, "scheduler"))
                        .schedule(Instant.now().plus(Duration.ofHours(1)));
                var earlier = constructor.newInstance(segmentAccessor.invoke(later), earlierTimer);
                retry = threeArg.get();
                retry.setAccessible(true);
                retry.invoke(support, workflowId, earlier, new IllegalStateException("probe: earlier wake failed"));
            } else try {
                retry = support.getClass().getDeclaredMethod("retryWake", String.class, Object.class);
                retry.setAccessible(true);
                retry.invoke(support, workflowId, new Object());
            } catch (NoSuchMethodException e) {
                retry = support.getClass().getDeclaredMethod("retryWake", String.class);
                retry.setAccessible(true);
                retry.invoke(support, workflowId);
            }

            // then
            var timerKept = timerAccessor.invoke(hibernations.get(workflowId)) == timerBefore;
            System.out.println("PROBE retryOfEarlierWake timerKept=" + timerKept);
            assertThat(timerKept).as("the later parking keeps its own deadline timer").isTrue();
        }

        private static Object fieldAny(Object target, String... names) throws ReflectiveOperationException {
            for (var name : names) {
                try {
                    return field(target, name);
                } catch (NoSuchFieldException e) {
                    // try the next name: the field was renamed between heads
                }
            }
            throw new NoSuchFieldException(String.join("/", names));
        }

        private static Object field(Object target, String name) throws ReflectiveOperationException {
            var field = target.getClass().getDeclaredField(name);
            field.setAccessible(true);
            return field.get(target);
        }

        /**
         * Re-review of head bca365b928: the wake's own unit of work fails at commit, the way a transactional unit of
         * work whose commit fails would. The wake started the workflow and forgot its hibernation before that commit.
         */
        @org.junit.jupiter.params.ParameterizedTest
        @org.junit.jupiter.params.provider.ValueSource(strings = {"event", "deadline"})
        void wakeWhoseUnitOfWorkFailsAtCommitStillCompletesTheWorkflow(String trigger) {
            // given
            hibernationInterval = 1500;
            var configuration = start(true);
            var engine = engine(configuration);
            var kind = trigger.equals("event") ? "wait" : "sleep";
            var workflowId = startWorkflow(configuration, kind, "order-1", trigger.equals("event") ? WAIT_STEP : SLEEP_STEP);
            awaitHibernated(configuration, workflowId);
            failNextWakeCommit.set(true);

            // when
            if (trigger.equals("event")) {
                publish(configuration, "paid", "order-1", "");
            }
            await().atMost(10, TimeUnit.SECONDS).until(() -> !failNextWakeCommit.get());
            var completed = false;
            for (int i = 0; i < 80 && !completed; i++) {
                LockSupport.parkNanos(Duration.ofMillis(100).toNanos());
                completed = durableState(configuration, workflowId).workflowStatus() == WorkflowStatus.COMPLETED;
            }

            // then
            var execution = engine.workflowExecutions().stream()
                                  .filter(e -> e.workflowId().equals(workflowId)).findFirst();
            System.out.println("PROBE wakeCommitFails trigger=" + trigger
                                       + " completedWithin8s=" + completed
                                       + " inMemory=" + execution.isPresent()
                                       + " running=" + execution.map(WorkflowExecution::isRunning).orElse(null)
                                       + " hibernated=" + WorkflowEngineHibernationAccess.isHibernated(engine, workflowId)
                                       + " durableStatus=" + durableState(configuration, workflowId).workflowStatus());
            assertThat(completed).as(trigger + " wake whose unit of work failed at commit").isTrue();
        }

        /**
         * F2 real: what the wake's own unit of work still does after its invocation, that is, what its commit could
         * fail on. No fault is injected; the default unit of work factory of the configuration is used.
         */
        @org.junit.jupiter.params.ParameterizedTest
        @org.junit.jupiter.params.provider.ValueSource(strings = {"event", "deadline"})
        void workQueuedInTheWakeUnitOfWorkAfterItsInvocation(String trigger) {
            // given
            hibernationInterval = 1500;
            var configuration = start(true);
            var kind = trigger.equals("event") ? "wait" : "sleep";
            var workflowId = startWorkflow(configuration, kind, "order-1",
                                           trigger.equals("event") ? WAIT_STEP : SLEEP_STEP);
            awaitHibernated(configuration, workflowId);
            wakeWork.clear();

            // when
            if (trigger.equals("event")) {
                publish(configuration, "paid", "order-1", "");
            }
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);

            // then
            System.out.println("PROBE F2-INMEM trigger=" + trigger + " unitOfWorkFactory="
                                       + configuration.getComponent(UnitOfWorkFactory.class).getClass().getSimpleName()
                                       + " transactionManager=" + configuration.getOptionalComponent(
                                               org.axonframework.messaging.core.unitofwork.transaction.TransactionManager.class)
                                                                              .map(tm -> tm.getClass().getSimpleName())
                                       + " wakeAppends=" + storageEngine.wakeAppends
                                       + " queuedAfterInvocation=" + wakeWork);
            assertThat(storageEngine.wakeAppends).as("events appended in the wake's unit of work").isEmpty();
        }

        /** P5: how many hibernated workflows one event wakes, by the kind of wait condition. */
        @org.junit.jupiter.params.ParameterizedTest
        @org.junit.jupiter.params.provider.ValueSource(strings = {"wait", "waitPredicate"})
        void oneEventWakesOnlyTheWorkflowItIsFor(String kind) {
            {
                var configuration = start(true);
                var engine = engine(configuration);
                var orderIds = IntStream.range(0, 10).mapToObj(i -> kind + "-order-" + i).toList();
                var workflowIds = orderIds.stream()
                                          .map(orderId -> startWorkflow(configuration, kind, orderId, WAIT_STEP))
                                          .toList();
                workflowIds.forEach(workflowId -> awaitHibernated(configuration, workflowId));
                var sourcedBefore = storageEngine.sourcings();
                var started = System.nanoTime();

                publish(configuration, "paid", orderIds.getFirst(), "");
                await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(20))
                       .until(() -> engine.workflowExecutions().isEmpty()
                               && !WorkflowEngineHibernationAccess.isHibernated(engine, workflowIds.getFirst())
                               || engine.workflowExecutions().size() >= 9);
                LockSupport.parkNanos(Duration.ofMillis(500).toNanos());
                var inMemory = engine.workflowExecutions().size();
                var stillHibernated = workflowIds.stream()
                                                 .filter(id -> WorkflowEngineHibernationAccess.isHibernated(engine, id))
                                                 .count();
                System.out.println("PROBE P5 kind=" + kind + " hibernatedBefore=10 afterOnePaidEvent: inMemory="
                                           + inMemory + " stillHibernated=" + stillHibernated
                                           + " sourcings=" + (storageEngine.sourcings() - sourcedBefore));
                assertThat(stillHibernated).as("kind " + kind + ": the other 9 workflows stay hibernated").isEqualTo(9);
            }
        }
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
            case "waitPredicate" -> ctx.awaitEvent(waitFor(WAIT_STEP, new EventCondition() {
                @Override
                public java.util.function.BiPredicate<EventMessage, ProcessingContext> predicate() {
                    return (event, context) -> orderId.equals(((Map<?, ?>) event.payload()).get("orderId"));
                }

                @Override
                public QualifiedName qualifiedName() {
                    return new QualifiedName("paid");
                }
            }, Duration.ofMinutes(5)));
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
            var settings = WorkflowHibernationConfiguration.defaults();
            module.withHibernation(hibernationInterval > 0
                                           ? settings.withInterval(java.time.Duration.ofMillis(hibernationInterval))
                                           : settings);
        }
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> storageEngine)
                .registerComponent(TokenStore.class, cfg -> tokenStore)
                .registerComponent(io.axoniq.framework.workflow.runtime.execution.WorkflowScheduler.class,
                                   cfg -> scheduler)
                .registerDecorator(org.axonframework.common.configuration.DecoratorDefinition
                        .forType(org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory.class)
                        .with((cfg, name, delegate) -> new FailingWakeCommitUnitOfWorkFactory(delegate)))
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
    private final AtomicBoolean failNextWakeCommit = new AtomicBoolean();

    /** Marks the processing context of a wake's unit of work, so the storage engine can tell its appends apart. */
    private static final Set<Object> WAKE_CONTEXTS =
            java.util.Collections.newSetFromMap(new java.util.concurrent.ConcurrentHashMap<>());

    private static final org.axonframework.messaging.core.Context.ResourceKey<String> WAKE =
            org.axonframework.messaging.core.Context.ResourceKey.withLabel("probe-wake");

    /** The work each wake's unit of work still had queued after its invocation, one line per action. */
    private final List<String> wakeWork = java.util.Collections.synchronizedList(new ArrayList<>());

    /** Fails the commit of the next unit of work of a wake, once, when {@link #failNextWakeCommit} is set. */
    private final class FailingWakeCommitUnitOfWorkFactory
            implements org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory {

        private final org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory delegate;

        private FailingWakeCommitUnitOfWorkFactory(org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory delegate) {
            this.delegate = delegate;
        }

        @Override
        public org.axonframework.messaging.core.unitofwork.UnitOfWork create(
                String identifier,
                java.util.function.Function<org.axonframework.messaging.core.unitofwork.UnitOfWorkConfiguration,
                        org.axonframework.messaging.core.unitofwork.UnitOfWorkConfiguration> customization) {
            var unitOfWork = delegate.create(identifier, customization);
            if (identifier.startsWith("wake-")) {
                unitOfWork.runOnPreInvocation(ctx -> {
                    ctx.putResource(WAKE, identifier);
                    WAKE_CONTEXTS.add(ctx);
                });
                WakeCommitInspector.recordAfterInvocation(unitOfWork, wakeWork);
            }
            if (identifier.startsWith("wake-") && failNextWakeCommit.compareAndSet(true, false)) {
                unitOfWork.onCommit(ctx -> CompletableFuture.failedFuture(
                        new IllegalStateException("PROBE: the commit of the wake failed")));
            }
            return unitOfWork;
        }
    }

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
        private volatile @Nullable String holdStartOf;

        private ControlledStorageEngine(EventStorageEngine delegate) {
            this.delegate = delegate;
        }

        private final List<String> wakeAppends = java.util.Collections.synchronizedList(new ArrayList<>());
        private final AtomicInteger sourcings = new AtomicInteger();
        private final AtomicInteger delayedSourcings = new AtomicInteger();
        private final java.util.concurrent.atomic.AtomicReference<Duration> delayNext =
                new java.util.concurrent.atomic.AtomicReference<>();

        private void delayNextSourcing(Duration delay) {
            delayNext.set(delay);
        }

        private int delayedSourcings() {
            return delayedSourcings.get();
        }

        private int sourcings() {
            return sourcings.get();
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
            if (processingContext != null && WAKE_CONTEXTS.contains(processingContext)) {
                wakeAppends.add(events.size() + " event(s) in " + processingContext.getResource(WAKE));
            }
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
            sourcings.incrementAndGet();
            var delay = delayNext.getAndSet(null);
            if (delay != null) {
                var delayed = new CompletableFuture<MessageStream<EventMessage>>();
                CompletableFuture.delayedExecutor(delay.toMillis(), TimeUnit.MILLISECONDS).execute(() -> {
                    delayed.complete(delegate.source(condition, processingContext));
                    delayedSourcings.incrementAndGet();
                });
                return org.axonframework.messaging.core.DelayedMessageStream.create(delayed);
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
     * The default scheduler, which can hold the schedule call of WorkflowEngineHibernationSupport.retryWake.
     */
    private static final class GatedScheduler implements io.axoniq.framework.workflow.runtime.execution.WorkflowScheduler {

        private final io.axoniq.framework.workflow.runtime.execution.DefaultWorkflowScheduler delegate =
                new io.axoniq.framework.workflow.runtime.execution.DefaultWorkflowScheduler(
                        java.time.Clock.systemUTC(), new java.util.concurrent.ScheduledThreadPoolExecutor(1));
        private final CountDownLatch held = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);
        private volatile boolean hold;

        private void holdRetryWake() {
            hold = true;
        }

        private boolean awaitRetryWakeHeld() throws InterruptedException {
            return held.await(10, TimeUnit.SECONDS);
        }

        private void releaseRetryWake() {
            released.countDown();
        }

        @Override
        public ScheduledTask schedule(Instant deadline) {
            if (hold && StackWalker.getInstance().walk(
                    frames -> frames.anyMatch(frame -> frame.getMethodName().equals("retryWake")))) {
                hold = false;
                held.countDown();
                try {
                    released.await(10, TimeUnit.SECONDS);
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
