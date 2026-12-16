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
import io.axoniq.framework.workflow.dsl.api.StepWaitInfo;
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
import org.junit.jupiter.params.*;
import org.junit.jupiter.params.provider.*;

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
import java.util.stream.Stream;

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
class WorkflowHibernationRecoveryBoundaryTest {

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
    private final CountDownLatch chargeDone = new CountDownLatch(1);
    private final AtomicInteger flakyChargeAttempts = new AtomicInteger();
    // The timeout of the wait of a "timedWait" workflow.
    private Duration waitTimeout = Duration.ofSeconds(3);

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
    class RecoveryBoundaries {
        @Test
        void residentCancellationDoesNotReadAnUnrelatedHibernatedWorkflow() throws Exception {
            // given
            var configuration = start(!Boolean.getBoolean("probe.base"));
            var resident = startWorkflow(configuration, "anyMatchWaitAndExecute", "busy", EXECUTE_STEP);
            var unrelated = startWorkflow(configuration, "wait", "idle", WAIT_STEP);
            if (!Boolean.getBoolean("probe.base")) {
                awaitHibernated(configuration, unrelated);
            }
            assertThat(inMemory(configuration, resident)).isTrue();
            storageEngine.failSourcingOf = unrelated;
            Throwable failure = null;
            // when
            try {
                find(configuration, WorkflowManager.class).orElseThrow()
                    .findMany(WorkflowStateQuery.byWorkflowId(resident)).requestWorkflowCancellation(null)
                    .get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                failure = e;
            } finally {
                storageEngine.failSourcingOf = null;
            }
            // then
            System.out.println("REREVIEW unrelatedHibernationCancellation failure=" + failure);
            assertThat(failure).as("an unrelated hibernation must not prevent resident cancellation").isNull();
            awaitWorkflowStatus(configuration, resident, WorkflowStatus.CANCELLED);
        }

        @Test
        void residentCancellationWhileEveryReadFails() throws Exception {
            // given
            var configuration = start(!Boolean.getBoolean("probe.base"));
            var resident = startWorkflow(configuration, "anyMatchWaitAndExecute", "busy", EXECUTE_STEP);
            var unrelated = startWorkflow(configuration, "wait", "idle", WAIT_STEP);
            if (!Boolean.getBoolean("probe.base")) {
                awaitHibernated(configuration, unrelated);
            }
            assertThat(inMemory(configuration, resident)).isTrue();
            storageEngine.failSourcing(true);
            Throwable failure = null;
            // when
            try {
                find(configuration, WorkflowManager.class).orElseThrow()
                    .findMany(WorkflowStateQuery.byWorkflowId(resident)).requestWorkflowCancellation(null)
                    .get(5, TimeUnit.SECONDS);
            } catch (Exception e) {
                failure = e;
            } finally {
                storageEngine.failSourcing(false);
            }
            // then
            System.out.println("REREVIEW allReadsCancellation failure=" + failure);
            assertThat(failure).as("an unrelated hibernation must not prevent resident cancellation").isNull();
            awaitWorkflowStatus(configuration, resident, WorkflowStatus.CANCELLED);
        }

        @Test
        void oneFailedReadHalfASecondBeforeTheDeadline() throws Exception {
            // given
            var configuration = start(!Boolean.getBoolean("probe.base"));
            var workflowId = startWorkflow(configuration, "shortWait", "order-1", WAIT_STEP);
            if (!Boolean.getBoolean("probe.base")) {
                awaitHibernated(configuration, workflowId);
            }
            var before = durableState(configuration, workflowId).getStep(WAIT_STEP).timestamp();
            Thread.sleep(Math.max(0, 2500 - Duration.between(before, Instant.now()).toMillis()));
            storageEngine.failSourcing(true);
            // when
            publish(configuration, "paid", "order-1", "");
            var publishedAt = Duration.between(before, Instant.now()).toMillis();
            if (!Boolean.getBoolean("probe.base")) {
                await().atMost(2, TimeUnit.SECONDS).until(() -> storageEngine.failedSourcings() > 0);
            }
            storageEngine.failSourcing(false);
            // then
            await().atMost(10, TimeUnit.SECONDS).until(() -> durableState(configuration, workflowId).getStep(WAIT_STEP).status().isTerminal());
            var status = durableState(configuration, workflowId).getStep(WAIT_STEP).status();
            System.out.println("REREVIEW oneFailedRead paymentPublishedMillisAfterStart=" + publishedAt
                               + " failedReads=" + storageEngine.failedSourcings() + " stepStatus=" + status);
            assertThat(status).isEqualTo(StepStatus.COMPLETED);
        }

        @Test
        void eventReceivedBeforeDeadlineSurvivesRecoveryAfterDeadline() throws Exception {
            // given
            hibernationInterval = 500;
            var configuration = start(!Boolean.getBoolean("probe.base"));
            var workflowId = startWorkflow(configuration, "shortWait", "order-1", WAIT_STEP);
            if (!Boolean.getBoolean("probe.base")) {
                awaitHibernated(configuration, workflowId);
            }
            var before = durableState(configuration, workflowId).getStep(WAIT_STEP).timestamp();
            storageEngine.failSourcing(true);
            // when
            publish(configuration, "paid", "order-1", "");
            System.out.println("REREVIEW paymentPublishedMillisAfterStart="
                               + Duration.between(before, Instant.now()).toMillis());
            if (!Boolean.getBoolean("probe.base")) {
                await().atMost(2, TimeUnit.SECONDS).until(() -> storageEngine.failedSourcings() > 0);
                assertThat(holdsAnyCheckpoint(configuration)).isTrue();
            }
            Thread.sleep(3500);
            storageEngine.failSourcing(false);
            // then
            await().atMost(10, TimeUnit.SECONDS).until(() -> durableState(configuration, workflowId).getStep(WAIT_STEP).status().isTerminal());
            var status = durableState(configuration, workflowId).getStep(WAIT_STEP).status();
            System.out.println("REREVIEW eventBeforeDeadline stepStatus=" + status);
            assertThat(status).as("payment arrived before the deadline and was retained for retry")
                              .isEqualTo(StepStatus.COMPLETED);
        }

        @Test
        void asynchronousLoadFinishingAfterTimeoutDoesNotInstallAnUnstartedExecution() throws Exception {
            // given
            hibernationInterval = 1200;
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);
            var timeout = WorkflowEngine.class.getDeclaredField("restoreTimeout");
            timeout.setAccessible(true);
            timeout.set(engine(configuration), Duration.ofMillis(200));
            storageEngine.holdSourcingOf(workflowId);
            storageEngine.asyncHold = true;
            // when
            publish(configuration, "paid", "order-1", "");
            assertThat(storageEngine.awaitHeldSourcing()).isTrue();
            Thread.sleep(500);
            storageEngine.releaseHeldSourcing();
            // then
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
            assertThat(WorkflowEngineHibernationAccess.isHibernated(engine(configuration), workflowId)).isFalse();
            System.out.println("REREVIEW lateAsyncRead completed=true");
        }

        @Test
        void queuedEventsSurviveSplitDuringWake() throws Exception {
            // given
            var configuration = start(true, true);
            publish(configuration, "start", "order-1", "waitThenWait");
            String workflowId = "order-1";
            awaitStepStarted(configuration, workflowId, WAIT_STEP);
            awaitStepStarted(configuration, workflowId, SHIP_STEP);
            awaitHibernated(configuration, workflowId);
            storageEngine.holdSourcingOf(workflowId);
            publish(configuration, "paid", "order-1", "");
            assertThat(storageEngine.awaitHeldSourcing()).isTrue();
            publish(configuration, "shipped", "order-1", "");
            // when
            var processor = engineProcessor(configuration);
            for (int segment : new ArrayList<>(processor.processingStatus().keySet())) {
                assertThat(processor.splitSegment(segment).orTimeout(5, TimeUnit.SECONDS).join()).isTrue();
            }
            storageEngine.releaseHeldSourcing();
            // then
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);
            assertThat(WorkflowEngineHibernationAccess.isHibernated(engine(configuration), workflowId)).isFalse();
            System.out.println("REREVIEW splitDuringWake completed=true");
        }
    }

    /**
     * Measures how close to the deadline of a wait an awaited event may arrive and still complete the wait, while the
     * workflow is hibernated: with every read slow but successful, with one failed read, and with a read outage that
     * starts when the event is published.
     */
    @Nested
    class DeadlineWindow {

        static Stream<Arguments> slowWakeCases() {
            var cases = new ArrayList<Arguments>();
            for (boolean hibernation : new boolean[]{true, false}) {
                for (long beforeDeadline : new long[]{5, 20, 50, 100, 500}) {
                    for (long readLatency : new long[]{0, 20, 100, 500}) {
                        for (int run = 1; run <= 3; run++) {
                            cases.add(Arguments.of(hibernation, beforeDeadline, readLatency, run));
                        }
                    }
                }
            }
            return cases.stream();
        }

        @ParameterizedTest(name = "hibernation={0} d={1} L={2} run={3}")
        @MethodSource("slowWakeCases")
        void slowButSuccessfulWake(boolean hibernation, long beforeDeadline, long readLatency, int run) {
            // given
            var configuration = start(hibernation);
            var workflowId = startWorkflow(configuration, "timedWait", "order-1", WAIT_STEP);
            if (hibernation) {
                awaitHibernated(configuration, workflowId);
            }
            var deadline = deadline(configuration, workflowId);
            storageEngine.delaySourcingOf = workflowId;
            storageEngine.sourceDelayMillis = readLatency;
            // when
            var publishedAt = publishAt(configuration, deadline.minusMillis(beforeDeadline));
            // then
            var step = awaitTerminalStep(configuration, workflowId);
            System.out.println("WINDOW slowWake hibernation=" + hibernation + " d=" + beforeDeadline
                               + " L=" + readLatency + " run=" + run
                               + " publishedBeforeDeadlineMs=" + Duration.between(publishedAt, deadline).toMillis()
                               + " stepStatus=" + step.status()
                               + " endedAfterDeadlineMs=" + Duration.between(deadline, step.timestamp()).toMillis());
            assertThat(step.status().isTerminal()).isTrue();
        }

        static Stream<Arguments> oneFailedReadCases() {
            var cases = new ArrayList<Arguments>();
            for (boolean hibernation : new boolean[]{true, false}) {
                for (long beforeDeadline : new long[]{800, 950, 1050, 1200}) {
                    for (int run = 1; run <= 3; run++) {
                        cases.add(Arguments.of(hibernation, beforeDeadline, run));
                    }
                }
            }
            return cases.stream();
        }

        @ParameterizedTest(name = "hibernation={0} d={1} run={2}")
        @MethodSource("oneFailedReadCases")
        void oneFailedRead(boolean hibernation, long beforeDeadline, int run) {
            // given
            var configuration = start(hibernation);
            var workflowId = startWorkflow(configuration, "timedWait", "order-1", WAIT_STEP);
            if (hibernation) {
                awaitHibernated(configuration, workflowId);
            }
            var deadline = deadline(configuration, workflowId);
            storageEngine.failNextSourcingsOf = workflowId;
            storageEngine.failNextSourcings.set(1);
            // when
            var publishedAt = publishAt(configuration, deadline.minusMillis(beforeDeadline));
            // then
            var step = awaitTerminalStep(configuration, workflowId);
            System.out.println("WINDOW oneFailedRead hibernation=" + hibernation + " d=" + beforeDeadline
                               + " run=" + run
                               + " publishedBeforeDeadlineMs=" + Duration.between(publishedAt, deadline).toMillis()
                               + " failedReads=" + storageEngine.failedSourcings()
                               + " stepStatus=" + step.status()
                               + " endedAfterDeadlineMs=" + Duration.between(deadline, step.timestamp()).toMillis());
            assertThat(step.status().isTerminal()).isTrue();
        }

        static Stream<Arguments> outageCases() {
            return Stream.of(
                    Arguments.of(true, 5, 10, 6500L, 1), Arguments.of(true, 5, 10, 6500L, 2),
                    Arguments.of(true, 5, 10, 6500L, 3),
                    Arguments.of(true, 5, 10, 7500L, 1), Arguments.of(true, 5, 10, 7500L, 2),
                    Arguments.of(true, 5, 10, 7500L, 3),
                    Arguments.of(false, 5, 10, 6500L, 1),
                    Arguments.of(true, 30, 40, 30500L, 1), Arguments.of(true, 30, 40, 30500L, 2),
                    Arguments.of(true, 30, 40, 30500L, 3),
                    Arguments.of(true, 30, 40, 31500L, 1), Arguments.of(true, 30, 40, 31500L, 2),
                    Arguments.of(true, 30, 40, 31500L, 3),
                    Arguments.of(false, 30, 40, 30500L, 1)
            );
        }

        @ParameterizedTest(name = "hibernation={0} outage={1}s wait={2}s d={3} run={4}")
        @MethodSource("outageCases")
        void readOutageStartingAtTheEvent(boolean hibernation, int outageSeconds, int waitSeconds,
                                          long beforeDeadline, int run) {
            // given
            waitTimeout = Duration.ofSeconds(waitSeconds);
            var configuration = start(hibernation);
            var workflowId = startWorkflow(configuration, "timedWait", "order-1", WAIT_STEP);
            if (hibernation) {
                awaitHibernated(configuration, workflowId);
            }
            var deadline = deadline(configuration, workflowId);
            var publishAt = deadline.minusMillis(beforeDeadline);
            sleepUntil(publishAt.minusMillis(5));
            storageEngine.failSourcingOf = workflowId;
            // when
            var publishedAt = publishAt(configuration, publishAt);
            sleepUntil(publishedAt.plusSeconds(outageSeconds));
            storageEngine.failSourcingOf = null;
            // then
            var step = awaitTerminalStep(configuration, workflowId);
            System.out.println("WINDOW outage hibernation=" + hibernation + " outageSeconds=" + outageSeconds
                               + " d=" + beforeDeadline + " run=" + run
                               + " publishedBeforeDeadlineMs=" + Duration.between(publishedAt, deadline).toMillis()
                               + " failedReads=" + storageEngine.failedSourcings()
                               + " stepStatus=" + step.status()
                               + " endedAfterDeadlineMs=" + Duration.between(deadline, step.timestamp()).toMillis());
            assertThat(step.status().isTerminal()).isTrue();
        }

        /**
         * Returns the deadline the wait stored in its STARTED event, the instant {@code WaitForDelegate} compares the
         * clock with.
         */
        private Instant deadline(AxonConfiguration configuration, String workflowId) {
            var started = durableState(configuration, workflowId).getStep(WAIT_STEP);
            if (started.result() instanceof StepWaitInfo info) {
                return info.timeoutTime();
            }
            if (started.result() instanceof Map<?, ?> map && map.get("timeoutTime") != null) {
                return Instant.parse(String.valueOf(map.get("timeoutTime")));
            }
            System.out.println("WINDOW deadlineFallback resultType="
                               + (started.result() == null ? null : started.result().getClass().getName()));
            return started.timestamp().plus(waitTimeout);
        }

        /**
         * Publishes the awaited event at the given instant, and returns the instant the publication started.
         */
        private Instant publishAt(AxonConfiguration configuration, Instant at) {
            sleepUntil(at);
            var publishedAt = Instant.now();
            publish(configuration, "paid", "order-1", "");
            return publishedAt;
        }

        private static void sleepUntil(Instant at) {
            long remaining;
            while ((remaining = Duration.between(Instant.now(), at).toNanos()) > 0) {
                LockSupport.parkNanos(Math.min(remaining, 200_000));
            }
        }

        private io.axoniq.framework.workflow.dsl.api.WorkflowStep awaitTerminalStep(AxonConfiguration configuration,
                                                                                    String workflowId) {
            await().atMost(200, TimeUnit.SECONDS)
                   .pollInterval(Duration.ofMillis(100))
                   .ignoreExceptions()
                   .until(() -> durableState(configuration, workflowId).getStep(WAIT_STEP).status().isTerminal());
            storageEngine.sourceDelayMillis = 0;
            return durableState(configuration, workflowId).getStep(WAIT_STEP);
        }
    }

    private void body(HibernationContext ctx) {
        var orderId = String.valueOf(ctx.workflowPayload().get("orderId"));
        switch (String.valueOf(ctx.workflowPayload().get("kind"))) {
            case "shortWait" -> ctx.awaitEvent(waitFor(WAIT_STEP,
                    EventConditions.fromQualifiedName(new QualifiedName("paid"),
                            Associations.associate(payloadProperty("orderId"), "=", orderId)),
                    Duration.ofSeconds(3)));
            case "timedWait" -> ctx.awaitEvent(waitFor(WAIT_STEP,
                    EventConditions.fromQualifiedName(new QualifiedName("paid"),
                            Associations.associate(payloadProperty("orderId"), "=", orderId)),
                    waitTimeout));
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
            var settings = WorkflowHibernationConfiguration.defaults();
            module.withHibernation(hibernationInterval > 0
                                           ? WorkflowHibernationConfiguration.builder().idleScanInterval(java.time.Duration.ofMillis(hibernationInterval)).awakenRetryInterval(java.time.Duration.ofMillis(hibernationInterval)).build()
                                           : settings);
        }
        if (!history) {
            module.withoutHistory();
        }
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> storageEngine)
                .registerComponent(TokenStore.class, cfg -> tokenStore)
                .registerModule(module));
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
     * store would, while streaming keeps working, so the processor keeps handling events. It also holds the first
     * append of a given step's events until released, so the workflow waits for that step's STARTED event, and the
     * first sourcing of a given workflow until released, so its wake keeps loading.
     */
    private static final class ControlledStorageEngine implements EventStorageEngine {

        private final EventStorageEngine delegate;
        private final AtomicInteger failedSourcings = new AtomicInteger();
        private final CountDownLatch startHeld = new CountDownLatch(1);
        private final CompletableFuture<Void> heldStartReleased = new CompletableFuture<>();
        private final CountDownLatch sourcingHeld = new CountDownLatch(1);
        private final CompletableFuture<Void> heldSourcingReleased = new CompletableFuture<>();
        private volatile boolean failSourcing;
        private volatile boolean asyncHold;
        private volatile String failSourcingOf;
        private final AtomicInteger failNextSourcings = new AtomicInteger();
        private volatile @Nullable String failNextSourcingsOf;
        private volatile @Nullable String delaySourcingOf;
        private volatile long sourceDelayMillis;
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

        private void holdStartOf(String stepName) {
            this.holdStartOf = stepName;
        }

        private boolean awaitHeldStart() throws InterruptedException {
            return startHeld.await(5, TimeUnit.SECONDS);
        }

        private void releaseHeldStart() {
            heldStartReleased.complete(null);
        }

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

        @Override
        public MessageStream<EventMessage> source(SourcingCondition condition, ProcessingContext processingContext) {
            if (failSourcing || (failSourcingOf != null && sources(condition, failSourcingOf))
                    || (failNextSourcingsOf != null && sources(condition, failNextSourcingsOf)
                    && failNextSourcings.getAndUpdate(n -> Math.max(0, n - 1)) > 0)) {
                failedSourcings.incrementAndGet();
                return MessageStream.failed(new IllegalStateException("The event store is unreachable."));
            }
            var delayed = delaySourcingOf;
            if (delayed != null && sourceDelayMillis > 0 && sources(condition, delayed)) {
                // Blocks the thread that reads, the way a slow but healthy event store would.
                LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(sourceDelayMillis));
            }
            var workflowId = holdSourcingOf;
            if (workflowId != null && sources(condition, workflowId)) {
                holdSourcingOf = null;
                sourcingHeld.countDown();
                if (asyncHold) {
                    return MessageStream.<EventMessage>fromFuture(heldSourcingReleased.thenApply(ignored -> null))
                                        .concatWith(() -> delegate.source(condition, processingContext));
                }
                // Blocks the thread that loads the workflow, the way a slow event store would.
                heldSourcingReleased.orTimeout(10, TimeUnit.SECONDS).join();
            }
            return delegate.source(condition, processingContext);
        }

        private static boolean sources(SourcingCondition condition, String workflowId) {
            return condition.criteria()
                            .flatten()
                            .stream()
                            .flatMap(criterion -> criterion.tags().stream())
                            .anyMatch(tag -> workflowId.equals(tag.value()));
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
     * failed wake schedules until released, so the retry keeps the lock of its workflow meanwhile.
     */
    private static final class GatedScheduler implements WorkflowScheduler {

        private final ScheduledThreadPoolExecutor timerExecutor = new ScheduledThreadPoolExecutor(1);
        private final WorkflowScheduler delegate = new DefaultWorkflowScheduler(Clock.systemUTC(), timerExecutor);
        private final CountDownLatch retryWakeHeld = new CountDownLatch(1);
        private final CountDownLatch retryWakeReleased = new CountDownLatch(1);
        private volatile boolean holdRetryWake;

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
            timerExecutor.shutdownNow();
        }

        @Override
        public ScheduledTask schedule(Instant deadline) {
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
