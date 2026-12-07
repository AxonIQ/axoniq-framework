/*
 * Copyright (c) 2026. AxonIQ B.V.
 *
 * Licensed under the Axoniq Business Source License:
 * you may not use this file except in compliance with the license.
 * You may obtain a copy of the license at
 *
 *      https://github.com/AxonIQ/axoniq-framework/blob/main/LICENSE.md
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.runtime.execution.WorkflowStore;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.junit.jupiter.api.*;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

/**
 * Probe: a node claims its segments while one of the two lists a claim sources cannot be read once. Runs without a
 * workflow index, so it also compiles on the base of PR 817. The subclass repeats it with a workflow index.
 * <p>
 * The decorator of the {@link WorkflowStore} only injects the read failure; everything else is the wiring of
 * {@link WorkflowConfigurer}.
 */
class WorkflowFailedClaimLoadProbeTest extends WorkflowConfigurerHibernationTest {

    enum FailingLoad {OPEN_WAITS, RUNNING_WORKFLOWS, NONE}

    boolean indexed;
    private volatile FailingLoad failing = FailingLoad.NONE;
    private final AtomicInteger failedLoads = new AtomicInteger();

    void registerIndex(WorkflowConfigurer configurer) {
        // The base probe has no workflow index.
    }

    @Override
    void configure(WorkflowConfigurer configurer) {
        if (indexed) {
            registerIndex(configurer);
        }
        configurer.componentRegistry(registry -> registry.registerDecorator(
                WorkflowStore.class, 0, (configuration, name, delegate) -> {
                    var store = spy(delegate);
                    doAnswer(invocation -> failing == FailingLoad.OPEN_WAITS
                            ? failed() : invocation.callRealMethod()).when(store).loadWaitAssociations(any());
                    doAnswer(invocation -> failing == FailingLoad.RUNNING_WORKFLOWS
                            ? failed() : invocation.callRealMethod()).when(store).loadRunningWorkflows(any());
                    return store;
                }
        ));
    }

    private <T> CompletableFuture<T> failed() {
        failedLoads.incrementAndGet();
        return CompletableFuture.failedFuture(new IllegalStateException("PROBE: the list cannot be read."));
    }

    @Test
    void probeAWaitingWorkflowGetsItsEventAfterAClaimThatCouldNotReadTheOpenWaits() {
        awaitedEventAfterAFailedLoad(FailingLoad.OPEN_WAITS);
    }

    @Test
    void probeAWaitingWorkflowGetsItsEventAfterAClaimThatCouldNotReadTheRunningWorkflows() {
        awaitedEventAfterAFailedLoad(FailingLoad.RUNNING_WORKFLOWS);
    }

    @Test
    void probeControlAWaitingWorkflowGetsItsEventAfterAClaimThatReadBothLists() {
        awaitedEventAfterAFailedLoad(FailingLoad.NONE);
    }

    private void awaitedEventAfterAFailedLoad(FailingLoad load) {
        // given: a waiting workflow, started on a node without a workflow index, which stops
        var label = getClass().getSimpleName() + " failing=" + load;
        indexed = false;
        var first = start(false);
        var workflowId = startWorkflow(first, "wait", "order-1", WAIT_STEP);
        first.shutdown();

        // when: the next node claims its segments while one list cannot be read, and the list is readable again after
        indexed = true;
        failing = load;
        var restarted = start(false);
        if (load != FailingLoad.NONE) {
            await().atMost(10, TimeUnit.SECONDS).until(() -> failedLoads.get() >= SEGMENT_COUNT);
        }
        failing = FailingLoad.NONE;
        var failedAtClaim = failedLoads.get();
        var secondStarted = true;
        String secondWorkflowId = null;
        try {
            secondWorkflowId = startWorkflow(restarted, "wait", "order-2", WAIT_STEP);
        } catch (RuntimeException | Error e) {
            secondStarted = false;
            System.out.println("PROBE " + label + " a workflow started after the claim did not reach its wait: " + e);
        }
        publishIgnoringTheStoppedNode(restarted, "order-1");
        publishIgnoringTheStoppedNode(restarted, "order-2");

        // then: the workflow that waited gets its payment and completes
        var completed = completesWithin(restarted, workflowId, 10);
        System.out.printf("PROBE %s failedLoadsAtClaim=%d firstCompletedWithin10s=%s firstStatus=%s "
                                  + "secondReachedItsWait=%s secondCompletedWithin10s=%s%n",
                          label, failedAtClaim, completed, durableState(restarted, workflowId).workflowStatus(),
                          secondStarted,
                          secondWorkflowId != null && completesWithin(restarted, secondWorkflowId, 10));
        if (!completed) {
            var completedLater = completesWithin(restarted, workflowId, 30);
            var loadsAfter = failedLoads.get();
            System.out.printf("PROBE %s firstCompletedWithin40s=%s segment0HoldsCheckpoint=%s "
                                      + "segment1HoldsCheckpoint=%s failedLoadsAfter40s=%d (a retried claim would "
                                      + "not fail, the list is readable again)%n",
                              label, completedLater,
                              engine(restarted).holdsCheckpoint(Segment.ROOT_SEGMENT.split()[0]),
                              engine(restarted).holdsCheckpoint(Segment.ROOT_SEGMENT.split()[1]),
                              loadsAfter);
            releaseAllSegments(restarted);
            System.out.printf("PROBE %s firstCompletedAfterReleasingAllSegmentsByHand=%s%n",
                              label, completesWithin(restarted, workflowId, 20));
        }
        assertThat(completed).as("the waiting workflow completes within 10 s of its payment").isTrue();
    }

    private static void publishIgnoringTheStoppedNode(AxonConfiguration configuration, String orderId) {
        for (int attempt = 0; attempt < 3; attempt++) {
            try {
                publish(configuration, "paid", orderId, "");
                return;
            } catch (CompletionException e) {
                // The shared in-memory storage engine still notifies the coordinator of the stopped node, after the
                // event was appended.
            }
        }
    }

    private static boolean completesWithin(AxonConfiguration configuration, String workflowId, int seconds) {
        try {
            await().atMost(seconds, TimeUnit.SECONDS)
                   .ignoreExceptions()
                   .until(() -> durableState(configuration, workflowId).workflowStatus() == WorkflowStatus.COMPLETED);
            return true;
        } catch (org.awaitility.core.ConditionTimeoutException e) {
            return false;
        }
    }
}
