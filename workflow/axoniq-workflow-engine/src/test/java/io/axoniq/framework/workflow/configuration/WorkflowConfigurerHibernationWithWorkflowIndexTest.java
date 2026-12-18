/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.index.inmemory.InMemoryWorkflowIndex;
import io.axoniq.framework.workflow.runtime.execution.WaitAssociation;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationAccess;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChanges;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexRows;
import io.axoniq.framework.workflow.runtime.execution.WorkflowStore;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

/**
 * Runs the tests of {@link WorkflowConfigurerHibernationTest} with a {@link WorkflowIndex}, whose rows keep a
 * hibernated workflow out of memory across a segment claim. Adds the tests of what the engine keeps in the rows, and of
 * how a claim uses them.
 *
 * @author Stefan Dragisic
 */
class WorkflowConfigurerHibernationWithWorkflowIndexTest extends WorkflowConfigurerHibernationTest {

    // Shared by the configurations of one test, so a restarted node reads the rows of the stopped one.
    private WorkflowIndex index = new InMemoryWorkflowIndex();
    // Whether the next configuration gets the index, so a test can start a node without one.
    private boolean indexed = true;
    // The store of the configuration started last, as a spy that shows what a claim sourced.
    private @Nullable WorkflowStore workflowStore;
    // Whether every load of the open waits by the next configuration fails, as when the event store times out.
    private volatile boolean failWaitLoads = false;

    @Override
    void configure(WorkflowConfigurer configurer) {
        if (indexed) {
            configurer.registerWorkflowIndex(configuration -> index);
        }
        configurer.componentRegistry(registry -> registry.registerDecorator(
                WorkflowStore.class, 0, (configuration, name, delegate) -> {
                    var store = spy(delegate);
                    doAnswer(invocation -> failWaitLoads
                            ? CompletableFuture.failedFuture(new IllegalStateException("The waits cannot be read."))
                            : invocation.callRealMethod()).when(store).loadWaitAssociations(any());
                    return workflowStore = store;
                }
        ));
    }

    @Nested
    class RowsOfTheIndex {

        @Test
        void holdARunningWorkflowAndItsOpenWait() {
            // given
            var configuration = start(false);

            // when
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);

            // then
            awaitRowsOfWaitingWorkflow(workflowId);
        }

        @Test
        void loseAWorkflowThatCompleted() {
            // given
            var configuration = start(false);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitRowsOfWaitingWorkflow(workflowId);

            // when
            publish(configuration, "paid", "order-1", "");
            awaitWorkflowStatus(configuration, workflowId, WorkflowStatus.COMPLETED);

            // then
            await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
                var rows = rows();
                assertThat(rows.runningWorkflowIds()).isEmpty();
                assertThat(rows.waits()).isEmpty();
            });
        }

        @Test
        void carryTheWakeTimeOfAHibernatedWorkflowWhileItsNodeStillRuns() {
            // given
            var configuration = start(true);
            var workflowId = startWorkflow(configuration, "wait", "order-1", WAIT_STEP);
            awaitHibernated(configuration, workflowId);

            // when: an event of another order moves the stored tokens
            publish(configuration, "paid", "order-2", "");

            // then: no segment was released, so a node that dies now leaves the wake time behind
            await().atMost(20, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(rows().wakesAt()).containsKey(workflowId));
        }

        @Test
        void carryTheNearestDeadlineOfTheOpenWaitsAsWakeTime() {
            // given: a wait of 5 minutes and a sleep of 2 minutes, both open
            var configuration = start(true);
            var startedAfter = Instant.now();
            var workflowId = startWorkflow(configuration, "allMatchWaitAndShortSleep", "order-1", SLEEP_STEP);
            awaitHibernated(configuration, workflowId);

            // when: an event of another order moves the stored tokens
            publish(configuration, "paid", "order-2", "");

            // then: the wake time is the deadline of the sleep, the nearer of the 2
            var sleep = Duration.ofMinutes(2);
            await().atMost(20, TimeUnit.SECONDS).untilAsserted(
                    () -> assertThat(rows().wakesAt().get(workflowId))
                            .isBetween(startedAfter.plus(sleep), Instant.now().plus(sleep))
            );
        }

        @Test
        void loseTheWakeTimeOfAWorkflowThatAClaimLoaded() {
            // given: a hibernated workflow whose row carries its wake time, on a node that stops
            var stopped = start(true);
            var workflowId = startWorkflow(stopped, "wait", "order-1", WAIT_STEP);
            awaitHibernated(stopped, workflowId);
            stopped.shutdown();
            assertThat(rows().wakesAt()).containsKey(workflowId);

            // when: a node without hibernation claims the segment, so it loads the workflow, and stops
            var restarted = start(false);
            await().atMost(10, TimeUnit.SECONDS).until(() -> inMemory(restarted, workflowId));
            restarted.shutdown();

            // then: the row no longer says hibernated, so no later claim keeps the running workflow out of memory
            assertThat(rows().runningWorkflowIds()).containsExactly(workflowId);
            assertThat(rows().wakesAt()).isEmpty();
        }

        @Test
        void loseTheWakeTimeOfAWorkflowThatASourcedClaimLoaded() {
            // given: a hibernated workflow whose row carries its wake time, on a node that stops
            var stopped = start(true);
            var workflowId = startWorkflow(stopped, "wait", "order-1", WAIT_STEP);
            awaitHibernated(stopped, workflowId);
            stopped.shutdown();
            assertThat(rows().wakesAt()).containsKey(workflowId);

            // when: the next node cannot read the rows, so its claim sources and loads the workflow, and it stops
            var readable = index;
            index = spy(readable);
            doReturn(CompletableFuture.failedFuture(new IllegalStateException("The rows cannot be read.")))
                    .when(index).load(any(), any(), any());
            var restarted = start(false);
            await().atMost(10, TimeUnit.SECONDS).until(() -> inMemory(restarted, workflowId));
            restarted.shutdown();
            index = readable;

            // then: the row no longer says hibernated, so no later claim keeps the workflow out of memory
            assertThat(rows().runningWorkflowIds()).containsExactly(workflowId);
            assertThat(rows().wakesAt()).isEmpty();
        }

        @Test
        void carryNoWakeTimeWhenTheIndexDoesNotStoreWithTheToken() {
            // given
            index = new InMemoryWorkflowIndex(false);
            var stopped = start(true);
            var workflowId = startWorkflow(stopped, "wait", "order-1", WAIT_STEP);
            awaitHibernated(stopped, workflowId);

            // when
            stopped.shutdown();

            // then: the release stored the rows without a wake time, so the next node loads the workflow into memory
            assertThat(rows().runningWorkflowIds()).containsExactly(workflowId);
            assertThat(rows().wakesAt()).isEmpty();
            var restarted = start(true);
            await().atMost(5, TimeUnit.SECONDS).until(() -> inMemory(restarted, workflowId));
        }
    }

    @Nested
    class ClaimOfASegment {

        @Test
        void readsItsRowsInsteadOfSourcingTheRunningWorkflowsAndTheOpenWaits() {
            // given: a waiting workflow on a node that stops
            var stopped = start(false);
            var workflowId = startWorkflow(stopped, "wait", "order-1", WAIT_STEP);
            awaitRowsOfWaitingWorkflow(workflowId);
            stopped.shutdown();

            // when
            var restarted = start(false);

            // then: the workflow is restored, and neither list was sourced for it
            await().atMost(10, TimeUnit.SECONDS).until(() -> inMemory(restarted, workflowId));
            verify(workflowStore, never()).loadRunningWorkflows(any());
            verify(workflowStore, never()).loadWaitAssociations(any());
        }

        @Test
        void sourcesTheRunningWorkflowsAndTheOpenWaitsWhenItsRowsCannotBeRead() {
            // given: a waiting workflow on a node that stops, and rows that cannot be read from then on
            var stopped = start(false);
            var workflowId = startWorkflow(stopped, "wait", "order-1", WAIT_STEP);
            awaitRowsOfWaitingWorkflow(workflowId);
            stopped.shutdown();
            index = spy(index);
            doReturn(CompletableFuture.failedFuture(new IllegalStateException("The rows cannot be read.")))
                    .when(index).load(any(), any(), any());

            // when
            var restarted = start(false);

            // then: the claim sourced both lists instead, and restored the workflow
            await().atMost(10, TimeUnit.SECONDS).until(() -> inMemory(restarted, workflowId));
            verify(workflowStore, atLeastOnce()).loadRunningWorkflows(any());
            verify(workflowStore, atLeastOnce()).loadWaitAssociations(any());
        }

        @Test
        void storesItsSourcedWorkflowsAndWaitsAsTheRowsOfItsSegmentOnFirstUse() {
            // given: a waiting workflow, started on a node without an index
            indexed = false;
            var withoutIndex = start(false);
            var workflowId = startWorkflow(withoutIndex, "wait", "order-1", WAIT_STEP);
            withoutIndex.shutdown();
            assertThat(rows().runningWorkflowIds()).isEmpty();

            // when: the next node has an index, which holds no row and is not initialized yet
            indexed = true;
            var withIndex = start(false);

            // then: its claims sourced both lists and restored the workflow
            await().atMost(10, TimeUnit.SECONDS).until(() -> inMemory(withIndex, workflowId));

            // and: they stored what they sourced as rows, with the token they stored when the node stopped
            withIndex.shutdown();
            awaitRowsOfWaitingWorkflow(workflowId);
            assertThat(isInitialized()).isTrue();
        }

        @Test
        void replacesTheRowsOfItsSegmentWithWhatItSourcedWhenTheyCannotBeRead() {
            // given: a waiting workflow on a node that stops, and rows that also hold a wait the workflow does not have
            var stopped = start(false);
            var workflowId = startWorkflow(stopped, "wait", "order-1", WAIT_STEP);
            awaitRowsOfWaitingWorkflow(workflowId);
            stopped.shutdown();
            index.store(MODULE,
                        new WorkflowIndexChanges(List.of(new WorkflowIndexChange.WaitOpened(new WaitAssociation(
                                workflowId, "closedStep", new QualifiedName("paid"), Set.of()
                        )))),
                        null)
                 .orTimeout(5, TimeUnit.SECONDS)
                 .join();

            // when: the next node cannot read the rows, so its claims source, and it stops
            var readable = index;
            index = spy(readable);
            doReturn(CompletableFuture.failedFuture(new IllegalStateException("The rows cannot be read.")))
                    .when(index).load(any(), any(), any());
            var restarted = start(false);
            await().atMost(10, TimeUnit.SECONDS).until(() -> inMemory(restarted, workflowId));
            restarted.shutdown();
            index = readable;

            // then: the rows hold the open wait of the workflow, and no other
            awaitRowsOfWaitingWorkflow(workflowId);
        }
    }

    @Nested
    class FailureDuringAClaim {

        @Test
        void ofTheInitializationLeavesTheModuleUninitializedWhileTheWorkflowGetsItsEvent() {
            // given: a waiting workflow, started on a node without an index, and an index that cannot initialize
            indexed = false;
            var withoutIndex = start(false);
            var workflowId = startWorkflow(withoutIndex, "wait", "order-1", WAIT_STEP);
            stopProcessor(withoutIndex);
            indexed = true;
            var writable = index;
            index = spy(writable);
            doReturn(CompletableFuture.failedFuture(new IllegalStateException("The index cannot be written.")))
                    .when(index).initialize(any(), any(), any());

            // when
            var withIndex = start(false);
            await().atMost(10, TimeUnit.SECONDS).until(() -> inMemory(withIndex, workflowId));
            publish(withIndex, "paid", "order-1", "");

            // then: the claim sourced the workflow, and the next claim initializes again
            awaitWorkflowStatus(withIndex, workflowId, WorkflowStatus.COMPLETED);
            assertThat(isInitialized()).isFalse();
        }

        @Test
        void ofTheOpenWaitsOnFirstUseStillHandsTheWorkflowItsEvent() {
            // given: a waiting workflow, started on a node without an index
            indexed = false;
            var withoutIndex = start(false);
            var workflowId = startWorkflow(withoutIndex, "wait", "order-1", WAIT_STEP);
            stopProcessor(withoutIndex);

            // when: the next node has an index, and its claims cannot read the open waits
            indexed = true;
            failWaitLoads = true;
            var withIndex = start(false);
            await().atMost(10, TimeUnit.SECONDS).until(() -> inMemory(withIndex, workflowId));
            publish(withIndex, "paid", "order-1", "");

            // then
            awaitWorkflowStatus(withIndex, workflowId, WorkflowStatus.COMPLETED);
            assertThat(isInitialized()).isFalse();
        }

        @Test
        void ofTheOpenWaitsOnFirstUseKeepsTheModuleUninitializedUntilALaterClaimInitializesBothOldAndNewWaits() {
            // given: a waiting workflow started before the index is turned on
            indexed = false;
            var withoutIndex = start(false);
            var existingId = startWorkflow(withoutIndex, "wait", "order-1", WAIT_STEP);
            stopProcessor(withoutIndex);

            // when: first claim with index cannot load open waits, and a new workflow starts meanwhile
            indexed = true;
            failWaitLoads = true;
            var withIndex = start(false);
            await().atMost(10, TimeUnit.SECONDS).until(() -> inMemory(withIndex, existingId));
            var addedId = startWorkflow(withIndex, "wait", "order-2", WAIT_STEP);
            assertThat(isInitialized()).isFalse();

            // and: wait loads work again and segments are reclaimed, then claimed once more from the initialized index
            failWaitLoads = false;
            releaseAllSegments(withIndex);
            await().atMost(10, TimeUnit.SECONDS).until(() -> isInitialized());
            releaseAllSegments(withIndex);
            await().atMost(10, TimeUnit.SECONDS)
                   .until(() -> engineProcessor(withIndex).processingStatus().size() == SEGMENT_COUNT);

            // then: both workflows kept their rows and waits, and complete when paid
            publish(withIndex, "paid", "order-1", "");
            publish(withIndex, "paid", "order-2", "");
            awaitWorkflowStatus(withIndex, existingId, WorkflowStatus.COMPLETED);
            awaitWorkflowStatus(withIndex, addedId, WorkflowStatus.COMPLETED);
        }

        @Test
        void ofTheRowsAndTheOpenWaitsOnAnInitializedIndexStillHandsTheWorkflowItsEventAndKeepsOtherRows() {
            // given: two waiting workflows on an already-initialized index
            var initial = start(false);
            var firstId = startWorkflow(initial, "wait", "order-1", WAIT_STEP);
            var secondId = startWorkflow(initial, "wait", "order-2", WAIT_STEP);
            await().atMost(10, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(rows().runningWorkflowIds())
                           .containsExactlyInAnyOrder(firstId, secondId));
            stopProcessor(initial);
            assertThat(isInitialized()).isTrue();

            // when: the next node cannot read the rows or the open waits; the first workflow gets paid
            var readable = index;
            index = spy(readable);
            doReturn(CompletableFuture.failedFuture(new IllegalStateException("The rows cannot be read.")))
                    .when(index).load(any(), any(), any());
            failWaitLoads = true;
            var degraded = start(false);
            await().atMost(10, TimeUnit.SECONDS)
                   .until(() -> inMemory(degraded, firstId) && inMemory(degraded, secondId));
            publish(degraded, "paid", "order-1", "");
            awaitWorkflowStatus(degraded, firstId, WorkflowStatus.COMPLETED);
            stopProcessor(degraded);

            // then: once reads work again, the second workflow's row and wait stay intact and it completes from rows
            index = readable;
            failWaitLoads = false;
            var recovered = start(false);
            await().atMost(10, TimeUnit.SECONDS).until(() -> inMemory(recovered, secondId));
            publish(recovered, "paid", "order-2", "");
            awaitWorkflowStatus(recovered, secondId, WorkflowStatus.COMPLETED);
            verify(workflowStore, never()).loadRunningWorkflows(any());
            verify(workflowStore, never()).loadWaitAssociations(any());
        }

        @Test
        void controlWithoutIndexOfTheOpenWaitsStillHandsTheWorkflowItsEvent() {
            // given
            indexed = false;
            var stopped = start(false);
            var workflowId = startWorkflow(stopped, "wait", "order-1", WAIT_STEP);
            stopProcessor(stopped);

            // when
            failWaitLoads = true;
            var restarted = start(false);
            await().atMost(10, TimeUnit.SECONDS).until(() -> inMemory(restarted, workflowId));
            publish(restarted, "paid", "order-1", "");

            // then
            awaitWorkflowStatus(restarted, workflowId, WorkflowStatus.COMPLETED);
        }

        private static void stopProcessor(AxonConfiguration configuration) {
            engineProcessor(configuration).shutdown().orTimeout(10, TimeUnit.SECONDS).join();
        }
    }

    /**
     * Waits until the claim of the workflow's segment adopted it from its row, and fails as soon as the workflow is in
     * memory, which a claim that loads it would show.
     */
    @Override
    void awaitHibernatedAfterTheClaim(AxonConfiguration configuration, String workflowId) {
        await().atMost(5, TimeUnit.SECONDS)
               .pollInterval(Duration.ofMillis(10))
               .failFast("The claim loaded the workflow into memory.", () -> inMemory(configuration, workflowId))
               .until(() -> WorkflowEngineHibernationAccess.isHibernated(engine(configuration), workflowId));
    }

    private void awaitRowsOfWaitingWorkflow(String workflowId) {
        await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(50)).untilAsserted(() -> {
            var rows = rows();
            assertThat(rows.runningWorkflowIds()).containsExactly(workflowId);
            assertThat(rows.waits()).extracting(WaitAssociation::workflowId, WaitAssociation::stepName)
                                    .containsExactly(tuple(workflowId, WAIT_STEP));
        });
    }

    private boolean isInitialized() {
        return index.load(MODULE, Segment.ROOT_SEGMENT, null).orTimeout(5, TimeUnit.SECONDS).join().isPresent();
    }

    /**
     * Returns the rows of every segment, read the way a claim of each segment reads its own.
     */
    private WorkflowIndexRows rows() {
        var running = new HashSet<String>();
        var wakesAt = new HashMap<String, Instant>();
        var waits = new ArrayList<WaitAssociation>();
        for (Segment segment : Segment.splitBalanced(Segment.ROOT_SEGMENT, SEGMENT_COUNT - 1)) {
            index.load(MODULE, segment, null).orTimeout(5, TimeUnit.SECONDS).join().ifPresent(rows -> {
                running.addAll(rows.runningWorkflowIds());
                wakesAt.putAll(rows.wakesAt());
                waits.addAll(rows.waits());
            });
        }
        return new WorkflowIndexRows(running, wakesAt, waits);
    }
}
