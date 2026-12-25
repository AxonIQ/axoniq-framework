/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.runtime.util.MetadataUtils;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.StubProcessingContext;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.junit.jupiter.api.*;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Tests that an {@link EventSourcedWorkflowIndex} answers each read from the event store, and stores nothing.
 *
 * @author Stefan Dragisic
 */
class EventSourcedWorkflowIndexTest {

    private static final String MODULE = "orders";
    private static final Segment[] HALVES = Segment.ROOT_SEGMENT.split();

    private final EventSourcedRunningWorkflows running = new EventSourcedRunningWorkflows();
    private final List<WaitAssociation> waits = Stream.of("order-1", "order-2", "order-3", "order-4")
                                                      .map(EventSourcedWorkflowIndexTest::waitOf)
                                                      .toList();
    private EventSourcedWorkflowIndex testSubject;

    @BeforeEach
    void setUp() {
        waits.forEach(wait -> running.evolve(MetadataUtils.create(wait.workflowId(), WorkflowStatus.STARTED)));
        var workflowStore = mock(WorkflowStore.class);
        when(workflowStore.loadRunningWorkflows(any())).thenReturn(CompletableFuture.completedFuture(running));
        when(workflowStore.loadWaitAssociations(any())).thenReturn(CompletableFuture.completedFuture(() -> waits));
        testSubject = new EventSourcedWorkflowIndex(workflowStore);
    }

    @Test
    void loadsOnlyTheWorkflowsAndWaitsOfTheSegment() {
        // when
        var first = load(HALVES[0]);
        var second = load(HALVES[1]);

        // then: each half holds the workflows it owns with their waits, and together they hold every workflow
        assertThat(Stream.of(first, second).flatMap(rows -> rows.runningWorkflowIds().stream()))
                .containsExactlyInAnyOrder("order-1", "order-2", "order-3", "order-4");
        assertThat(first.runningWorkflowIds())
                .allMatch(workflowId -> WorkflowSegmentOwnership.ownedBy(HALVES[0], workflowId));
        assertThat(first.waits()).extracting(WaitAssociation::workflowId)
                                 .containsExactlyInAnyOrderElementsOf(first.runningWorkflowIds());
        assertThat(second.waits()).extracting(WaitAssociation::workflowId)
                                  .containsExactlyInAnyOrderElementsOf(second.runningWorkflowIds());
    }

    @Test
    void loadsWhichOfTheGivenWorkflowsRun() {
        // when
        var rows = testSubject.loadWorkflows(MODULE, Set.of("order-1", "ended"), new StubProcessingContext())
                              .orTimeout(5, TimeUnit.SECONDS)
                              .join();

        // then
        assertThat(rows).hasValueSatisfying(
                loaded -> assertThat(loaded.runningWorkflowIds()).containsExactly("order-1")
        );
    }

    private WorkflowIndexRows load(Segment segment) {
        return testSubject.load(MODULE, segment, new StubProcessingContext())
                          .orTimeout(5, TimeUnit.SECONDS)
                          .join()
                          .orElseThrow();
    }

    private static WaitAssociation waitOf(String workflowId) {
        return new WaitAssociation(workflowId, "awaitPaid", new QualifiedName("paid"), Set.of());
    }
}
