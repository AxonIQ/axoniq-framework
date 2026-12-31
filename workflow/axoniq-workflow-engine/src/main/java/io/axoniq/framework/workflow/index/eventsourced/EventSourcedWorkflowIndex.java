/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.index.eventsourced;

import io.axoniq.framework.workflow.runtime.execution.RunningWorkflows;
import io.axoniq.framework.workflow.runtime.execution.WaitAssociation;
import io.axoniq.framework.workflow.runtime.execution.WaitAssociations;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexRows;
import io.axoniq.framework.workflow.runtime.execution.WorkflowStore;
import org.axonframework.common.FutureUtils;
import org.axonframework.common.annotation.Internal;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.jspecify.annotations.Nullable;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

/**
 * The default {@link WorkflowIndex}: it stores no rows, and sources the running workflows and open waits from the event
 * store on every read. It needs no tables and works with every token store.
 * <p>
 * Each read goes through the {@link RunningWorkflows} and {@link WaitAssociations} of every workflow, so a claim gets
 * slower as an application runs more workflows. Snapshots of both lists, or an index that stores its rows, avoid that.
 * <p>
 * Internal, because it is a storage detail of the {@link WorkflowEngine}.
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
@Internal
public class EventSourcedWorkflowIndex implements WorkflowIndex {

    private final WorkflowStore workflowStore;

    /**
     * Creates an index that sources through the given store.
     *
     * @param workflowStore the store to source the running workflows and open waits from
     */
    public EventSourcedWorkflowIndex(WorkflowStore workflowStore) {
        this.workflowStore = Objects.requireNonNull(workflowStore, "The WorkflowStore must not be null.");
    }

    @Override
    public CompletableFuture<Optional<WorkflowIndexRows>> load(String module,
                                                               Segment segment,
                                                               @Nullable ProcessingContext context) {
        return loadRunningWorkflows(context).thenCompose(running -> loadWaitAssociations(context).thenApply(
                waits -> Optional.of(new WorkflowIndexRows(
                        running.stream()
                               .filter(segment::matches)
                               .collect(Collectors.toUnmodifiableSet()),
                        Map.of(),
                        waits.stream()
                             .filter(wait -> segment.matches(wait.workflowId()))
                             .toList()
                ))
        ));
    }

    private CompletableFuture<Set<String>> loadRunningWorkflows(@Nullable ProcessingContext context) {
        return workflowStore.loadRunningWorkflows(requireContext(context))
                            .thenApply(RunningWorkflows::workflowIds);
    }

    private CompletableFuture<Collection<WaitAssociation>> loadWaitAssociations(@Nullable ProcessingContext context) {
        return workflowStore.loadWaitAssociations(requireContext(context))
                            .thenApply(WaitAssociations::waitAssociations);
    }

    private static ProcessingContext requireContext(@Nullable ProcessingContext context) {
        return Objects.requireNonNull(context, "The event store can only be read in a ProcessingContext.");
    }

    @Override
    public CompletableFuture<Void> store(String module,
                                         List<WorkflowIndexChange> changes,
                                         @Nullable ProcessingContext context) {
        return FutureUtils.emptyCompletedFuture();
    }

    @Override
    public CompletableFuture<Void> initialize(String module,
                                              Set<String> runningWorkflowIds,
                                              Collection<WaitAssociation> waits) {
        return FutureUtils.emptyCompletedFuture();
    }

    @Override
    public CompletableFuture<Void> start() {
        // No tables to check.
        return FutureUtils.emptyCompletedFuture();
    }
}
