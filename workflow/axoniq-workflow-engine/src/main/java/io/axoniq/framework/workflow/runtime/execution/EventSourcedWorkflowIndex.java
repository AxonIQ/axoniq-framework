/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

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
 * The {@link WorkflowEngine} also reads through this index to initialize an index that stores its rows.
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

    /**
     * {@inheritDoc}
     * <p>
     * Stores nothing, so the engine notes no row changes and the event processor may store its tokens in any way.
     */
    @Override
    public boolean isEventSourced() {
        return true;
    }

    @Override
    public CompletableFuture<Optional<WorkflowIndexRows>> load(String module,
                                                               Segment segment,
                                                               @Nullable ProcessingContext context) {
        return loadRunningWorkflows(context).thenCompose(running -> loadWaitAssociations(context).thenApply(
                waits -> Optional.of(new WorkflowIndexRows(
                        running.stream()
                               .filter(workflowId -> WorkflowSegmentOwnership.ownedBy(segment, workflowId))
                               .collect(Collectors.toUnmodifiableSet()),
                        Map.of(),
                        waits.stream()
                             .filter(wait -> WorkflowSegmentOwnership.ownedBy(segment, wait.workflowId()))
                             .toList()
                ))
        ));
    }

    @Override
    public CompletableFuture<Optional<WorkflowIndexRows>> loadWorkflows(String module,
                                                                        Collection<String> workflowIds,
                                                                        @Nullable ProcessingContext context) {
        return loadRunningWorkflows(context).thenApply(running -> Optional.of(new WorkflowIndexRows(
                workflowIds.stream().filter(running::contains).collect(Collectors.toUnmodifiableSet()),
                Map.of(),
                List.of()
        )));
    }

    /**
     * Sources the running workflows of every segment.
     *
     * @param context the context to source in
     * @return a future with the identifiers of the running workflows
     */
    CompletableFuture<Set<String>> loadRunningWorkflows(@Nullable ProcessingContext context) {
        return workflowStore.loadRunningWorkflows(requireContext(context))
                            .thenApply(RunningWorkflows::workflowIds);
    }

    /**
     * Sources the open waits of every segment. Apart from the running workflows, as a claim restores its workflows also
     * when the open waits cannot be read.
     *
     * @param context the context to source in
     * @return a future with the open waits
     */
    CompletableFuture<Collection<WaitAssociation>> loadWaitAssociations(@Nullable ProcessingContext context) {
        return workflowStore.loadWaitAssociations(requireContext(context))
                            .thenApply(WaitAssociations::waitAssociations);
    }

    private static ProcessingContext requireContext(@Nullable ProcessingContext context) {
        return Objects.requireNonNull(context, "The event store can only be read in a ProcessingContext.");
    }

    @Override
    public CompletableFuture<Void> store(String module,
                                         WorkflowIndexChanges changes,
                                         @Nullable ProcessingContext context) {
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<Void> initialize(String module,
                                              Set<String> runningWorkflowIds,
                                              Collection<WaitAssociation> waits) {
        return CompletableFuture.completedFuture(null);
    }
}
