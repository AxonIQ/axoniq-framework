/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The events that arrived for hibernated workflows before a wake handed them over, at most {@value #MAX_PER_WORKFLOW}
 * per workflow.
 * <p>
 * It takes no lock of its own: the {@link WorkflowEngineHibernationSupport} changes the events of a workflow under the
 * lock of that workflow. Only {@link #anyOwnedBy(Segment)} reads without it.
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
final class QueuedEvents {

    /**
     * The most events queued for 1 hibernated workflow.
     */
    static final int MAX_PER_WORKFLOW = 1000;

    private final Map<String, List<EventMessage>> byWorkflowId = new ConcurrentHashMap<>();

    /**
     * Queues the given event for the given workflow.
     *
     * @param workflowId the identifier of the hibernated workflow
     * @param event      the event to queue
     * @return {@code true} when it is the first queued event of the workflow
     * @throws IllegalStateException when {@value #MAX_PER_WORKFLOW} events are queued for the workflow already
     */
    boolean queue(String workflowId, EventMessage event) {
        var queued = byWorkflowId.computeIfAbsent(workflowId, id -> new ArrayList<>());
        if (queued.size() >= MAX_PER_WORKFLOW) {
            throw new IllegalStateException(
                    "Workflow '" + workflowId + "' is hibernated with " + MAX_PER_WORKFLOW
                            + " queued events that no wake handed over yet"
            );
        }
        queued.add(event);
        return queued.size() == 1;
    }

    /**
     * Returns the events queued for the given workflow, in the order they arrived.
     *
     * @param workflowId the identifier of the workflow
     * @return the queued events, empty when none are queued
     */
    List<EventMessage> of(String workflowId) {
        return byWorkflowId.getOrDefault(workflowId, List.of());
    }

    /**
     * Forgets the events queued for the given workflow.
     *
     * @param workflowId the identifier of the workflow
     */
    void remove(String workflowId) {
        byWorkflowId.remove(workflowId);
    }

    /**
     * Whether a workflow the given segment owns has queued events.
     *
     * @param segment the segment
     * @return {@code true} when a workflow the segment owns has queued events
     */
    boolean anyOwnedBy(Segment segment) {
        return byWorkflowId.keySet()
                           .stream()
                           .anyMatch(workflowId -> WorkflowSegmentOwnership.ownedBy(segment, workflowId));
    }
}
