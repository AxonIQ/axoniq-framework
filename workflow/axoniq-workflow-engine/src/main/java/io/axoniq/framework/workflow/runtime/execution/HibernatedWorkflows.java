/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * The workflows a {@link WorkflowEngineHibernationSupport} hibernated, by workflow id and by segment, so the hibernated
 * workflows of a released segment are found directly.
 * <p>
 * It takes no lock of its own: the {@link WorkflowEngineHibernationSupport} adds and removes a hibernation under the
 * lock of its workflow.
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
final class HibernatedWorkflows {

    private final Map<String, Hibernation> byWorkflowId = new ConcurrentHashMap<>();
    private final Map<Integer, Set<String>> bySegment = new ConcurrentHashMap<>();

    /**
     * Returns the hibernation of the given workflow.
     *
     * @param workflowId the identifier of the workflow
     * @return the hibernation of the workflow, or {@code null} when it is not hibernated
     */
    @Nullable Hibernation get(String workflowId) {
        return byWorkflowId.get(workflowId);
    }

    /**
     * Whether the given workflow is hibernated.
     *
     * @param workflowId the identifier of the workflow
     * @return {@code true} when the workflow is hibernated
     */
    boolean contains(String workflowId) {
        return byWorkflowId.containsKey(workflowId);
    }

    /**
     * Adds the hibernation of the given workflow, also to the hibernated workflows of its segment.
     *
     * @param workflowId  the identifier of the workflow
     * @param hibernation the hibernation of the workflow
     */
    void add(String workflowId, Hibernation hibernation) {
        byWorkflowId.put(workflowId, hibernation);
        var segment = hibernation.segment();
        if (segment != null) {
            // Added inside the compute, so removing the last workflow of the segment cannot drop the set in between.
            bySegment.compute(segment.getSegmentId(), (segmentId, ofSegment) -> {
                Set<String> workflowIds = ofSegment == null ? ConcurrentHashMap.newKeySet() : ofSegment;
                workflowIds.add(workflowId);
                return workflowIds;
            });
        }
    }

    /**
     * Removes the given hibernation of the given workflow, unless another one replaced it.
     *
     * @param workflowId  the identifier of the workflow
     * @param hibernation the hibernation to remove
     * @return {@code true} when the given hibernation was removed
     */
    boolean remove(String workflowId, Hibernation hibernation) {
        if (!byWorkflowId.remove(workflowId, hibernation)) {
            return false;
        }
        var segment = hibernation.segment();
        if (segment != null) {
            bySegment.computeIfPresent(segment.getSegmentId(), (segmentId, ofSegment) -> {
                ofSegment.remove(workflowId);
                return ofSegment.isEmpty() ? null : ofSegment;
            });
        }
        return true;
    }

    /**
     * Returns the hibernations of the workflows that hibernated in the given segment.
     *
     * @param segment the segment
     * @return the hibernations of the segment's workflows, by workflow id
     */
    Map<String, Hibernation> ofSegment(Segment segment) {
        var ofSegment = new HashMap<String, Hibernation>();
        for (var workflowId : bySegment.getOrDefault(segment.getSegmentId(), Set.of())) {
            var hibernation = byWorkflowId.get(workflowId);
            if (hibernation != null && hibernation.segment() != null
                    && hibernation.segment().getSegmentId() == segment.getSegmentId()) {
                ofSegment.put(workflowId, hibernation);
            }
        }
        return ofSegment;
    }

    /**
     * Returns a copy of every hibernation, by workflow id.
     *
     * @return a copy of every hibernation
     */
    Map<String, Hibernation> all() {
        return Map.copyOf(byWorkflowId);
    }

    /**
     * The hibernation of a workflow that left memory at a safe point. It is compared by identity and keeps it until
     * the workflow wakes or is dropped: the retry of a failed wake only replaces its timer, and a later hibernation of
     * the same workflow is another one. So a drop or a retry that read it earlier still tells it apart from a later
     * one. Its timer and retry delay change under the lock of the workflow, and are read under that lock.
     */
    static final class Hibernation {

        private final @Nullable Segment segment;
        private WorkflowScheduler.ScheduledTask wakeTimer;
        private @Nullable Duration retryDelay;

        /**
         * Creates the hibernation of a workflow.
         *
         * @param segment   the segment that owns the workflow, or {@code null} outside a segmented processor
         * @param wakeTimer the timer that wakes the workflow at its nearest deadline
         */
        Hibernation(@Nullable Segment segment, WorkflowScheduler.ScheduledTask wakeTimer) {
            this.segment = segment;
            this.wakeTimer = wakeTimer;
        }

        @Nullable Segment segment() {
            return segment;
        }

        WorkflowScheduler.ScheduledTask wakeTimer() {
            return wakeTimer;
        }

        /**
         * Returns the wait before the retry of the last failed wake, or {@code null} when no wake failed yet.
         */
        @Nullable Duration retryDelay() {
            return retryDelay;
        }

        /**
         * Replaces the timer with the given one of a retry, which comes after the given delay.
         */
        void retryAfter(Duration delay, WorkflowScheduler.ScheduledTask retryTimer) {
            wakeTimer.cancel();
            wakeTimer = retryTimer;
            retryDelay = delay;
        }
    }
}
