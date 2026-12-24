/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import org.axonframework.messaging.core.unitofwork.StubProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;

import java.time.Duration;

/**
 * Lets a test outside this package run an idle scan of a {@link WorkflowEngine} now, instead of waiting for the
 * idle scan interval.
 *
 * @author Stefan Dragisic
 */
public final class WorkflowEngineHibernationAccess {

    private WorkflowEngineHibernationAccess() {
    }

    /**
     * Runs an idle scan of the given engine. Does nothing when hibernation is disabled.
     *
     * @param engine the engine whose workflows in memory are asked to hibernate
     */
    public static void runIdleScan(WorkflowEngine engine) {
        if (engine.hibernationSupport instanceof WorkflowEngineHibernationSupport support) {
            support.scanForIdleWorkflows();
        }
    }

    /**
     * Returns whether the given engine holds the given workflow hibernated.
     *
     * @param engine     the engine to inspect
     * @param workflowId the identifier of the workflow
     * @return {@code true} when the workflow is hibernated in the engine
     */
    public static boolean isHibernated(WorkflowEngine engine, String workflowId) {
        return hibernationOf(engine).isHibernated(workflowId);
    }

    /**
     * Delivers an event to the given workflow of the given engine, the way the event handler of the engine does.
     *
     * @param engine     the engine that holds the workflow
     * @param workflowId the identifier of the workflow
     * @param event      the event to deliver
     */
    public static void deliver(WorkflowEngine engine, String workflowId, EventMessage event) {
        hibernationOf(engine).deliver(workflowId, event, new StubProcessingContext());
    }

    /**
     * Returns the most events an engine queues for 1 hibernated workflow.
     *
     * @return the most events queued for 1 hibernated workflow
     */
    public static int maxQueuedEvents() {
        return WorkflowEngineHibernationSupport.MAX_QUEUED_EVENTS;
    }

    /**
     * Runs the hibernation part of a segment release, which comes before the engine stops the segment's executions in
     * memory.
     *
     * @param engine  the engine that releases the segment
     * @param segment the segment being released
     */
    public static void startReleaseOf(WorkflowEngine engine, Segment segment) {
        hibernationOf(engine).release(segment);
    }

    private static WorkflowEngineHibernationSupport hibernationOf(WorkflowEngine engine) {
        if (engine.hibernationSupport instanceof WorkflowEngineHibernationSupport support) {
            return support;
        }
        throw new IllegalStateException("Hibernation is not enabled for this engine.");
    }

    /**
     * Shortens how long an event waits for a full workflow.
     */
    public static void capacityTimeout(WorkflowEngine engine, Duration timeout) {
        engine.capacityTimeout = timeout;
    }
}
