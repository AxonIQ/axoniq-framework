/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;

import java.time.Duration;

/**
 * Review probe bridge for PR 799: reaches package-private engine state from the configuration-level probes.
 *
 * @author Mateusz Nowak
 */
public final class HibernationProbeBridge {

    private HibernationProbeBridge() {
    }

    /**
     * Shrinks the restore timeout of the given engine, which also bounds the load of a wake.
     *
     * @param engine  the engine
     * @param timeout the new restore timeout
     */
    public static void setRestoreTimeout(WorkflowEngine engine, Duration timeout) {
        engine.restoreTimeout = timeout;
    }

    /**
     * Whether the given segment owns the given workflow.
     *
     * @param segment    the segment
     * @param workflowId the workflow id
     * @return {@code true} when the segment owns the workflow
     */
    public static boolean ownedBy(Segment segment, String workflowId) {
        return WorkflowSegmentOwnership.ownedBy(segment, workflowId);
    }

    /**
     * Whether the execution of the given workflow is in memory but its body is not running.
     *
     * @param engine     the engine
     * @param workflowId the workflow id
     * @return {@code true} when an execution is held but not running
     */
    public static boolean isHeldButNotRunning(WorkflowEngine engine, String workflowId) {
        return engine.workflowExecutions()
                     .stream()
                     .anyMatch(execution -> execution.workflowId().equals(workflowId) && !execution.isRunning());
    }

    /**
     * Describes the processing context of the execution of the given workflow held in memory.
     *
     * @param engine     the engine
     * @param workflowId the workflow id
     * @return the lifecycle flags of that context, or {@code none} when no execution is held
     */
    public static String contextOf(WorkflowEngine engine, String workflowId) {
        return engine.workflowExecutions()
                     .stream()
                     .filter(execution -> execution.workflowId().equals(workflowId))
                     .findFirst()
                     .map(execution -> {
                         var context = execution.processingContext();
                         return "started=" + context.isStarted() + " committed=" + context.isCommitted()
                                 + " error=" + context.isError() + " completed=" + context.isCompleted();
                     })
                     .orElse("none");
    }

    /**
     * Returns the workflows the engine's checkpoint work index holds as unsafe.
     *
     * @param engine the engine
     * @return the unsafe workflow ids
     */
    public static java.util.Set<String> unsafeWorkflowIds(WorkflowEngine engine) {
        try {
            var field = WorkflowEngine.class.getDeclaredField("checkpointWorkIndex");
            field.setAccessible(true);
            return ((UnsafeCheckpointWorkIndex) field.get(engine)).unsafeWorkflowIds();
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }
}
