/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationSupport.SegmentClaim;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.jspecify.annotations.Nullable;

import java.util.Objects;

/**
 * The hooks a {@link WorkflowEngine} hands its events, executions and segment claims to, so hibernation stays out of
 * the engine itself.
 * <p>
 * The engine uses a {@link WorkflowEngineHibernationSupport} when the hibernation setting of the workflow module is
 * enabled, and {@link #disabled(WorkflowExecutionRepository)} otherwise, which keeps every workflow in memory. So the
 * engine calls these hooks without checking whether hibernation is enabled.
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
sealed interface WorkflowEngineHibernation
        permits WorkflowEngineHibernationSupport, WorkflowEngineHibernation.Disabled {

    /**
     * Returns the hooks of an engine without hibernation: every workflow stays in memory, and each hook only does what
     * the engine needs without hibernation.
     *
     * @param repository the repository of the engine's executions, which events are delivered through
     * @return the hooks of an engine without hibernation
     */
    static WorkflowEngineHibernation disabled(WorkflowExecutionRepository repository) {
        return new Disabled(repository);
    }

    /**
     * Starts hibernating idle workflows. Invoked when the engine starts.
     */
    void start();

    /**
     * Stops hibernating idle workflows and forgets the hibernated ones. Invoked when the engine shuts down.
     */
    void stop();

    /**
     * Lets the given execution hibernate, which the engine just added to its repository.
     *
     * @param execution the execution that may hibernate from now on
     */
    void allow(WorkflowExecution execution);

    /**
     * Delivers the event to the given workflow.
     *
     * @param workflowId the identifier of the workflow the event is for
     * @param event      the event to deliver
     * @param context    the context of the event, handed to the workflow with the event
     * @return {@code false} when the workflow does not run on this engine, which is expected in multi-module setups
     */
    boolean deliver(String workflowId, EventMessage event, ProcessingContext context);

    /**
     * Whether a start for the given workflow id is a duplicate of a hibernated workflow.
     *
     * @param workflowId the identifier of the workflow to start
     * @return {@code true} when the start is a duplicate
     */
    boolean isDuplicateOfHibernated(String workflowId);

    /**
     * Whether the given segment must keep its stored token where it is, because of events a hibernated workflow did
     * not receive yet.
     *
     * @param segment the segment whose checkpoint is asked for
     * @return {@code true} when the segment keeps its stored token
     */
    boolean holdsCheckpoint(Segment segment);

    /**
     * Starts a claim of the given segment.
     *
     * @param segment the segment being claimed
     * @return the claim, which the engine hands to {@link #claimed(SegmentClaim)} once the segment is restored
     */
    SegmentClaim claiming(Segment segment);

    /**
     * Completes the given claim, once the engine restored its segment.
     *
     * @param claim the claim {@link #claiming(Segment)} returned
     */
    void claimed(SegmentClaim claim);

    /**
     * Keeps the given workflow of a claimed segment hibernated instead of restoring it. Its row in the
     * {@link WorkflowIndex} carries a wake time stored with the token, and no event of it follows that token.
     *
     * @param workflowId the identifier of the workflow
     * @param segment    the claimed segment that owns it
     * @param workflow   the hibernated workflow, as its row recorded it
     * @param claim      the claim {@link #claiming(Segment)} returned
     * @return {@code false} when the claim must restore the workflow instead
     */
    boolean adopt(String workflowId,
                  Segment segment,
                  HibernatedWorkflows.HibernatedWorkflow workflow,
                  SegmentClaim claim);

    /**
     * Lets the workflows adopted by the claim of the given segment wake, once that claim started its restored
     * executions.
     *
     * @param segment the segment whose restored executions started, or {@code null} outside a segmented processor
     */
    void arm(@Nullable Segment segment);

    /**
     * Forgets the hibernated workflows of the given released segment.
     *
     * @param segment the released segment
     */
    void release(Segment segment);

    /**
     * The hooks of an engine without hibernation. Delivers each event to the execution in memory and does nothing
     * else.
     *
     * @param repository the repository of the engine's executions
     */
    record Disabled(WorkflowExecutionRepository repository) implements WorkflowEngineHibernation {

        /**
         * Creates the hooks of an engine without hibernation.
         *
         * @param repository the repository of the engine's executions
         */
        public Disabled {
            Objects.requireNonNull(repository, "The WorkflowExecutionRepository must not be null.");
        }

        @Override
        public void start() {
        }

        @Override
        public void stop() {
        }

        @Override
        public void allow(WorkflowExecution execution) {
        }

        @Override
        public boolean deliver(String workflowId, EventMessage event, ProcessingContext context) {
            var execution = repository.findById(workflowId);
            execution.ifPresent(found -> found.onEvent(event, context));
            return execution.isPresent();
        }

        @Override
        public boolean isDuplicateOfHibernated(String workflowId) {
            return false;
        }

        @Override
        public boolean holdsCheckpoint(Segment segment) {
            return false;
        }

        @Override
        public SegmentClaim claiming(Segment segment) {
            return new SegmentClaim(segment);
        }

        @Override
        public void claimed(SegmentClaim claim) {
        }

        @Override
        public boolean adopt(String workflowId,
                             Segment segment,
                             HibernatedWorkflows.HibernatedWorkflow workflow,
                             SegmentClaim claim) {
            return false;
        }

        @Override
        public void arm(@Nullable Segment segment) {
        }

        @Override
        public void release(Segment segment) {
        }
    }
}
