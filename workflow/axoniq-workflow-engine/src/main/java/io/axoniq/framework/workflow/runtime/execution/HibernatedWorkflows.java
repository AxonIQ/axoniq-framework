/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import org.axonframework.common.annotation.Internal;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * The workflows of one segment that hibernated, as the rows of a {@link WorkflowIndex} hold them.
 * <p>
 * A workflow counts as hibernated only when its row carries a wake time stored with the token, it still runs, and the
 * tail holds no lifecycle or wait event of it after that token. So a row that is outdated never hides a workflow that
 * must run.
 * <p>
 * Internal, because it is part of how the {@link WorkflowEngine} restores the workflows of a claimed segment.
 *
 * @param workflows the hibernated workflows by workflow identifier
 * @author Stefan Dragisic
 * @since 5.5.0
 */
@Internal
public record HibernatedWorkflows(Map<String, HibernatedWorkflow> workflows) {

    /**
     * No hibernated workflows, for a segment without wake times.
     */
    public static final HibernatedWorkflows NONE = new HibernatedWorkflows(Map.of());

    /**
     * Creates a record, copying the given workflows.
     *
     * @param workflows the hibernated workflows by workflow identifier
     */
    public HibernatedWorkflows {
        workflows = Map.copyOf(Objects.requireNonNull(workflows, "The workflows must not be null."));
    }

    /**
     * Returns the given workflow when it is hibernated.
     *
     * @param workflowId the identifier of the workflow
     * @return the hibernated workflow, or empty when it is not hibernated
     */
    public Optional<HibernatedWorkflow> hibernated(String workflowId) {
        return Optional.ofNullable(workflows.get(workflowId));
    }

    /**
     * A workflow that hibernated.
     *
     * @param wakesAt the nearest timeout of its open waits, which wakes it
     */
    public record HibernatedWorkflow(Instant wakesAt) {

        /**
         * Creates a hibernated workflow.
         *
         * @param wakesAt the nearest timeout of its open waits, which wakes it
         */
        public HibernatedWorkflow {
            Objects.requireNonNull(wakesAt, "The wake time must not be null.");
        }
    }
}
