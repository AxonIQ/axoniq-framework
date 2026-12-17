/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.concurrent.CompletableFuture;

/**
 * Stands in for the cancellation of a hibernated workflow. It wakes the workflow and queues the request as a task of
 * the restored execution before its body starts, the way an event that wakes a workflow is queued.
 * <p>
 * A restored body will not run any tasks before it hits the point where it hibernated, because every earlier wait is
 * answered from its recorded state. So the request runs once the body replayed its steps and they are registered again.
 * <p>
 * The {@link WorkflowEngineHibernationSupport} registers one for a workflow when the workflow hibernates.
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
final class HibernatedWorkflowCancellation implements WorkflowCancellation {

    private final String workflowId;
    private final WorkflowEngineHibernationSupport hibernation;
    private final WorkflowCancellationService cancellationService;

    /**
     * Creates the stand-in cancellation of the given hibernated workflow.
     *
     * @param workflowId          the identifier of the hibernated workflow
     * @param hibernation         the hibernation support that wakes the workflow
     * @param cancellationService the registrations a request goes to once the workflow is restored
     */
    HibernatedWorkflowCancellation(String workflowId,
                                   WorkflowEngineHibernationSupport hibernation,
                                   WorkflowCancellationService cancellationService) {
        this.workflowId = Objects.requireNonNull(workflowId, "The workflow id must not be null.");
        this.hibernation = Objects.requireNonNull(hibernation, "The hibernation support must not be null.");
        this.cancellationService = Objects.requireNonNull(cancellationService,
                                                          "The WorkflowCancellationService must not be null.");
    }

    @Override
    public CompletableFuture<Boolean> requestStepCancellation(String stepName, @Nullable Throwable cause) {
        return hibernation.wakeThen(
                workflowId, () -> cancellationService.requestStepCancellation(workflowId, stepName, cause)
        );
    }

    @Override
    public CompletableFuture<Integer> requestCancellationOfAllSteps(@Nullable Throwable cause) {
        return hibernation.wakeThen(
                workflowId, () -> cancellationService.requestCancellationOfAllSteps(workflowId, cause)
        );
    }

    @Override
    public CompletableFuture<Void> requestWorkflowCancellation(@Nullable Throwable cause) {
        return hibernation.wakeThen(
                workflowId, () -> cancellationService.requestWorkflowCancellation(workflowId, cause)
        );
    }
}
