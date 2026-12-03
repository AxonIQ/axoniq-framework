/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Runs the cancellation requests of one execution while it is in memory. Once the execution hibernated, a request goes
 * to the registration that replaced this one: the {@link HibernatedWorkflowCancellation stand-in} of the hibernated
 * workflow, or the cancellation of the restored execution. A workflow that left the engine otherwise, because it ended
 * or its segment was released, keeps the behavior of its own cancellation.
 * <p>
 * The {@link WorkflowEngineHibernationSupport} wraps the cancellation of every execution of an engine with hibernation
 * enabled in one of these.
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
final class HibernationAwareWorkflowCancellation implements WorkflowCancellation.Request {

    private final WorkflowExecution execution;
    private final WorkflowCancellation delegate;
    private final WorkflowEngineHibernationSupport hibernation;
    private final WorkflowCancellationService cancellationService;

    /**
     * Creates the cancellation of the given execution.
     *
     * @param execution           the execution the cancellation belongs to
     * @param delegate            the cancellation of the execution, used while it is in memory
     * @param hibernation         the hibernation support that tells whether the execution is in memory
     * @param cancellationService the registrations a request goes to once the execution hibernated
     */
    HibernationAwareWorkflowCancellation(WorkflowExecution execution,
                                         WorkflowCancellation delegate,
                                         WorkflowEngineHibernationSupport hibernation,
                                         WorkflowCancellationService cancellationService) {
        this.execution = Objects.requireNonNull(execution, "The WorkflowExecution must not be null.");
        this.delegate = Objects.requireNonNull(delegate, "The WorkflowCancellation must not be null.");
        this.hibernation = Objects.requireNonNull(hibernation, "The hibernation support must not be null.");
        this.cancellationService = Objects.requireNonNull(cancellationService,
                                                          "The WorkflowCancellationService must not be null.");
    }

    @Override
    public CompletableFuture<Boolean> requestStepCancellation(String stepName, @Nullable Throwable cause) {
        return whileInMemory(
                cancellation -> cancellation.requestStepCancellation(stepName, cause),
                () -> cancellationService.requestStepCancellation(execution.workflowId(), stepName, cause)
        );
    }

    @Override
    public CompletableFuture<Integer> requestCancellationOfAllSteps(@Nullable Throwable cause) {
        return whileInMemory(
                cancellation -> cancellation.requestCancellationOfAllSteps(cause),
                () -> cancellationService.requestCancellationOfAllSteps(execution.workflowId(), cause)
        );
    }

    @Override
    public CompletableFuture<Void> requestWorkflowCancellation(@Nullable Throwable cause) {
        return whileInMemory(
                cancellation -> cancellation.requestWorkflowCancellation(cause),
                () -> cancellationService.requestWorkflowCancellation(execution.workflowId(), cause)
        );
    }

    @Override
    public boolean hasPendingWorkflowCancellation() {
        return delegate instanceof WorkflowCancellation.Request request
                && request.hasPendingWorkflowCancellation();
    }

    @Override
    public WorkflowCancellation.@Nullable PendingRequest consumeWorkflowCancellation() {
        return delegate instanceof WorkflowCancellation.Request request
                ? request.consumeWorkflowCancellation()
                : null;
    }

    @Override
    public void abortPendingWorkflowCancellation(CancellationException reason) {
        if (delegate instanceof WorkflowCancellation.Request request) {
            request.abortPendingWorkflowCancellation(reason);
        }
    }

    private <T> CompletableFuture<T> whileInMemory(Function<WorkflowCancellation, CompletableFuture<T>> request,
                                                   Supplier<CompletableFuture<T>> afterHibernation) {
        var result = hibernation.runWhileInMemory(execution, () -> request.apply(delegate));
        return result != null ? result : afterHibernation.get();
    }
}
