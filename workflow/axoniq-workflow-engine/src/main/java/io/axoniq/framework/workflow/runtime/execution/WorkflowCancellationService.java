/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import org.axonframework.common.annotation.Internal;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.common.infra.DescribableComponent;
import org.jspecify.annotations.Nullable;

import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Internal entry point for requesting cancellation of running workflows by identifier.
 * <p>
 * The service associates each live workflow id with its per-execution {@link WorkflowCancellation} coordinator. It does
 * not implement cancellation policy itself; it locates the coordinator that schedules cancellation safely on the
 * workflow control thread. A future user-facing workflow manager can delegate to this service without exposing the
 * execution implementation.
 *
 * @author Simon Zambrovski
 * @author Stefan Dragisic
 * @since 5.4.0
 */
@Internal
public final class WorkflowCancellationService implements DescribableComponent {

    private final ConcurrentHashMap<String, WorkflowCancellation> cancellations = new ConcurrentHashMap<>();

    private static void close(@Nullable WorkflowCancellation cancellation, String reason) {
        if (cancellation instanceof WorkflowCancellation.Request request) {
            request.close(new CancellationException(reason));
        }
    }

    /**
     * Registers the cancellation coordinator for a live workflow. A coordinator it replaces is closed, so a request
     * that still reaches the replaced one fails instead of waiting for an execution that left. The caller may request
     * the cancellation again, which reaches the given coordinator.
     *
     * @param workflowId   identifier of the live workflow
     * @param cancellation cancellation coordinator to register
     */
    void register(String workflowId, WorkflowCancellation cancellation) {
        var replaced = cancellations.put(Objects.requireNonNull(workflowId, "Workflow id is mandatory"),
                                         Objects.requireNonNull(cancellation, "Workflow cancellation is mandatory"));
        if (replaced != cancellation) {
            close(replaced, "Workflow execution was replaced before cancellation was performed; request it again");
        }
    }

    /**
     * Removes the cancellation coordinator associated with a workflow.
     *
     * @param workflowId identifier of the workflow that is no longer live
     */
    void unregister(String workflowId) {
        var cancellation = cancellations.remove(Objects.requireNonNull(workflowId, "Workflow id is mandatory"));
        close(cancellation, "Workflow execution completed before cancellation was performed");
    }

    /**
     * Removes every registered workflow cancellation coordinator.
     */
    void clear() {
        cancellations.values().forEach(cancellation -> close(
                cancellation, "Workflow engine shut down before cancellation was performed"));
        cancellations.clear();
    }

    /**
     * Returns the identifiers of the workflows for which cancellation can currently be requested.
     *
     * @return a snapshot of the registered workflow identifiers
     */
    Set<String> registeredWorkflowIds() {
        return Set.copyOf(cancellations.keySet());
    }

    /**
     * Requests cooperative cancellation of one workflow step.
     *
     * @param workflowId identifier of the workflow containing the step
     * @param stepName   name of the step to cancel
     * @param cause      optional reason for the cancellation
     * @return a future completing with {@code true} when a terminal step cancellation was recorded, or {@code false}
     * when the step was unknown or already terminal
     */
    public CompletableFuture<Boolean> requestStepCancellation(String workflowId,
                                                              String stepName,
                                                              @Nullable Throwable cause) {
        return cancellationFor(workflowId).requestStepCancellation(stepName, cause);
    }

    /**
     * Requests cooperative cancellation of every currently-running step without terminating the workflow.
     *
     * @param workflowId identifier of the workflow whose steps to cancel
     * @param cause      optional reason for the cancellation
     * @return a future completing with the number of steps for which terminal cancellation was recorded
     */
    public CompletableFuture<Integer> requestCancellationOfAllSteps(String workflowId,
                                                                    @Nullable Throwable cause) {
        return cancellationFor(workflowId).requestCancellationOfAllSteps(cause);
    }

    /**
     * Requests cancellation of a workflow.
     *
     * @param workflowId identifier of the workflow to cancel
     * @param cause      optional reason for the cancellation
     * @return a future completing after the workflow cancellation event is durable and the workflow body was woken
     */
    public CompletableFuture<Void> requestWorkflowCancellation(String workflowId, @Nullable Throwable cause) {
        return cancellationFor(workflowId).requestWorkflowCancellation(cause);
    }

    /**
     * Describes the workflow identifiers for which cancellation can currently be requested.
     *
     * @param descriptor descriptor receiving the component properties
     */
    @Override
    public void describeTo(ComponentDescriptor descriptor) {
        descriptor.describeProperty("registeredWorkflowIds", cancellations.keySet().stream().toList());
    }

    private WorkflowCancellation cancellationFor(String workflowId) {
        var cancellation = cancellations.get(Objects.requireNonNull(workflowId, "Workflow id is mandatory"));
        if (cancellation == null) {
            throw new NoSuchElementException("No running workflow found with id '" + workflowId + "'");
        }
        return cancellation;
    }
}
