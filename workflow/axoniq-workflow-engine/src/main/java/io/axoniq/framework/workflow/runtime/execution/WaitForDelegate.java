/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.workflow.dsl.api.EventCondition;
import io.axoniq.framework.workflow.dsl.api.EventNameCustomizer;
import io.axoniq.framework.workflow.dsl.api.StepInterruptedException;
import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.StepWaitInfo;
import io.axoniq.framework.workflow.dsl.api.WorkflowStepResult;
import io.axoniq.framework.workflow.runtime.api.execution.FutureResolutionTimeoutException;
import io.axoniq.framework.workflow.runtime.api.execution.context.WaitForPrimitive;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecutionOperations;
import io.axoniq.framework.workflow.runtime.util.FutureResolver;
import io.axoniq.framework.workflow.runtime.util.WorkflowStateUtils;
import org.axonframework.common.annotation.Internal;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;


/**
 * Delegate implementing {@link WaitForPrimitive}.
 *
 * @author Stefan Dragisic
 * @author Simon Zambrovski
 * @since 5.4.0
 */
@Internal
public class WaitForDelegate extends AbstractStepExecutor implements WaitForPrimitive {

    private static final Logger logger = LoggerFactory.getLogger(WaitForDelegate.class);
    private final EventWaitConditions eventWaitConditions;

    /**
     * Constructs the delegate.
     *
     * @param workflowExecutionOperations runtime primitive-operation surface
     * @param workflowExecution           workflow state.
     * @param runningSteps                running step registry
     * @param eventWaitConditions         event wait condition registry
     * @param reachedSteps                reached steps tracker
     * @param parentEventNameCustomizer   parent event name customizer.
     * @param clock                       clock for time calculations.
     * @param unitOfWorkFactory           unit of work factory for creation of new process contexts.
     * @param eventSink                   event sink to publish events.
     * @param executor                    executor to offload threads from main thread.
     * @param timeoutScheduler            scheduler for workflow step timeouts
     */
    @Internal
    public WaitForDelegate(
            WorkflowExecutionOperations workflowExecutionOperations,
            WorkflowExecution workflowExecution,
            RunningSteps runningSteps,
            EventWaitConditions eventWaitConditions,
            ReachedSteps reachedSteps,
            EventNameCustomizer parentEventNameCustomizer,
            Clock clock,
            WorkflowScheduler timeoutScheduler
    ) {
        super(workflowExecutionOperations,
              workflowExecution,
              runningSteps,
              reachedSteps,
              parentEventNameCustomizer,
              clock,
              timeoutScheduler);
        this.eventWaitConditions = Objects.requireNonNull(eventWaitConditions, "Event wait conditions are mandatory");
    }

    @Override
    public WorkflowStepResult waitForEvent(WaitForPrimitive.WaitForCommand command) {
        var stepName = command.stepName();
        var eventCondition = command.eventCondition();
        var resultPayloadReducer = command.resultPayloadReducer();
        var timeout = command.timeout();
        var eventNameCustomizer = command.eventNameCustomizer();
        logger.trace("WaitFor {} called from thread {}", stepName, Thread.currentThread());

        reachedSteps.record(stepName);

        acceptAllPendingTasksForStep(stepName);

        if (!workflowExecution.state().containsStep(stepName)) {
            reachedSteps.assertNoReplayDrift(workflowExecution.workflowId(), workflowExecution.state(), stepName);
            workflowExecution.appendTask(i ->
                                                 startedWaitForEvent(stepName,
                                                                     startedPayload(eventCondition,
                                                                                    clock.instant(),
                                                                                    timeout),
                                                                     eventNameCustomizer));
            try {
                workflowExecution.awaitStateChange(WorkflowStateUtils.stepStatus(stepName, StepStatus.STARTED));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new StepInterruptedException("Interrupted while awaiting step '" + stepName + "'", e);
            }
        }

        if (WorkflowStateUtils.isStepStatus(workflowExecution.state(), stepName, StepStatus.STARTED)) {
            var step = workflowExecution.state().getStep(stepName);
            var timeoutDeadline = recordedTimeout(workflowExecution, stepName)
                    .orElseGet(() -> step.timestamp().plus(timeout));
            var remainingTimeout = Duration.between(clock.instant(), timeoutDeadline);

            if (remainingTimeout.isNegative()) {
                workflowExecution.appendTask(i -> {
                    if (!WorkflowStateUtils.isStepTerminal(i.state(), stepName)) {
                        timedOutWaitForEvent(stepName, clock.instant(), eventNameCustomizer);
                    }
                });
            } else {
                // Register wait condition
                eventWaitConditions.add(stepName, eventCondition, resultPayloadReducer, eventNameCustomizer);
                var timeoutTask = timeoutScheduler.schedule(timeoutDeadline);
                timeoutTask.completion().thenRun(() -> workflowExecution.appendTask(i -> {
                    eventWaitConditions.remove(stepName);
                    runningSteps.remove(stepName);
                    if (WorkflowStateUtils.isStepActive(i.state(), stepName)) {
                        // Only timeout if the event has not already completed the step.
                        timedOutWaitForEvent(stepName, eventNameCustomizer);
                    }
                }));
                registerParkedStep(stepName, timeoutTask.completion(), timeoutTask::cancel, eventNameCustomizer,
                                   () -> eventWaitConditions.remove(stepName));
            }
        }

        return stateBased(stepName, eventNameCustomizer, workflowExecution);
    }

    /**
     * Receives an event message (because of wait condition) to trigger the wait for continuation.
     *
     * @param awaited event arrival information.
     */
    void eventReceived(EventWaitConditions.Awaited awaited) {
        // Cancel the timeout future since the awaited event has arrived
        runningSteps.cancelAndRemove(awaited.stepName(), false);
        var payload = eventMessagePayload(awaited.eventMessage());
        workflowExecution.appendTask(state -> {
            try {
                FutureResolver.resolve(
                        workflowExecution.processingContext(),
                        completedWaitForEvent(awaited.stepName(),
                                              payload,
                                              awaited.payloadReducer().name(),
                                              awaited.eventNameCustomizer())
                );
            } catch (FutureResolutionTimeoutException timeout) {
                throw timeout;
            } catch (Exception e) {
                logger.warn("Failed to publish completed event for step '{}': {}",
                            awaited.stepName(),
                            e.getMessage());
            }
        });
    }

    /**
     * Records a cancelled wait with the wait marker, like the wait's started and completed events. The list of open
     * waits sources only events with that marker, so without it a cancelled wait would stay open in that list.
     */
    @Override
    protected CompletableFuture<Void> cancelled(String stepName,
                                                @Nullable Throwable cause,
                                                EventNameCustomizer eventNameCustomizer) {
        return cancelledWaitForEvent(stepName, cause, eventNameCustomizer);
    }

    /**
     * Returns the time the given wait step times out at, read from the {@link StepWaitInfo} its STARTED event
     * recorded. A hibernated workflow is woken at the nearest of these times, so the wait and the hibernation both read
     * it here.
     *
     * @param workflowExecution the execution whose state holds the wait step
     * @param stepName          the name of the wait step
     * @return the recorded timeout, or empty when the step recorded none that can be read
     */
    static Optional<Instant> recordedTimeout(WorkflowExecution workflowExecution, String stepName) {
        var step = workflowExecution.state().getStep(stepName);
        var converter = workflowExecution.processingContext().component(EventConverter.class);
        if (step == null || converter == null) {
            return Optional.empty();
        }
        return Optional.ofNullable(converter.convert(step.result(), StepWaitInfo.class))
                       .map(StepWaitInfo::timeoutTime);
    }

    private StepWaitInfo startedPayload(EventCondition eventCondition, Instant startedAt, Duration timeout) {
        return new StepWaitInfo(startedAt,
                                eventCondition.qualifiedName().toString(),
                                eventCondition.associations(),
                                startedAt.plus(timeout));
    }
}
