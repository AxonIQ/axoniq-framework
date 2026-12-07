/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.workflow.dsl.api.WorkflowContext;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowConfiguration;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.junit.jupiter.api.*;

import java.time.Clock;
import java.util.Map;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer.Builder.defaults;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Probe: an execution must report unsafe checkpoint work from the moment a task is queued until that task ran. The
 * driver loop removes the task from the queue first and marks it active afterwards, so for a moment a task that has
 * not run is neither queued nor active.
 */
class WorkflowExecutionCheckpointSafetyProbeTest {

    private static final int TASKS = 20_000;
    private static final ExecutorService EXECUTOR = Executors.newVirtualThreadPerTaskExecutor();

    @Test
    void executionReportsUnsafeCheckpointWorkWhileATaskIsPendingButNotYetRunning() throws Exception {
        // given: an execution whose tasks are run by a driver thread parked in awaitStateChange
        var execution = execution();
        var started = new AtomicInteger();
        var offered = new AtomicInteger();
        var done = new AtomicBoolean();
        var driver = Thread.ofPlatform().start(() -> {
            try {
                execution.awaitStateChange(state -> done.get());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        var violations = new AtomicInteger();
        var sampler = Thread.ofPlatform().start(() -> {
            while (!done.get()) {
                var startedBefore = started.get();
                var pending = offered.get() > startedBefore;
                var unsafe = execution.hasUnsafeCheckpointWork();
                if (pending && !unsafe && started.get() == startedBefore) {
                    violations.incrementAndGet();
                }
            }
        });

        // when: tasks are queued one at a time, each after the previous one ran
        for (int i = 1; i <= TASKS; i++) {
            execution.appendTask(ignored -> started.incrementAndGet());
            offered.incrementAndGet();
            var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (started.get() < i && System.nanoTime() < deadline) {
                Thread.onSpinWait();
            }
        }
        done.set(true);
        execution.appendTask(ignored -> {
        });
        driver.join(5000);
        sampler.join(5000);

        // then
        System.out.println("PROBE-UNSAFE-WINDOW tasks=" + TASKS + " samplesOfSafeWhileTaskPending=" + violations.get());
        assertThat(violations.get())
                .as("samples that saw no unsafe checkpoint work while a queued task had not started")
                .isZero();
    }

    @SuppressWarnings("unchecked")
    private static SimpleWorkflowExecution execution() {
        WorkflowConfiguration<WorkflowContext> configuration = mock(WorkflowConfiguration.class);
        when(configuration.workflowName()).thenReturn("test-workflow");
        when(configuration.workflowVersion()).thenReturn("1.0.0");
        when(configuration.eventNameCustomizer()).thenReturn(defaults());
        when(configuration.workflowStatusChangeListeners()).thenReturn(Map.of());
        var processingContext = mock(ProcessingContext.class);
        when(processingContext.resources()).thenReturn(Map.of());
        when(processingContext.component(UnitOfWorkFactory.class))
                .thenReturn(new SimpleUnitOfWorkFactory(processingContext));
        when(processingContext.component(Clock.class)).thenReturn(Clock.systemUTC());
        when(processingContext.component(EventStore.class)).thenReturn(mock(EventStore.class));
        when(processingContext.component(EventConverter.class)).thenReturn(TestEventConverter.INSTANCE);
        when(processingContext.component(WorkflowScheduler.class)).thenReturn(new ControllableWorkflowScheduler());
        when(processingContext.component(ExecuteStepActionResolver.class))
                .thenReturn(new DefaultExecuteStepActionResolver());
        when(processingContext.component(eq(ExecutorService.class), any())).thenReturn(EXECUTOR);
        when(processingContext.component(eq(Executor.class), any())).thenReturn(EXECUTOR);
        return new SimpleWorkflowExecution("workflow-id", Map.of(), processingContext, configuration,
                                           mock(WorkflowContext.class));
    }
}
