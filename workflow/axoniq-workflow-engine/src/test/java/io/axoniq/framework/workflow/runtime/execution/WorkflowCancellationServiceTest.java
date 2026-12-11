/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.WorkflowContext;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowConfiguration;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowContextFactory;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowDefinition;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecutionFactory;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowIdProvider;
import io.axoniq.framework.workflow.runtime.util.MetadataUtils;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.junit.jupiter.api.*;

import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer.Builder.defaults;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * @author Simon Zambrovski
 */
class WorkflowCancellationServiceTest {

    private static final String WORKFLOW_ID = "workflow-id";

    private final List<ExecutorService> executorServices = new ArrayList<>();

    private static void assertNoRunningWorkflow(WorkflowCancellationService service, String workflowId) {
        assertThatThrownBy(() -> service.requestWorkflowCancellation(workflowId, null))
                .isInstanceOf(NoSuchElementException.class)
                .hasMessage("No running workflow found with id '" + workflowId + "'");
    }

    @AfterEach
    void shutDownExecutors() {
        executorServices.forEach(ExecutorService::shutdownNow);
    }

    @Test
    void cancellationRequestsDelegateToRegisteredCoordinator() {
        var service = new WorkflowCancellationService();
        var cancellation = mock(WorkflowCancellation.class);
        var stepCause = new IllegalStateException("step cancellation");
        var runningStepsCause = new IllegalStateException("running step cancellations");
        var workflowCause = new IllegalStateException("workflow cancellation");
        var stepCancellation = CompletableFuture.completedFuture(true);
        var runningStepCancellations = CompletableFuture.completedFuture(2);
        var workflowCancellation = CompletableFuture.<Void>completedFuture(null);
        service.register(WORKFLOW_ID, cancellation);
        when(cancellation.requestStepCancellation("step", stepCause)).thenReturn(stepCancellation);
        when(cancellation.requestCancellationOfAllSteps(runningStepsCause)).thenReturn(runningStepCancellations);
        when(cancellation.requestWorkflowCancellation(workflowCause)).thenReturn(workflowCancellation);

        assertThat(service.requestStepCancellation(WORKFLOW_ID, "step", stepCause)).isSameAs(stepCancellation);
        assertThat(service.requestCancellationOfAllSteps(WORKFLOW_ID, runningStepsCause))
                .isSameAs(runningStepCancellations);
        assertThat(service.requestWorkflowCancellation(WORKFLOW_ID, workflowCause)).isSameAs(workflowCancellation);

        verify(cancellation).requestStepCancellation("step", stepCause);
        verify(cancellation).requestCancellationOfAllSteps(runningStepsCause);
        verify(cancellation).requestWorkflowCancellation(workflowCause);
    }

    @Test
    void unregisterAndClearRemoveCancellationCoordinators() {
        var service = new WorkflowCancellationService();
        var firstCancellation = mock(WorkflowCancellation.class);
        var secondCancellation = mock(WorkflowCancellation.class);
        service.register("first", firstCancellation);
        service.register("second", secondCancellation);

        service.unregister("first");

        assertNoRunningWorkflow(service, "first");
        service.requestWorkflowCancellation("second", null);
        verify(secondCancellation).requestWorkflowCancellation(null);

        service.clear();

        assertNoRunningWorkflow(service, "second");
    }

    @Test
    void unregisterAndClearCloseTheirCancellationCoordinators() {
        var service = new WorkflowCancellationService();
        var firstCancellation = mock(WorkflowCancellation.Request.class);
        var secondCancellation = mock(WorkflowCancellation.Request.class);
        service.register("first", firstCancellation);
        service.register("second", secondCancellation);

        service.unregister("first");
        service.clear();

        verify(firstCancellation).close(any(CancellationException.class));
        verify(secondCancellation).close(any(CancellationException.class));
    }

    @Test
    void cancellationRequestsForUnknownWorkflowThrowNoSuchElementException() {
        var service = new WorkflowCancellationService();

        assertNoRunningWorkflow(service, WORKFLOW_ID);
        assertThatThrownBy(() -> service.requestStepCancellation(WORKFLOW_ID, "step", null))
                .isInstanceOf(NoSuchElementException.class)
                .hasMessage("No running workflow found with id 'workflow-id'");
        assertThatThrownBy(() -> service.requestCancellationOfAllSteps(WORKFLOW_ID, null))
                .isInstanceOf(NoSuchElementException.class)
                .hasMessage("No running workflow found with id 'workflow-id'");
    }

    @Nested
    class WhenReplaced {

        private final WorkflowCancellationService service = new WorkflowCancellationService();

        @Test
        void failsAWorkflowCancellationThatReachedTheReplacedCoordinator() {
            // given
            service.register("workflow-id", requestForRealExecution());
            var request = service.requestWorkflowCancellation("workflow-id", null);

            // when
            service.register("workflow-id", requestForRealExecution());

            // then
            assertThat(request).isCompletedExceptionally();
            assertThatThrownBy(request::join)
                    .isInstanceOf(CancellationException.class)
                    .satisfies(error -> assertThat(error.getCause() == null ? error : error.getCause())
                            .isInstanceOf(CancellationException.class)
                            .hasMessageContaining("request it again"));
        }

        @Test
        void failsAStepCancellationThatReachedTheReplacedCoordinator() {
            // given
            var execution = realExecution();
            execution.onEvent(stepStarted("approval"), execution.processingContext());
            service.register("workflow-id", execution.workflowCancellation());
            var request = service.requestStepCancellation("workflow-id", "approval", null);
            assertThat(request).isNotDone();

            // when
            service.register("workflow-id", requestForRealExecution());

            // then
            assertThat(request).isCompletedExceptionally();
            assertThatThrownBy(request::join)
                    .isInstanceOf(CancellationException.class)
                    .satisfies(error -> assertThat(error.getCause() == null ? error : error.getCause())
                            .isInstanceOf(CancellationException.class)
                            .hasMessageContaining("request it again"));
        }

        @Test
        void failsEveryLaterRequestOnTheReplacedCoordinator() {
            // given
            var replaced = requestForRealExecution();
            service.register("workflow-id", replaced);

            // when
            service.register("workflow-id", requestForRealExecution());

            // then
            var later = replaced.requestWorkflowCancellation(null);
            assertThat(later).isCompletedExceptionally();
            assertThatThrownBy(later::join)
                    .isInstanceOf(CancellationException.class)
                    .satisfies(error -> assertThat(error.getCause() == null ? error : error.getCause())
                            .isInstanceOf(CancellationException.class)
                            .hasMessageContaining("request it again"));
            assertThat(replaced.hasPendingWorkflowCancellation()).isFalse();
        }

        @Test
        void failsAnAllStepsCancellationOnTheReplacedCoordinatorWhoseStepsWereCleared() {
            // given
            var replaced = requestForRealExecution();
            service.register("workflow-id", replaced);

            // when
            service.register("workflow-id", requestForRealExecution());

            // then
            // a replaced execution stops and clears its running steps, so the caller must be told to ask again
            var later = replaced.requestCancellationOfAllSteps(null);
            assertThat(later).isCompletedExceptionally();
            assertThatThrownBy(later::join)
                    .isInstanceOf(CancellationException.class)
                    .satisfies(error -> assertThat(error.getCause() == null ? error : error.getCause())
                            .isInstanceOf(CancellationException.class)
                            .hasMessageContaining("request it again"));
        }

        private static GenericEventMessage stepStarted(String stepName) {
            return new GenericEventMessage(
                    new MessageType("io.acme.ApprovalStarted"),
                    Map.of(),
                    MetadataUtils.create("workflow-id", stepName, StepStatus.STARTED)
            );
        }
    }

    private DefaultWorkflowCancellation requestForRealExecution() {
        return (DefaultWorkflowCancellation) realExecution().workflowCancellation();
    }

    private SimpleWorkflowExecution realExecution() {
        var processingContext = mock(ProcessingContext.class);
        when(processingContext.component(UnitOfWorkFactory.class)).thenReturn(new SimpleUnitOfWorkFactory(
                processingContext));
        when(processingContext.component(Clock.class)).thenReturn(Clock.systemUTC());
        when(processingContext.component(EventStore.class)).thenReturn(mock(EventStore.class));
        when(processingContext.component(WorkflowScheduler.class)).thenReturn(new ControllableWorkflowScheduler());
        when(processingContext.component(ExecuteStepActionResolver.class)).thenReturn(new DefaultExecuteStepActionResolver());

        var executor = Executors.newSingleThreadExecutor();
        executorServices.add(executor);
        when(processingContext.component(eq(ExecutorService.class), any())).thenReturn(executor);
        return new SimpleWorkflowExecution(
                "workflow-id", Map.of(), processingContext, new TestWorkflowConfiguration(), mock(WorkflowContext.class)
        );
    }

    private static final class TestWorkflowConfiguration implements WorkflowConfiguration<WorkflowContext> {

        @Override
        public Class<WorkflowContext> getWorkflowContextType() {
            return WorkflowContext.class;
        }

        @Override
        public WorkflowDefinition<WorkflowContext> workflowDefinition() {
            throw new UnsupportedOperationException("The workflow definition is not used by this test");
        }

        @Override
        public WorkflowContextFactory<WorkflowContext> workflowContextFactory() {
            throw new UnsupportedOperationException("The workflow context factory is not used by this test");
        }

        @Override
        public WorkflowExecutionFactory workflowExecutionFactory() {
            throw new UnsupportedOperationException("The workflow execution factory is not used by this test");
        }

        @Override
        public WorkflowIdProvider workflowIdProvider() {
            throw new UnsupportedOperationException("The workflow id provider is not used by this test");
        }

        @Override
        public String workflowName() {
            return "test-workflow";
        }

        @Override
        public DefaultEventNameCustomizer eventNameCustomizer() {
            return defaults();
        }
    }
}
