/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.workflow.dsl.api.WorkflowContext;
import io.axoniq.framework.workflow.dsl.api.WorkflowState;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowConfiguration;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowContextFactory;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecutionFactory;
import io.axoniq.framework.workflow.runtime.util.MetadataUtils;
import org.axonframework.common.configuration.ComponentNotFoundException;
import org.axonframework.messaging.core.ApplicationContext;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.VersionedType;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.StubProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Rehydration on a segment claim must resolve the same set of definitions the replay path resolves, and one instance
 * that cannot be resolved at all must not take the segment down with it.
 * <p>
 * A body may move its recorded version forward with {@code ctx.migrateVersion(...)} to a version that no definition is
 * statically registered under. The replay path routes such an instance to the closest registered sibling; rehydration
 * used to look the version up exactly and throw when it did not match.
 * <p>
 * That throw was not contained either: the restores of a segment were joined with {@code allOf}, so a single failure
 * aborted the whole pass. The claim callback then failed, which the processor only logs, leaving every other instance
 * of that segment unrehydrated on a node that still reports healthy.
 */
class WorkflowEngineRestoreFaultIsolationTest {

    /**
     * One segment owning every workflow id, so both instances below land in the same restore pass.
     */
    private static final Segment ONLY_SEGMENT = new Segment(0, 0);

    private static final String MIGRATED_ID = "migrated-instance";
    private static final String HEALTHY_ID = "healthy-instance";
    private static final String UNRESOLVABLE_ID = "unresolvable-instance";

    private static final String MIGRATING_WORKFLOW = "MigratingWorkflow";
    private static final String HEALTHY_WORKFLOW = "HealthyWorkflow";
    /**
     * No definition is registered under this name at all: not exactly, not lower, not higher.
     */
    private static final String RETIRED_WORKFLOW = "RetiredWorkflow";
    /**
     * Ids whose body the engine started, in restore order.
     */
    private final List<String> bodyStarts = new ArrayList<>();
    private final EventSourcedRunningWorkflows runningWorkflows = new EventSourcedRunningWorkflows();
    private final Map<String, WorkflowState> statesById = new HashMap<>();
    private SimpleWorkflowConfigurationRegistry configurationRegistry;
    private WorkflowStore workflowStore;
    private WorkflowEngine workflowEngine;

    /**
     * Returns a real unit of work factory: the engine sources every restored instance in a unit of work of its own, so
     * a mock would hand it none.
     */
    private static UnitOfWorkFactory restoreUnitOfWorkFactory() {
        return new SimpleUnitOfWorkFactory(new ApplicationContext() {
            @Override
            public <C> C component(Class<C> type, String name) {
                throw new ComponentNotFoundException(type, name);
            }
        });
    }

    @BeforeEach
    void setUp() {
        configurationRegistry = new SimpleWorkflowConfigurationRegistry();
        workflowStore = mock(WorkflowStore.class);
        workflowEngine = new WorkflowEngine(
                configurationRegistry,
                new InMemoryWorkflowExecutionRepository(),
                mock(WorkflowCancellationService.class),
                workflowStore,
                restoreUnitOfWorkFactory()
        );
        workflowEngine.setCheckpointingSupport(new WorkflowEngineCheckpointingSupport(workflowEngine, 0L));
        when(workflowStore.loadRunningWorkflows(any()))
                .thenReturn(CompletableFuture.completedFuture(runningWorkflows));
        when(workflowStore.loadWaitAssociations(any()))
                .thenReturn(CompletableFuture.completedFuture(new EventSourcedWaitAssociations()));
    }

    /**
     * Fix (a): the recorded version is above every registered one, exactly what two forward
     * {@code ctx.migrateVersion(...)} bumps produce. Rehydration must route to the closest registered sibling, the way
     * {@code resolveDefinitionForReplay} does, instead of failing the lookup.
     */
    @Test
    void restoresAnInstanceWhoseRecordedVersionWasMigratedPastEveryRegisteredVersion() {
        registerDefinition(MIGRATING_WORKFLOW, "2.0.0");
        var state = restorable(MIGRATED_ID, MIGRATING_WORKFLOW, "2.2.0");

        assertThat(configurationRegistry.getWorkflowConfiguration(state.workflowDefinitionId()))
                .as("no definition is registered at the recorded version 2.2.0, so an exact lookup cannot restore it")
                .isEmpty();
        assertThat(configurationRegistry.findClosestRegisteredVersion(MIGRATING_WORKFLOW, "2.2.0"))
                .as("the replay path can resolve it, through the closest registered sibling")
                .isPresent();

        workflowEngine.restoreWorkflowsFor(ONLY_SEGMENT, null, sourcingContext(), new StubProcessingContext())
                      .join();

        assertThat(bodyStarts)
                .as("""
                            Instance '%s' recorded version 2.2.0 after two ctx.migrateVersion bumps, and only 2.0.0 is \
                            registered. Rehydration must route it to the closest registered sibling, as the replay path does. \
                            Failing the lookup strands a live workflow that the engine explicitly supports.""",
                    MIGRATED_ID)
                .containsExactly(MIGRATED_ID);
    }

    /**
     * Fix (b): an instance that cannot be resolved at all is skipped, and the rest of the segment is restored anyway.
     * <p>
     * Before the fix the restores were joined with {@code allOf}, so the unresolvable instance failed the claim and no
     * instance of the segment was ever rehydrated.
     */
    @Test
    void oneUnrestorableInstanceDoesNotStopTheRestOfTheSegmentFromBeingRestored() {
        registerDefinition(HEALTHY_WORKFLOW, "1.0.0");
        restorable(HEALTHY_ID, HEALTHY_WORKFLOW, "1.0.0");
        restorable(UNRESOLVABLE_ID, RETIRED_WORKFLOW, "1.0.0");

        assertThat(configurationRegistry.findClosestRegisteredVersion(RETIRED_WORKFLOW, "1.0.0"))
                .as("'%s' has no registered definition below or at its version", RETIRED_WORKFLOW).isEmpty();
        assertThat(configurationRegistry.findClosestHigherRegisteredVersion(RETIRED_WORKFLOW, "1.0.0"))
                .as("'%s' has no registered definition above its version either", RETIRED_WORKFLOW).isEmpty();
        assertThat(WorkflowSegmentOwnership.ownedBy(ONLY_SEGMENT, HEALTHY_ID)
                           && WorkflowSegmentOwnership.ownedBy(ONLY_SEGMENT, UNRESOLVABLE_ID))
                .as("both instances must be restored by the same segment claim for this oracle to mean anything")
                .isTrue();

        assertThatCode(() -> workflowEngine.restoreWorkflowsFor(ONLY_SEGMENT,
                                                                null,
                                                                sourcingContext(),
                                                                new StubProcessingContext())
                                           .join())
                .as("""
                            The claim of segment %s must survive an instance it cannot restore. Letting it fail aborts the \
                            restore pass of the whole segment; the processor only logs that, so the node keeps the segment \
                            while none of its instances is ever rehydrated.""", ONLY_SEGMENT)
                .doesNotThrowAnyException();

        assertThat(bodyStarts)
                .as("""
                            Bodies started by the claim of segment %s: %s. Instance '%s' cannot be resolved to a definition \
                            and is skipped, but '%s' can and must be running.""",
                    ONLY_SEGMENT, bodyStarts, UNRESOLVABLE_ID, HEALTHY_ID)
                .containsExactly(HEALTHY_ID);
        assertThat(workflowEngine.workflowExecutions())
                .as("the skipped instance is not materialized; it keeps its durable state for a later claim")
                .hasSize(1);
    }

    @Test
    void aFailedLoadOfTheOpenWaitsStillStartsTheRestoredWorkflows() {
        // given
        registerDefinition(HEALTHY_WORKFLOW, "1.0.0");
        restorable(HEALTHY_ID, HEALTHY_WORKFLOW, "1.0.0");
        when(workflowStore.loadWaitAssociations(any()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("open waits unavailable")));

        // when
        var restore = workflowEngine.restoreWorkflowsFor(ONLY_SEGMENT, null, sourcingContext(),
                                                         new StubProcessingContext());

        // then: without the open waits the segment hands every event to every workflow it owns, which is correct,
        // so the restored workflows can still run
        var failure = org.assertj.core.api.Assertions.catchThrowable(restore::join);
        assertThat(bodyStarts).containsExactly(HEALTHY_ID);
        assertThat(failure).isNull();
    }

    @Test
    void aSlowLoadOfTheOpenWaitsStillStartsTheRestoredWorkflows() {
        // given: the open waits take longer to load than the restore timeout
        registerDefinition(HEALTHY_WORKFLOW, "1.0.0");
        restorable(HEALTHY_ID, HEALTHY_WORKFLOW, "1.0.0");
        workflowEngine.restoreTimeout = Duration.ofMillis(200);
        when(workflowStore.loadWaitAssociations(any())).thenReturn(new CompletableFuture<>());

        // when
        var failure = org.assertj.core.api.Assertions.catchThrowable(() -> claim().join());

        // then: like a failed load, a slow one leaves the segment unloaded but still starts the restored workflows
        assertThat(bodyStarts).containsExactly(HEALTHY_ID);
        assertThat(failure).isNull();
    }

    @Test
    void openWaitsThatFinishLoadingAfterTheirClaimGaveUpDoNotMarkALaterClaimLoaded() throws Exception {
        // given: the first claim's load of the open waits outlives the restore timeout, then the segment is
        // released and claimed again, and the second claim's load has not finished yet
        registerDefinition(HEALTHY_WORKFLOW, "1.0.0");
        restorable(HEALTHY_ID, HEALTHY_WORKFLOW, "1.0.0");
        workflowEngine.restoreTimeout = Duration.ofMillis(200);
        var firstLoad = new CompletableFuture<WaitAssociations>();
        var secondLoad = new CompletableFuture<WaitAssociations>();
        when(workflowStore.loadWaitAssociations(any())).thenReturn(firstLoad, secondLoad);
        org.assertj.core.api.Assertions.catchThrowable(() -> claim().join());
        workflowEngine.releaseWorkflowsFor(ONLY_SEGMENT).join();
        var secondClaim = claim();

        // when: the first claim's load finishes now, with the open waits as they were when it read them
        firstLoad.complete(new EventSourcedWaitAssociations());

        // then: until the second claim has its own open waits, the segment must hand each event to every
        // workflow it owns; an outdated list would hide waits opened since the first claim read it
        assertThat(waitIndex().isLoaded(ONLY_SEGMENT)).isFalse();
        secondLoad.complete(new EventSourcedWaitAssociations());
        org.assertj.core.api.Assertions.catchThrowable(secondClaim::join);
    }

    private CompletableFuture<Void> claim() {
        return workflowEngine.restoreWorkflowsFor(ONLY_SEGMENT, null, sourcingContext(), new StubProcessingContext());
    }

    /**
     * Reads the engine's index of open waits, which has no accessor of its own.
     */
    private WaitAssociationIndex waitIndex() throws ReflectiveOperationException {
        var field = WorkflowEngine.class.getDeclaredField("waitIndex");
        field.setAccessible(true);
        return (WaitAssociationIndex) field.get(workflowEngine);
    }

    /**
     * Registers a definition whose restored execution records its own body start.
     */
    @SuppressWarnings("unchecked")
    private void registerDefinition(String workflowName, String workflowVersion) {
        WorkflowConfiguration<WorkflowContext> configuration = mock(WorkflowConfiguration.class);
        when(configuration.workflowName()).thenReturn(workflowName);
        when(configuration.workflowVersion()).thenReturn(workflowVersion);

        WorkflowContextFactory<WorkflowContext> contextFactory = mock(WorkflowContextFactory.class);
        WorkflowExecutionFactory executionFactory = mock(WorkflowExecutionFactory.class);
        when(configuration.workflowContextFactory()).thenReturn(contextFactory);
        when(configuration.workflowExecutionFactory()).thenReturn(executionFactory);
        doAnswer(contextInvocation -> {
            var workflowId = contextInvocation.<String>getArgument(1);
            var execution = WorkflowExecutionFixture.mockExecution(workflowId, stateOf(workflowId), false);
            WorkflowExecutionFixture.recordBodyStartOn(execution, bodyStarts::add, workflowId);
            var workflowContext = mock(WorkflowContext.class);
            when(executionFactory.create(workflowContext)).thenReturn(execution);
            return workflowContext;
        }).when(contextFactory).createContext(anyMap(), any(), any(), eq(configuration));

        configurationRegistry.register(new QualifiedName(workflowName + "Started"), configuration);
    }

    /**
     * Makes {@code workflowId} a running workflow whose durable state records the given definition.
     */
    private WorkflowState restorable(String workflowId, String workflowName, String recordedVersion) {
        var state = mock(WorkflowState.class);
        when(state.workflowDefinitionId())
                .thenReturn(VersionedType.of(new QualifiedName(workflowName), recordedVersion));
        when(state.workflowStatus()).thenReturn(WorkflowStatus.STARTED);
        when(state.payload()).thenReturn(Map.of("id", workflowId));
        statesById.put(workflowId, state);
        runningWorkflows.evolve(MetadataUtils.create(workflowId, WorkflowStatus.STARTED));
        when(workflowStore.loadWorkflow(eq(workflowId), any()))
                .thenReturn(CompletableFuture.completedFuture(state));
        return state;
    }

    private WorkflowState stateOf(String workflowId) {
        return statesById.get(workflowId);
    }

    private ProcessingContext sourcingContext() {
        return new StubProcessingContext();
    }
}
