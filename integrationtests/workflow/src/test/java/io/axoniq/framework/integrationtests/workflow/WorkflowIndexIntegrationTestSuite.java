/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.integrationtests.workflow;

import io.axoniq.framework.axonserver.connector.configuration.AxonServerConfigurationEnhancer;
import io.axoniq.framework.workflow.configuration.WorkflowConfigurer;
import io.axoniq.framework.workflow.configuration.WorkflowModule;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowConfiguration;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import io.axoniq.framework.workflow.runtime.association.Associations;
import io.axoniq.framework.workflow.runtime.execution.AbstractWorkflowContext;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.WaitAssociation;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationAccess;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange.WorkflowStarted;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexRows;
import io.axoniq.framework.workflow.runtime.execution.WorkflowStore;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.conversion.Converter;
import org.axonframework.conversion.GeneralConverter;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.modelling.repository.Repository;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

/**
 * Tests a {@link WorkflowIndex} that stores rows, in a workflow processor whose units of work run in a transaction of
 * the database under test. The token store and the index both join that transaction, so the rows of the index and the
 * token are committed together.
 * <p>
 * A subclass names the database and builds the index, the token store and the transaction on it. The event store
 * stays in memory, as only the index and the token store are under test.
 *
 * @author Stefan Dragisic
 */
abstract class WorkflowIndexIntegrationTestSuite {

    private static final String MODULE = "workflow-index-transaction";
    private static final int SEGMENT_COUNT = 4;
    private static final String WAIT_STEP = "awaitPaid";

    private final InMemoryEventStorageEngine storageEngine = new InMemoryEventStorageEngine();
    private final List<AxonConfiguration> configurations = new ArrayList<>();
    // Reads the rows in transactions of its own, the way a segment claim does.
    private WorkflowIndex index;
    // The store of the configuration started last, as a spy that shows what a claim sourced.
    private @Nullable WorkflowStore workflowStore;

    /**
     * Prepares the tables of the index and of the token store in the database under test, so that every test starts
     * with empty tables.
     */
    abstract void setUpStorage();

    /**
     * Releases what {@link #setUpStorage()} opened, after every node of the test stopped. By default, there is nothing
     * to release.
     */
    void tearDownStorage() {
        // Nothing to release.
    }

    /**
     * Builds the {@link WorkflowIndex} under test, on the database under test.
     *
     * @param converter the converter of the node that uses the index
     * @return the index under test
     */
    abstract WorkflowIndex buildWorkflowIndex(Converter converter);

    /**
     * Builds the {@link TokenStore} of the workflow processor, on the database under test.
     *
     * @param converter the converter of the node that uses the token store
     * @return the token store that shares its transaction with the index
     */
    abstract TokenStore buildTokenStore(Converter converter);

    /**
     * Builds the {@link UnitOfWorkFactory} of the workflow processor. Each of its units of work runs in a transaction
     * of the database under test, which the token store and the index both join.
     *
     * @param delegate the factory that creates the units of work
     * @return a factory whose units of work run in a transaction
     */
    abstract UnitOfWorkFactory buildUnitOfWorkFactory(UnitOfWorkFactory delegate);

    /**
     * Makes another node the owner of every segment of the given processor, in the token store under test.
     *
     * @param processorName the name of the processor whose claims move to another node
     */
    abstract void giveEveryClaimToAnotherNode(String processorName);

    @BeforeEach
    void setUp() {
        setUpStorage();
        index = buildWorkflowIndex(new JacksonConverter());
    }

    @AfterEach
    void tearDown() {
        configurations.forEach(AxonConfiguration::shutdown);
        tearDownStorage();
    }

    /**
     * Waits for a {@code paid} event of the order the workflow was started for.
     */
    private static void awaitPaymentOfOwnOrder(TestContext ctx) {
        var orderId = String.valueOf(ctx.workflowPayload().get("orderId"));
        ctx.awaitEvent(new WaitForStepDefinition(
                new PrimitiveMetadata(WAIT_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                EventConditions.fromQualifiedName(new QualifiedName("paid"),
                                                  Associations.associate(payloadProperty("orderId"), "=", orderId)),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5))
        ));
    }

    @Nested
    class RowsOfRunningWorkflows {

        @Test
        void areStoredWithTheTokenAndRestoreTheWorkflowsAfterARestart() {
            // given: waiting workflows on a node that stops
            var stopped = start();
            var workflowIds = IntStream.range(0, 8)
                                       .mapToObj(order -> startWaitingWorkflow(stopped, "order-" + order))
                                       .toList();
            await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
                assertThat(rows().runningWorkflowIds()).containsExactlyInAnyOrderElementsOf(workflowIds);
                assertThat(rows().waits()).extracting(WaitAssociation::workflowId)
                                          .containsExactlyInAnyOrderElementsOf(workflowIds);
            });
            stopped.shutdown();

            // when
            var restarted = start();

            // then: every workflow is in memory again, read from the rows and not from the lists
            await().atMost(20, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(workflowsInMemory(restarted))
                           .containsExactlyInAnyOrderElementsOf(workflowIds));
            verify(workflowStore, never()).loadRunningWorkflows(any());
            verify(workflowStore, never()).loadWaitAssociations(any());
        }

        @Test
        void areNotStoredByANodeThatLostTheClaimsOfItsSegments() {
            // given: a node whose rows are stored, as the row of its first workflow shows
            var configuration = start();
            var first = startWaitingWorkflow(configuration, "order-1");
            await().atMost(20, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(rows().runningWorkflowIds()).containsExactly(first));

            // when: another node owns every segment, and this node starts a second workflow
            giveEveryClaimToAnotherNode(MODULE);
            var second = startWaitingWorkflow(configuration, "order-2");

            // then: the token cannot be stored, so the row of the second workflow is rolled back with it
            await().during(Duration.ofSeconds(3)).atMost(6, TimeUnit.SECONDS)
                   .until(() -> !rows().runningWorkflowIds().contains(second));
            assertThat(rows().runningWorkflowIds()).containsExactly(first);
        }

        @Test
        void areSelectedBySegmentInThisDatabase() {
            // given
            var workflowIds = IntStream.range(0, 200).mapToObj(i -> "order-" + i).toList();
            List<WorkflowIndexChange> changes = new ArrayList<>();
            workflowIds.forEach(workflowId -> changes.add(new WorkflowStarted(workflowId)));
            index.initialize(MODULE, Set.of(), List.of()).orTimeout(20, TimeUnit.SECONDS).join();
            index.store(MODULE, changes, null).orTimeout(20, TimeUnit.SECONDS).join();

            for (Segment segment : Segment.splitBalanced(Segment.ROOT_SEGMENT, SEGMENT_COUNT - 1)) {
                // when
                var rows = index.load(MODULE, segment, null).orTimeout(20, TimeUnit.SECONDS).join().orElseThrow();

                // then
                assertThat(rows.runningWorkflowIds()).containsExactlyInAnyOrderElementsOf(
                        workflowIds.stream().filter(segment::matches).toList()
                );
            }
        }
    }

    @Nested
    class HibernatedWorkflow {

        @Test
        void staysOutOfMemoryAfterARestart() {
            // given: a hibernated workflow on a node that stops
            var stopped = start();
            var workflowId = startWaitingWorkflow(stopped, "order-1");
            await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(50)).until(() -> {
                WorkflowEngineHibernationAccess.runIdleScan(engine(stopped));
                return !workflowsInMemory(stopped).contains(workflowId);
            });
            stopped.shutdown();
            assertThat(rows().wakesAt()).containsKey(workflowId);

            // when
            var restarted = start();

            // then: the claim takes it from its row as hibernated, and does not load it
            await().atMost(20, TimeUnit.SECONDS)
                   .pollInterval(Duration.ofMillis(10))
                   .failFast("The claim loaded the workflow into memory.",
                             () -> workflowsInMemory(restarted).contains(workflowId))
                   .until(() -> WorkflowEngineHibernationAccess.isHibernated(engine(restarted), workflowId));
        }
    }

    /**
     * Starts a node whose workflow processor runs each unit of work in a transaction of the database under test, with
     * a token store and an index that both join that transaction.
     */
    private AxonConfiguration start() {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d
                                           .declarative(c -> WorkflowIndexIntegrationTestSuite
                                                   ::awaitPaymentOfOwnOrder)
                                           .workflowName(MODULE)
                                           .on(c -> EventConditions.fromQualifiedName(new QualifiedName("start")))
                                           .notCustomized()
                                   )
                                   .processorConfiguration(pc -> pc.initialSegmentCount(SEGMENT_COUNT)
                                                                   .unitOfWorkFactory(buildUnitOfWorkFactory(
                                                                           pc.unitOfWorkFactory()
                                                                   )))
                                   .contextFactory(c -> TestContext::new);
        module.withHibernation();
        var configurer = WorkflowConfigurer.create();
        configurer.registerWorkflowIndex(cfg -> buildWorkflowIndex(cfg.getComponent(GeneralConverter.class)));
        configurer.componentRegistry(cr -> cr
                // The event store stays in memory, while the Axon Server connector is on the class path.
                .disableEnhancer(AxonServerConfigurationEnhancer.class)
                .registerComponent(EventStorageEngine.class, cfg -> storageEngine)
                .registerComponent(TokenStore.class,
                                   cfg -> buildTokenStore(cfg.getComponent(GeneralConverter.class)))
                .registerDecorator(WorkflowStore.class, 0, (cfg, name, delegate) -> workflowStore = spy(delegate))
                .registerModule(module));
        var configuration = configurer.build();
        configurations.add(configuration);
        configuration.start();
        return configuration;
    }

    /**
     * Returns the rows of every segment, read the way a claim of each segment reads its own.
     */
    private WorkflowIndexRows rows() {
        var running = new HashSet<String>();
        var wakesAt = new HashMap<String, Instant>();
        var waits = new ArrayList<WaitAssociation>();
        for (Segment segment : Segment.splitBalanced(Segment.ROOT_SEGMENT, SEGMENT_COUNT - 1)) {
            index.load(MODULE, segment, null).orTimeout(10, TimeUnit.SECONDS).join().ifPresent(rows -> {
                running.addAll(rows.runningWorkflowIds());
                wakesAt.putAll(rows.wakesAt());
                waits.addAll(rows.waits());
            });
        }
        return new WorkflowIndexRows(running, wakesAt, waits);
    }

    /**
     * Starts a workflow for the given order and returns its id once its wait is durably started.
     */
    private String startWaitingWorkflow(AxonConfiguration configuration, String orderId) {
        // The default workflow id is the identifier of the start event.
        var workflowId = publish(configuration, "start", orderId);
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(configuration, workflowId).containsStep(WAIT_STEP)
                       && durableState(configuration, workflowId).getStep(WAIT_STEP).status() == StepStatus.STARTED);
        return workflowId;
    }

    private static String publish(AxonConfiguration configuration, String eventName, String orderId) {
        var event = new GenericEventMessage(new MessageType(eventName), Map.of("orderId", orderId));
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish-" + eventName)
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, event)
                                                            .thenApply(ignored -> event))
                     .orTimeout(5, TimeUnit.SECONDS)
                     .join();
        return event.identifier();
    }

    private static List<String> workflowsInMemory(Configuration configuration) {
        return engine(configuration).workflowExecutions().stream().map(WorkflowExecution::workflowId).toList();
    }

    private static WorkflowEngine engine(Configuration configuration) {
        return findEngine(configuration).orElseThrow();
    }

    private static Optional<WorkflowEngine> findEngine(Configuration configuration) {
        return configuration.getComponents(WorkflowEngine.class)
                            .values()
                            .stream()
                            .findFirst()
                            .or(() -> configuration.getModuleConfigurations()
                                                   .stream()
                                                   .map(WorkflowIndexIntegrationTestSuite::findEngine)
                                                   .flatMap(Optional::stream)
                                                   .findFirst());
    }

    @SuppressWarnings("unchecked")
    private static EventSourcedWorkflowState durableState(AxonConfiguration configuration, String workflowId) {
        var repository = (Repository<String, EventSourcedWorkflowState>) configuration
                .getComponents(Repository.class)
                .values()
                .stream()
                .filter(candidate -> candidate.entityType().equals(EventSourcedWorkflowState.class))
                .findFirst()
                .orElseThrow();
        return configuration.getComponent(UnitOfWorkFactory.class)
                            .create("read-" + workflowId)
                            .executeWithResult(ctx -> repository.loadOrCreate(workflowId, ctx)
                                                                .thenApply(managed -> managed.entity()))
                            .orTimeout(5, TimeUnit.SECONDS)
                            .join();
    }

    static class TestContext extends AbstractWorkflowContext {

        TestContext(Map<String, @Nullable Object> payload,
                    String workflowId,
                    ProcessingContext processingContext,
                    WorkflowConfiguration<?> workflowConfiguration) {
            super(workflowId, payload, processingContext, workflowConfiguration);
        }
    }
}
