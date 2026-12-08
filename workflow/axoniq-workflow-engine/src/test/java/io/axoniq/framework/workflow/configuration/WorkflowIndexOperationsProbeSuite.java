/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.configuration.AbstractEventSourcedEntityRepositoryTestBase.TestContext;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.index.jpa.JpaWorkflowIndex;
import io.axoniq.framework.workflow.index.jpa.JpaWorkflowIndexConfiguration;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import io.axoniq.framework.workflow.runtime.association.Associations;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.PayloadPropertyWorkflowIdProvider;
import io.axoniq.framework.workflow.runtime.execution.WaitAssociation;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.Persistence;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.config.Configurator;
import org.apache.logging.log4j.core.test.appender.ListAppender;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.eventsourcing.eventstore.AppendCondition;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.TaggedEventMessage;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventstreaming.StreamingCondition;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.common.jpa.EntityManagerProvider;
import org.axonframework.conversion.GeneralConverter;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.transaction.jpa.EntityManagerTransactionManager;
import org.axonframework.messaging.core.unitofwork.transaction.jpa.JpaTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.EventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jpa.JpaTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jpa.JpaTokenStoreConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jpa.TokenEntry;
import org.axonframework.modelling.repository.Repository;
import org.junit.jupiter.api.*;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * Probes what the {@link JpaWorkflowIndex} does when ordinary operations break the rule that the token of the workflow
 * processor is the only position of the rows: the index switched off and on again, token rows deleted, values over the
 * column limits, and a first start with many running workflows.
 * <p>
 * The wiring is the one of {@link JpaWorkflowIndexProcessorTransactionTestSuite}: a {@link WorkflowConfigurer}, a
 * {@link JpaTokenStore} and a {@link JpaWorkflowIndex} in one database, joined in the JPA transaction of the processor.
 * A restart is a shutdown of the configuration and a new one on the same database and event store.
 * <p>
 * Every line starting with {@code PROBE} on standard out is a measured fact of the run.
 */
abstract class WorkflowIndexOperationsProbeSuite {

    private static final String MODULE = "ops-probe";
    private static final String WAIT_STEP = "awaitPaid";
    private static final String INDEX_SUPPORT_LOGGER =
            "io.axoniq.framework.workflow.runtime.execution.WorkflowEngineIndexSupport";

    private final InMemoryEventStorageEngine storageEngine = new InMemoryEventStorageEngine();
    private final List<AxonConfiguration> configurations = new ArrayList<>();
    private final Map<AxonConfiguration, RunStorageEngine> storageEngines = new ConcurrentHashMap<>();
    private final ListAppender logs = new ListAppender("ops-probe");
    private final List<InitializeCall> initializeCalls = new CopyOnWriteArrayList<>();
    private EntityManagerFactory entityManagerFactory;
    private JpaWorkflowIndex index;
    private Duration waitTimeout = Duration.ofMinutes(5);
    // Whether the run started last takes the workflow id from the order.
    private boolean idFromOrder;

    /**
     * Returns the JDBC settings of the database under test, as properties of the persistence unit.
     *
     * @return the driver, the url, the user and the password of the database
     */
    abstract Map<String, Object> jdbcProperties();

    @BeforeEach
    void setUp() {
        entityManagerFactory = Persistence.createEntityManagerFactory("workflow-index", jdbcProperties());
        index = new JpaWorkflowIndex(new JpaTransactionalExecutorProvider(entityManagerFactory),
                                     new JacksonConverter(),
                                     JpaWorkflowIndexConfiguration.DEFAULT);
        Configurator.setRootLevel(Level.INFO);
        Configurator.setLevel(INDEX_SUPPORT_LOGGER, Level.DEBUG);
        logs.start();
        var logging = ((LoggerContext) LogManager.getContext(false)).getConfiguration();
        logging.getLoggers().values().stream()
               .filter(config -> !config.isAdditive() || config.getName().isEmpty())
               .forEach(config -> config.addAppender(logs, null, null));
        ((LoggerContext) LogManager.getContext(false)).updateLoggers();
    }

    @AfterEach
    void tearDown() {
        var logging = ((LoggerContext) LogManager.getContext(false)).getConfiguration();
        logging.getLoggers().values().forEach(config -> config.removeAppender("ops-probe"));
        ((LoggerContext) LogManager.getContext(false)).updateLoggers();
        configurations.forEach(configuration -> {
            try {
                configuration.shutdown();
            } catch (RuntimeException e) {
                fact("shutdown in tearDown failed: " + e);
            }
        });
        entityManagerFactory.close();
    }

    /**
     * What a run is started with.
     *
     * @param indexed     whether the run has the {@link JpaWorkflowIndex}
     * @param segments    the initial segment count, or 0 for the default of the workflow processor
     * @param idFromOrder whether the workflow id is the {@code orderId} of the start event, instead of its identifier
     */
    private record Run(boolean indexed, int segments, boolean idFromOrder) {

        static Run withIndex() {
            return new Run(true, 4, false);
        }

        static Run withoutIndex() {
            return new Run(false, 4, false);
        }
    }

    private record InitializeCall(String thread, int running, int waits, long millis, String failure) {

    }

    @Nested
    @Tag("o1")
    class IndexSwitchedOffAndOnAgain {

        @Test
        void workflowStartedWhileTheIndexWasOffReceivesItsEventOnceTheIndexIsOnAgain() {
            offAndOnAgain(true, true, false);
        }

        @Test
        void controlWithTheTablesEmptiedBeforeTheIndexIsOnAgain() {
            offAndOnAgain(true, true, true);
        }

        @Test
        void controlWithoutAnIndexInAnyRun() {
            offAndOnAgain(false, false, false);
        }

        @Test
        void workflowStartedWhileTheIndexWasOffStillTimesOutOnceTheIndexIsOnAgain() {
            // given: the wait of every workflow times out after 20 seconds
            waitTimeout = Duration.ofSeconds(20);
            var runA = start(Run.withIndex());
            var first = startWaitingWorkflow(runA, "order-1");
            awaitRows(first);
            stop(runA);
            var runB = start(Run.withoutIndex());
            publish(runB, "paid", "order-1");
            awaitStatus(runB, first, WorkflowStatus.COMPLETED, 15);
            var second = startWaitingWorkflow(runB, "order-2");
            stop(runB);

            // when
            var runC = start(Run.withIndex());

            // then: the wait of the second workflow times out, which only a workflow in memory does
            fact("O1-timeout rows at run C start: " + rowIds() + ", in memory: " + workflowsInMemory(runC));
            try {
                await().atMost(45, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(500))
                       .until(() -> durableState(runC, second).getStep(WAIT_STEP).status() != StepStatus.STARTED);
            } finally {
                fact("O1-timeout step status of second workflow 45 s after run C started (timeout 20 s): "
                             + durableState(runC, second).getStep(WAIT_STEP).status()
                             + ", workflow status: " + durableState(runC, second).workflowStatus());
            }
        }

        private void offAndOnAgain(boolean indexInRunA, boolean indexInRunC, boolean emptyTablesBeforeRunC) {
            var label = "O1[indexA=" + indexInRunA + ",indexC=" + indexInRunC + ",emptied=" + emptyTablesBeforeRunC
                    + "]";
            // given: run A, where a first workflow starts and waits
            var runA = start(new Run(indexInRunA, 4, false));
            var first = startWaitingWorkflow(runA, "order-1");
            if (indexInRunA) {
                awaitRows(first);
            }
            stop(runA);
            fact(label + " after run A: rows=" + rowIds() + " tokens=" + tokens());

            // and: run B without the index, where the first workflow completes and a second one starts and waits
            var runB = start(Run.withoutIndex());
            publish(runB, "paid", "order-1");
            awaitStatus(runB, first, WorkflowStatus.COMPLETED, 15);
            var second = startWaitingWorkflow(runB, "order-2");
            stop(runB);
            fact(label + " after run B: rows=" + rowIds() + " tokens=" + tokens() + " first=" + first + " second="
                         + second);
            if (emptyTablesBeforeRunC) {
                emptyIndexTables();
            }
            logs.clear();

            // when: run C, and the event the second workflow waits for
            var runC = start(new Run(indexInRunC, 4, false));
            awaitSegmentsClaimed(runC, 4);
            await().during(Duration.ofSeconds(2)).atMost(5, TimeUnit.SECONDS).until(() -> true);
            fact(label + " run C after its claims: in memory=" + workflowsInMemory(runC) + " rows=" + rowIds());
            publish(runC, "paid", "order-2");

            // then
            try {
                awaitStatus(runC, second, WorkflowStatus.COMPLETED, 15);
            } finally {
                fact(label + " run C 15 s after 'paid' of order-2: second workflow status="
                             + durableState(runC, second).workflowStatus() + " wait step="
                             + durableState(runC, second).getStep(WAIT_STEP).status() + " in memory="
                             + workflowsInMemory(runC) + " rows=" + rowIds());
                factLogs(label + " run C");
                // A further restart, to show whether the state heals on its own.
                stop(runC);
                var runD = start(new Run(indexInRunC, 4, false));
                awaitSegmentsClaimed(runD, 4);
                await().during(Duration.ofSeconds(2)).atMost(5, TimeUnit.SECONDS).until(() -> true);
                fact(label + " run D (one more restart): in memory=" + workflowsInMemory(runD)
                             + " second workflow status=" + durableState(runD, second).workflowStatus()
                             + " rows=" + rowIds());
            }
        }
    }

    @Nested
    @Tag("o2")
    class TokensAndRowsOutOfStep {

        @Test
        void runningWorkflowIsRestoredAfterTheTokenRowsOfTheProcessorWereDeleted() {
            // given: a waiting workflow with its rows, on a node that stops
            var stopped = start(Run.withIndex());
            var workflowId = startWaitingWorkflow(stopped, "order-1");
            awaitRows(workflowId);
            stop(stopped);
            fact("O2a before delete: tokens=" + tokens() + " rows=" + rowIds());
            inTransaction(entityManager -> entityManager
                    .createQuery("delete from TokenEntry t where t.processorName = :processorName")
                    .setParameter("processorName", MODULE)
                    .executeUpdate());
            logs.clear();

            // when
            var restarted = start(Run.withIndex());
            awaitSegmentsClaimed(restarted, 4);

            // then
            try {
                await().atMost(15, TimeUnit.SECONDS)
                       .untilAsserted(() -> assertThat(workflowsInMemory(restarted)).containsExactly(workflowId));
                publish(restarted, "paid", "order-1");
                awaitStatus(restarted, workflowId, WorkflowStatus.COMPLETED, 15);
            } finally {
                fact("O2a after restart: tokens=" + tokens() + " rows=" + rowIds() + " in memory="
                             + workflowsInMemory(restarted) + " status="
                             + durableState(restarted, workflowId).workflowStatus());
                factLogs("O2a");
            }
        }

        @Test
        void runningWorkflowIsRestoredAfterTheTablesOfTheIndexWereEmptiedAndTheTokensKept() {
            // given
            var stopped = start(Run.withIndex());
            var workflowId = startWaitingWorkflow(stopped, "order-1");
            awaitRows(workflowId);
            stop(stopped);
            emptyIndexTables();
            logs.clear();

            // when
            var restarted = start(Run.withIndex());

            // then
            try {
                await().atMost(15, TimeUnit.SECONDS)
                       .untilAsserted(() -> assertThat(workflowsInMemory(restarted)).containsExactly(workflowId));
                publish(restarted, "paid", "order-1");
                awaitStatus(restarted, workflowId, WorkflowStatus.COMPLETED, 15);
            } finally {
                fact("O2b after restart: tokens=" + tokens() + " rows=" + rowIds() + " initialize calls="
                             + initializeCalls);
                factLogs("O2b");
            }
        }
    }

    @Nested
    @Tag("o3")
    class ColumnLimits {

        @Test
        void segmentKeepsStoringItsTokenWithAWorkflowIdOf300Characters() {
            overLimit("O3-id300", "L".repeat(300), true);
        }

        @Test
        void controlWithAWorkflowIdOf255Characters() {
            overLimit("O3-id255", "L".repeat(255), true);
        }

        @Test
        void segmentKeepsStoringItsTokenWithAssociationsOver10000Bytes() {
            overLimit("O3-assoc12000", "A".repeat(12_000), false);
        }

        @Test
        void controlWithAssociationsOf5000Bytes() {
            overLimit("O3-assoc5000", "A".repeat(5_000), false);
        }

        /**
         * Runs one segment with a workflow before, one with the given order id, and one after it.
         */
        private void overLimit(String label, String bigOrderId, boolean idFromOrder) {
            // given: one segment, and a workflow whose rows are stored
            var run = new Run(true, 1, idFromOrder);
            var configuration = start(run);
            var before = startWaitingWorkflow(configuration, "ok-1");
            awaitRows(before);
            var tokenBefore = tokens();
            logs.clear();

            // when: a workflow with the big value, then one more ordinary workflow
            long windowStarted = System.nanoTime();
            var bigEventId = publish(configuration, "start", bigOrderId);
            var big = idFromOrder ? bigOrderId : bigEventId;
            boolean bigStarted = waitStarts(configuration, big);
            var afterEventId = publish(configuration, "start", "ok-2");
            var after = idFromOrder ? "ok-2" : afterEventId;
            boolean afterStarted = waitStarts(configuration, after);
            await().during(Duration.ofSeconds(10)).atMost(12, TimeUnit.SECONDS).until(() -> true);
            long windowMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - windowStarted);
            var tokenAfter = tokens();
            var rowsAfter = rowIds();
            fact(label + " wait of the big workflow durably started within 20 s=" + bigStarted
                         + ", wait of the workflow started after it durably started within 20 s=" + afterStarted);
            fact(label + " token before=" + tokenBefore + " token " + windowMillis + " ms after=" + tokenAfter);
            fact(label + " rows after (lengths)=" + rowsAfter.stream().map(String::length).toList()
                         + " waits=" + waitRowIds().stream().map(String::length).toList()
                         + " ids (lengths)=" + List.of(before.length(), big.length(), after.length()));
            factLogs(label + " in the " + windowMillis + " ms after the big workflow was started");
            long claims = logs.getEvents().stream()
                              .filter(e -> e.getMessage().getFormattedMessage().startsWith("Claimed segment"))
                              .count();
            long failedStores = logs.getEvents().stream()
                                    .filter(e -> e.getMessage().getFormattedMessage()
                                                  .startsWith("Failed to store a final checkpoint"))
                                    .count();
            fact(label + " in those " + windowMillis + " ms: segment claimed again " + claims
                         + " time(s), final checkpoint failed " + failedStores + " time(s)");

            // and: the other workflows still progress, and a restart
            publish(configuration, "paid", "ok-1");
            boolean beforeCompleted = completes(configuration, before);
            fact(label + " workflow started before the big one completes on its event within 15 s: "
                         + beforeCompleted);
            logs.clear();
            long stopStarted = System.nanoTime();
            stop(configuration);
            fact(label + " shutdown took " + (TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - stopStarted) - 1000)
                         + " ms, tokens after shutdown=" + tokens() + " rows=" + rowIds().stream()
                                                                                        .map(String::length)
                                                                                        .toList());
            factLogs(label + " shutdown");
            logs.clear();
            var restarted = start(run);
            await().during(Duration.ofSeconds(8)).atMost(10, TimeUnit.SECONDS).until(() -> true);
            var inMemory = workflowsInMemory(restarted);
            fact(label + " 8 s after restart: in memory (lengths)=" + inMemory.stream().map(String::length).toList()
                         + " tokens=" + tokens());
            publish(restarted, "paid", "ok-2");
            publish(restarted, "paid", bigOrderId);
            boolean afterCompleted = completes(restarted, after);
            boolean bigCompleted = completes(restarted, big);
            await().during(Duration.ofSeconds(3)).atMost(5, TimeUnit.SECONDS).until(() -> true);
            fact(label + " after restart: ok-1 status=" + statusOrMissing(restarted, before) + " ok-2 completes="
                         + afterCompleted + " (status " + statusOrMissing(restarted, after) + ") big completes="
                         + bigCompleted + " (status " + statusOrMissing(restarted, big) + ") tokens=" + tokens()
                         + " rows (lengths)=" + rowIds().stream().map(String::length).toList());
            factLogs(label + " after restart");

            // then
            assertThat(tokenAfter).as("the token of the segment after the big workflow started")
                                  .isNotEqualTo(tokenBefore);
            assertThat(afterStarted).as("the workflow started after the big one starts its wait").isTrue();
            assertThat(rowsAfter).as("the rows after the big workflow started").contains(after);
            assertThat(beforeCompleted).as("the workflow started before the big one completes").isTrue();
            assertThat(afterCompleted).as("the workflow started after the big one completes after a restart").isTrue();
            assertThat(bigCompleted).as("the big workflow completes after a restart").isTrue();
        }

        private boolean waitStarts(AxonConfiguration configuration, String workflowId) {
            try {
                awaitWaitStarted(configuration, workflowId);
                return true;
            } catch (org.awaitility.core.ConditionTimeoutException e) {
                return false;
            }
        }

        private String statusOrMissing(AxonConfiguration configuration, String workflowId) {
            try {
                return String.valueOf(durableState(configuration, workflowId).workflowStatus());
            } catch (RuntimeException e) {
                return "unreadable: " + rootCause(e);
            }
        }

        private boolean completes(AxonConfiguration configuration, String workflowId) {
            try {
                awaitStatus(configuration, workflowId, WorkflowStatus.COMPLETED, 15);
                return true;
            } catch (org.awaitility.core.ConditionTimeoutException e) {
                return false;
            }
        }
    }

    @Nested
    @Tag("o4")
    class FirstStartWithManyRunningWorkflows {

        @Test
        void initializesTheIndexWithExactlyTheRunningWorkflows() {
            int total = Integer.getInteger("probe.workflows", 5000);
            int completed = 100;
            // given: workflows started without an index, on the default segment count; some complete
            var run = new Run(false, 0, true);
            var created = start(run);
            int segments = engineProcessor(created).processingStatus().size();
            fact("O4 default segment count of the workflow processor=" + segments);
            var orders = IntStream.range(0, total).mapToObj(i -> "order-" + i).toList();
            orders.forEach(order -> publish(created, "start", order));
            await().atMost(300, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(500))
                   .until(() -> workflowsInMemory(created).size() == total);
            orders.subList(total - 50, total).forEach(order -> awaitWaitStarted(created, order));
            orders.subList(0, completed).forEach(order -> publish(created, "paid", order));
            await().atMost(300, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(500))
                   .until(() -> workflowsInMemory(created).size() == total - completed);
            awaitWaitStarted(created, orders.get(0 + completed));
            stop(created);
            var running = new TreeSet<>(orders.subList(completed, total));

            // and: the cost of a start without an index
            long noIndexMillis = timedStart(run, running.size(), segments, "O4 start WITHOUT index");

            // when: the first start with the index
            logs.clear();
            initializeCalls.clear();
            var indexedRun = new Run(true, 0, true);
            long firstMillis = timedStart(indexedRun, running.size(), segments, "O4 FIRST start with index");
            fact("O4 initialize calls of the first start=" + initializeCalls.size() + ": " + initializeCalls);
            factLogs("O4 first start with index");
            var rowsAfterFirst = new TreeSet<>(rowIds());
            var waitsAfterFirst = new TreeSet<>(waitRowIds());

            // and: the second start with the index
            initializeCalls.clear();
            logs.clear();
            long secondMillis = timedStart(indexedRun, running.size(), segments, "O4 SECOND start with index");
            fact("O4 initialize calls of the second start=" + initializeCalls.size());
            factLogs("O4 second start with index");
            fact("O4 workflows=" + total + " running=" + running.size() + " segments=" + segments
                         + " start without index=" + noIndexMillis + " ms, first start with index=" + firstMillis
                         + " ms, second start with index=" + secondMillis + " ms");
            var missing = new TreeSet<>(running);
            missing.removeAll(rowsAfterFirst);
            var extra = new TreeSet<>(rowsAfterFirst);
            extra.removeAll(running);
            fact("O4 rows after first start=" + rowsAfterFirst.size() + " missing=" + missing.size() + " "
                         + missing.stream().limit(10).toList() + " extra=" + extra.size() + " "
                         + extra.stream().limit(10).toList() + " wait rows=" + waitsAfterFirst.size());

            // then
            assertThat(missing).as("running workflows without a row").isEmpty();
            assertThat(extra).as("rows of workflows that do not run").isEmpty();
            assertThat(waitsAfterFirst).as("workflows with a wait row").isEqualTo(running);
        }

        /**
         * Starts a run, waits until every running workflow is in memory, stops it, and returns the time from the start
         * until all were in memory.
         */
        private long timedStart(Run run, int running, int segments, String label) {
            long started = System.nanoTime();
            var configuration = start(run);
            long startReturned = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            awaitSegmentsClaimed(configuration, segments);
            long claimed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            try {
                await().atMost(300, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(100))
                       .until(() -> workflowsInMemory(configuration).size() == running);
            } finally {
                long restored = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
                fact(label + ": start() returned after " + startReturned + " ms, all " + segments
                             + " segments claimed after " + claimed + " ms, " + workflowsInMemory(configuration).size()
                             + " of " + running + " workflows in memory after " + restored + " ms");
            }
            long restored = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
            stop(configuration);
            return restored;
        }
    }

    /**
     * Shuts the configuration down and gives its coordinator a second to close its stream on the shared in-memory
     * event storage engine. A publish right after the shutdown otherwise notifies the stopped coordinator and fails
     * with a RejectedExecutionException, which is a limit of this harness and not of the code under test.
     */
    private void stop(AxonConfiguration configuration) {
        configuration.shutdown();
        await().during(Duration.ofSeconds(1)).atMost(3, TimeUnit.SECONDS).until(() -> true);
        storageEngines.get(configuration).closeStreams();
    }

    private void awaitPaymentOfOwnOrder(TestContext ctx) {
        var orderId = String.valueOf(ctx.workflowPayload().get("orderId"));
        ctx.awaitEvent(new WaitForStepDefinition(
                new PrimitiveMetadata(WAIT_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                EventConditions.fromQualifiedName(new QualifiedName("paid"),
                                                  Associations.associate(payloadProperty("orderId"), "=", orderId)),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(waitTimeout)
        ));
    }

    private AxonConfiguration start(Run run) {
        idFromOrder = run.idFromOrder();
        var transactions = new JpaTransactionalExecutorProvider(entityManagerFactory);
        var transactionManager = new EntityManagerTransactionManager(entityManagerPerThread());
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> {
                                       var definition = d.declarative(c -> this::awaitPaymentOfOwnOrder)
                                                         .workflowName(MODULE)
                                                         .on(c -> EventConditions.fromQualifiedName(
                                                                 new QualifiedName("start")
                                                         ));
                                       return run.idFromOrder()
                                               ? definition.customized((c, wc) -> wc.workflowIdProvider(
                                                       new PayloadPropertyWorkflowIdProvider("orderId")))
                                               : definition.notCustomized();
                                   })
                                   .processorConfiguration(pc -> {
                                       if (run.segments() > 0) {
                                           pc.initialSegmentCount(run.segments());
                                       }
                                       return pc.unitOfWorkFactory(new TransactionalUnitOfWorkFactory(
                                               transactionManager, pc.unitOfWorkFactory()
                                       ));
                                   })
                                   .contextFactory(c -> TestContext::new);
        var runStorageEngine = new RunStorageEngine(storageEngine);
        var configurer = WorkflowConfigurer.create();
        if (run.indexed()) {
            configurer.registerWorkflowIndex(cfg -> timingInitialize(new JpaWorkflowIndex(
                    transactions, cfg.getComponent(GeneralConverter.class), JpaWorkflowIndexConfiguration.DEFAULT
            )));
        }
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> runStorageEngine)
                .registerComponent(TokenStore.class, cfg -> new JpaTokenStore(
                        transactions, cfg.getComponent(GeneralConverter.class), JpaTokenStoreConfiguration.DEFAULT
                ))
                .registerModule(module));
        var configuration = configurer.build();
        configurations.add(configuration);
        storageEngines.put(configuration, runStorageEngine);
        configuration.start();
        return configuration;
    }

    /**
     * Returns the given index behind its interface, with every call of {@code initialize} timed. Every other call goes
     * straight to the index.
     */
    private WorkflowIndex timingInitialize(WorkflowIndex delegate) {
        return (WorkflowIndex) Proxy.newProxyInstance(
                WorkflowIndex.class.getClassLoader(),
                new Class<?>[]{WorkflowIndex.class},
                (proxy, method, args) -> {
                    Object result;
                    long started = System.nanoTime();
                    try {
                        result = method.invoke(delegate, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                    if (!"initialize".equals(method.getName())) {
                        return result;
                    }
                    var thread = Thread.currentThread().getName();
                    int running = ((Collection<?>) args[1]).size();
                    int waits = ((Collection<?>) args[2]).size();
                    return ((CompletableFuture<?>) result).whenComplete((ignored, failure) -> initializeCalls.add(
                            new InitializeCall(thread,
                                               running,
                                               waits,
                                               TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started),
                                               failure == null ? "none" : rootCause(failure))
                    ));
                }
        );
    }

    private static String rootCause(Throwable failure) {
        var cause = failure;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        var text = cause.getClass().getSimpleName() + ": " + cause.getMessage();
        return text.length() > 200 ? text.substring(0, 200) : text;
    }

    private EntityManagerProvider entityManagerPerThread() {
        ThreadLocal<EntityManager> entityManagers = ThreadLocal.withInitial(entityManagerFactory::createEntityManager);
        return () -> {
            var entityManager = entityManagers.get();
            if (!entityManager.getTransaction().isActive()) {
                entityManager.clear();
            }
            return entityManager;
        };
    }

    private void inTransaction(Consumer<EntityManager> work) {
        try (var entityManager = entityManagerFactory.createEntityManager()) {
            entityManager.getTransaction().begin();
            work.accept(entityManager);
            entityManager.getTransaction().commit();
        }
    }

    private void emptyIndexTables() {
        inTransaction(entityManager -> List.of("WorkflowIndexEntry",
                                               "WorkflowIndexWaitEntry",
                                               "WorkflowIndexInitialization",
                                               "WorkflowIndexSegmentEntry")
                                           .forEach(entity -> entityManager.createQuery("delete from " + entity)
                                                                           .executeUpdate()));
    }

    /**
     * Returns the stored token per segment of the workflow processor, as the text the token store keeps.
     */
    private Map<Integer, String> tokens() {
        var tokens = new TreeMap<Integer, String>();
        inTransaction(entityManager -> entityManager
                .createQuery("select t.segment, t.token from TokenEntry t where t.processorName = :processorName",
                             Object[].class)
                .setParameter("processorName", MODULE)
                .getResultList()
                .forEach(row -> tokens.put((Integer) row[0],
                                           row[1] == null
                                                   ? "null"
                                                   : new String((byte[]) row[1], StandardCharsets.UTF_8))));
        return tokens;
    }

    private List<String> rowIds() {
        var ids = new ArrayList<String>();
        inTransaction(entityManager -> ids.addAll(entityManager
                .createQuery("select e.workflowId from WorkflowIndexEntry e order by e.workflowId", String.class)
                .getResultList()));
        return ids;
    }

    private List<String> waitRowIds() {
        var ids = new ArrayList<String>();
        inTransaction(entityManager -> ids.addAll(entityManager
                .createQuery("select e.workflowId from WorkflowIndexWaitEntry e order by e.workflowId", String.class)
                .getResultList()));
        return ids;
    }

    private void awaitRows(String workflowId) {
        await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(rowIds()).contains(workflowId);
            assertThat(waitRowIds()).contains(workflowId);
        });
    }

    private void awaitSegmentsClaimed(AxonConfiguration configuration, int segments) {
        await().atMost(120, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(20))
               .until(() -> engineProcessor(configuration).processingStatus().size() == segments);
    }

    private void awaitStatus(AxonConfiguration configuration, String workflowId, WorkflowStatus status, int seconds) {
        await().atMost(seconds, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(configuration, workflowId).workflowStatus() == status);
    }

    /**
     * Starts a workflow for the given order and returns its id once its wait is durably started.
     */
    private String startWaitingWorkflow(AxonConfiguration configuration, String orderId) {
        var eventId = publish(configuration, "start", orderId);
        var workflowId = idFromOrder ? orderId : eventId;
        awaitWaitStarted(configuration, workflowId);
        return workflowId;
    }

    private void awaitWaitStarted(AxonConfiguration configuration, String workflowId) {
        await().atMost(20, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(configuration, workflowId).containsStep(WAIT_STEP)
                       && durableState(configuration, workflowId).getStep(WAIT_STEP).status() == StepStatus.STARTED);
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
        return find(configuration, WorkflowEngine.class).orElseThrow()
                                                        .workflowExecutions()
                                                        .stream()
                                                        .map(WorkflowExecution::workflowId)
                                                        .sorted()
                                                        .toList();
    }

    private static PooledStreamingEventProcessor engineProcessor(Configuration configuration) {
        return find(configuration, EventProcessor.class).map(PooledStreamingEventProcessor.class::cast).orElseThrow();
    }

    private static <T> Optional<T> find(Configuration configuration, Class<T> type) {
        return configuration.getComponents(type)
                            .values()
                            .stream()
                            .filter(component -> !(component instanceof EventProcessor)
                                    || (component instanceof PooledStreamingEventProcessor processor
                                    && MODULE.equals(processor.name())))
                            .findFirst()
                            .or(() -> configuration.getModuleConfigurations()
                                                   .stream()
                                                   .map(module -> find(module, type))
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
                            .create("read-" + workflowId.hashCode())
                            .executeWithResult(ctx -> repository.loadOrCreate(workflowId, ctx)
                                                                .thenApply(managed -> managed.entity()))
                            .orTimeout(5, TimeUnit.SECONDS)
                            .join();
    }

    /**
     * The shared in-memory storage engine as one run sees it. It closes the streams of the run once the run stopped,
     * as a stopped coordinator leaves its stream open, and the in-memory engine then notifies it on every append.
     */
    private static final class RunStorageEngine implements EventStorageEngine {

        private final EventStorageEngine delegate;
        private final List<MessageStream<EventMessage>> streams = new CopyOnWriteArrayList<>();

        private RunStorageEngine(EventStorageEngine delegate) {
            this.delegate = delegate;
        }

        private void closeStreams() {
            if (streams.isEmpty()) {
                fact("HARNESS no stream was opened through the storage engine of the run");
            }
            streams.forEach(stream -> {
                try {
                    stream.setCallback(() -> {
                    });
                    stream.close();
                } catch (RuntimeException e) {
                    // The callback of a stopped coordinator cannot schedule its next run.
                }
            });
        }

        @Override
        public CompletableFuture<AppendTransaction<?>> appendEvents(AppendCondition condition,
                                                                    ProcessingContext processingContext,
                                                                    List<TaggedEventMessage<?>> events) {
            return delegate.appendEvents(condition, processingContext, events);
        }

        @Override
        public MessageStream<EventMessage> source(SourcingCondition condition, ProcessingContext processingContext) {
            return delegate.source(condition, processingContext);
        }

        @Override
        public MessageStream<EventMessage> stream(StreamingCondition condition) {
            var stream = delegate.stream(condition);
            streams.add(stream);
            return stream;
        }

        @Override
        public CompletableFuture<TrackingToken> firstToken() {
            return delegate.firstToken();
        }

        @Override
        public CompletableFuture<TrackingToken> latestToken() {
            return delegate.latestToken();
        }

        @Override
        public CompletableFuture<TrackingToken> tokenAt(Instant at) {
            return delegate.tokenAt(at);
        }

        @Override
        public void describeTo(ComponentDescriptor descriptor) {
            descriptor.describeWrapperOf(delegate);
        }
    }

    private static void fact(String text) {
        System.out.println("PROBE " + text);
    }

    /**
     * Prints the captured log events of WARN and above grouped by their first 200 characters, and every event of the
     * index support.
     */
    private void factLogs(String label) {
        var events = List.copyOf(logs.getEvents());
        events.stream()
              .filter(event -> event.getLevel().isMoreSpecificThan(Level.WARN))
              .collect(Collectors.groupingBy(
                      event -> event.getLevel() + " " + shortName(event.getLoggerName()) + " - " + cut(
                              event.getMessage().getFormattedMessage().replaceAll("L{20,}|A{20,}", "<long>"))
                              + (event.getThrown() == null
                              ? ""
                              : " | " + event.getThrown().getClass().getName() + ": " + cut(String.valueOf(
                                      rootCause(event.getThrown())).replaceAll("L{20,}|A{20,}", "<long>"))),
                      TreeMap::new,
                      Collectors.counting()))
              .forEach((message, count) -> fact(label + " LOG x" + count + ": " + message));
        var support = events.stream()
                            .filter(event -> INDEX_SUPPORT_LOGGER.equals(event.getLoggerName()))
                            .map(event -> cut(event.getMessage().getFormattedMessage().replaceAll("L{20,}|A{20,}", "<long>")))
                            .collect(Collectors.groupingBy(message -> message.replaceAll("\\d+", "N"),
                                                           TreeMap::new,
                                                           Collectors.counting()));
        support.forEach((message, count) -> fact(label + " INDEX-LOG x" + count + ": " + message));
        if (events.stream().noneMatch(event -> event.getLevel().isMoreSpecificThan(Level.WARN))) {
            fact(label + " LOG: no WARN or ERROR event");
        }
    }

    private static String shortName(String loggerName) {
        return loggerName.substring(loggerName.lastIndexOf('.') + 1);
    }

    private static String cut(String text) {
        return text.length() > 220 ? text.substring(0, 220) : text;
    }

    @SuppressWarnings("unused")
    private static Set<Class<?>> typesUsedOnlyInJavadoc() {
        return Set.of(Segment.class, WaitAssociation.class, TokenEntry.class);
    }
}
