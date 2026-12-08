/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.index.jpa.JpaWorkflowIndex;
import io.axoniq.framework.workflow.index.jpa.JpaWorkflowIndexConfiguration;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowConfiguration;
import io.axoniq.framework.workflow.runtime.association.Associations;
import io.axoniq.framework.workflow.runtime.execution.AbstractWorkflowContext;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.PayloadPropertyWorkflowIdProvider;
import io.axoniq.framework.workflow.runtime.execution.WaitAssociation;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChanges;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexRows;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.Persistence;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.common.jpa.EntityManagerProvider;
import org.axonframework.conversion.GeneralConverter;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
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
import org.axonframework.modelling.repository.Repository;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * Probes of the write path of the workflow index through {@link WorkflowConfigurer}, with a {@link JpaTokenStore} and a
 * {@link JpaWorkflowIndex} in one Postgres database, as users wire them. Every workflow awaits {@code paid} for its
 * order; a workflow that is not completed at the end lost its awaited event.
 * <p>
 * Faults are injected in the database (a trigger that refuses every token advance) or as a pause of one node right
 * before its index write (a long GC pause or a stalled connection). Read the lines that start with {@code PROBE}.
 */
@Timeout(value = 30, unit = TimeUnit.MINUTES)
class WorkflowIndexWritePathProbeTest {

    private static final String MODULE = "index-write-path-probe";
    private static final int ROUNDS = Integer.getInteger("probe.rounds", 3);

    private static PostgreSQLContainer postgres;

    private final List<AxonConfiguration> nodes = new ArrayList<>();
    private EntityManagerFactory entityManagerFactory;
    private InMemoryEventStorageEngine storage;

    enum Mode {
        NO_INDEX, INDEX_STORES_WITH_TOKEN, INDEX_IN_OWN_TRANSACTION
    }

    @BeforeAll
    static void startDatabase() {
        postgres = new PostgreSQLContainer("postgres:16.2-alpine");
        postgres.start();
    }

    @AfterAll
    static void stopDatabase() {
        if (postgres != null) {
            postgres.stop();
        }
    }

    private void setUp() {
        storage = new InMemoryEventStorageEngine();
        entityManagerFactory = Persistence.createEntityManagerFactory("workflow-index", jdbcProperties());
    }

    private void tearDown() {
        nodes.forEach(AxonConfiguration::shutdown);
        nodes.clear();
        entityManagerFactory.close();
    }

    @Nested
    class TokenAdvanceRefused {

        @ParameterizedTest
        @EnumSource(Mode.class)
        void losesNoAwaitedEventWhenTheNodeStopsWhileTheTokenCannotAdvance(Mode mode) {
            int lost = 0;
            int rowsAheadOfToken = 0;
            int tokenMovedWhileRefused = 0;
            int ghostRows = 0;
            for (int round = 1; round <= ROUNDS; round++) {
                setUp();
                try {
                    // given: a node with a stored workflow, then every token advance is refused
                    var nodeA = startNode("node-a", mode, PausingIndex.NONE);
                    await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(nodeA).size() == 1);
                    var first = "r" + round + "-first";
                    startWorkflow(nodeA, first);
                    if (mode != Mode.NO_INDEX) {
                        await().atMost(20, TimeUnit.SECONDS).until(() -> rowIds().contains(first));
                    }
                    refuseTokenAdvances(true);
                    var tokenBefore = storedToken();

                    // when: a second workflow starts while the token cannot advance, and the node stops
                    var second = "r" + round + "-second";
                    startWorkflow(nodeA, second);
                    sleep(4000);
                    boolean secondRowWhileRefused = rowIds().contains(second);
                    boolean tokenMoved = !Arrays.equals(tokenBefore, storedToken());
                    stop(nodeA);
                    refuseTokenAdvances(false);
                    var nodeB = startNode("node-b", mode, PausingIndex.NONE);
                    await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(nodeB).size() == 1);
                    sleep(2000);
                    publish(nodeB, "paid", first);
                    publish(nodeB, "paid", second);

                    // then
                    waitQuietly(() -> terminal(nodeB, first) && terminal(nodeB, second), 45);
                    int lostThisRound = (terminal(nodeB, first) ? 0 : 1) + (terminal(nodeB, second) ? 0 : 1);
                    // a later event makes the node store its rows once more
                    startWorkflow(nodeB, "r" + round + "-later");
                    sleep(3000);
                    var finalRows = rowIds();
                    int ghosts = (finalRows.contains(first) ? 1 : 0) + (finalRows.contains(second) ? 1 : 0);
                    lost += lostThisRound;
                    rowsAheadOfToken += secondRowWhileRefused && !tokenMoved ? 1 : 0;
                    tokenMovedWhileRefused += tokenMoved ? 1 : 0;
                    ghostRows += ghosts;
                    System.out.println("PROBE refused mode=" + mode + " round=" + round
                                               + " secondRowWhileRefused=" + secondRowWhileRefused
                                               + " tokenMovedWhileRefused=" + tokenMoved
                                               + " lost=" + lostThisRound + " ghostRowsAtEnd=" + ghosts
                                               + " finalRows=" + finalRows);
                } finally {
                    refuseTokenAdvances(false);
                    tearDown();
                }
            }
            System.out.println("PROBE SUMMARY refused mode=" + mode + " rounds=" + ROUNDS
                                       + " lost=" + lost + " of " + (2 * ROUNDS)
                                       + " rowsAheadOfToken=" + rowsAheadOfToken
                                       + " tokenMovedWhileRefused=" + tokenMovedWhileRefused
                                       + " ghostRowsAtEnd=" + ghostRows);
            assertThat(lost).as("workflows that lost their awaited event").isZero();
            assertThat(tokenMovedWhileRefused).as("rounds where the token advanced although refused").isZero();
            assertThat(ghostRows).as("rows of ended workflows at the end").isZero();
            if (mode == Mode.INDEX_STORES_WITH_TOKEN) {
                assertThat(rowsAheadOfToken).as("rounds with rows committed without their token").isZero();
            }
        }
    }

    @Nested
    class StaleWriter {

        @ParameterizedTest
        @EnumSource(value = Mode.class, names = {"INDEX_STORES_WITH_TOKEN", "INDEX_IN_OWN_TRANSACTION"})
        void leavesNoRowOfAnEndedWorkflowAfterTheSegmentMovedToAnotherNode(Mode mode) {
            int ghostRows = 0;
            int ghostWaits = 0;
            int healedByNextClaim = 0;
            int lost = 0;
            for (int round = 1; round <= ROUNDS; round++) {
                setUp();
                var pause = new PausingIndex("r" + round + "-w");
                try {
                    // given: node A holds the segment and pauses right before it writes the start of workflow w
                    var nodeA = startNode("node-a", mode, pause);
                    await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(nodeA).size() == 1);
                    publish(nodeA, "start", pause.workflowId);
                    assertThat(pause.reached.await(30, TimeUnit.SECONDS)).as("node A reached its index write").isTrue();

                    // when: the claim of A expired and node B took the segment, completed w and stored its rows,
                    // and only then the paused write of node A goes on
                    giveTheClaimTo("node-b");
                    var nodeB = startNode("node-b", mode, PausingIndex.NONE);
                    await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(nodeB).size() == 1);
                    await().atMost(30, TimeUnit.SECONDS).ignoreExceptions()
                           .until(() -> started(nodeB, pause.workflowId));
                    sleep(1000);
                    publish(nodeB, "paid", pause.workflowId);
                    waitQuietly(() -> terminal(nodeB, pause.workflowId), 30);
                    lost += terminal(nodeB, pause.workflowId) ? 0 : 1;
                    // B stores its rows with a later token
                    startWorkflow(nodeB, "r" + round + "-afterEnd");
                    sleep(3000);
                    var rowsBeforeLateWrite = rowIds();
                    pause.resume.countDown();
                    sleep(4000);
                    var rowsAfterLateWrite = rowIds();
                    var waitsAfterLateWrite = waitIds();
                    boolean ghost = rowsAfterLateWrite.contains(pause.workflowId);
                    boolean ghostWait = waitsAfterLateWrite.contains(pause.workflowId);

                    // then: a fresh node claims the segment from the rows
                    stop(nodeA);
                    stop(nodeB);
                    var nodeC = startNode("node-c", mode, PausingIndex.NONE);
                    await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(nodeC).size() == 1);
                    startWorkflow(nodeC, "r" + round + "-onC");
                    sleep(3000);
                    boolean healed = !rowIds().contains(pause.workflowId) && !waitIds().contains(pause.workflowId);
                    ghostRows += ghost ? 1 : 0;
                    ghostWaits += ghostWait ? 1 : 0;
                    healedByNextClaim += ghost && healed ? 1 : 0;
                    System.out.println("PROBE stale mode=" + mode + " round=" + round
                                               + " endedOnB=" + terminal(nodeC, pause.workflowId)
                                               + " rowsBeforeLateWrite=" + rowsBeforeLateWrite
                                               + " rowsAfterLateWrite=" + rowsAfterLateWrite
                                               + " waitsAfterLateWrite=" + waitsAfterLateWrite
                                               + " healedAfterClaimOnC=" + healed
                                               + " rowsOnC=" + rowIds());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException(e);
                } finally {
                    pause.resume.countDown();
                    tearDown();
                }
            }
            System.out.println("PROBE SUMMARY stale mode=" + mode + " rounds=" + ROUNDS
                                       + " lost=" + lost
                                       + " ghostRowsOfEndedWorkflow=" + ghostRows
                                       + " ghostWaitsOfEndedWorkflow=" + ghostWaits
                                       + " healedByNextClaim=" + healedByNextClaim);
            assertThat(lost).as("workflows that lost their awaited event").isZero();
            if (mode == Mode.INDEX_STORES_WITH_TOKEN) {
                // the owner check of the token rolls the late write back
                assertThat(ghostRows).as("rounds where a node that lost its claim wrote a row of an ended workflow")
                                     .isZero();
            } else {
                // a late write of a former owner lands, and the next claim of the segment removes it again
                assertThat(healedByNextClaim).as("ghost rows the next claim removed").isEqualTo(ghostRows);
            }
        }
    }

    /**
     * Pauses the first store that holds the start of the named workflow until {@link #resume} counts down, the way a
     * long GC pause or a stalled connection holds a node right before its index write.
     */
    private static final class PausingIndex {

        static final PausingIndex NONE = new PausingIndex(null);

        final @Nullable String workflowId;
        final CountDownLatch reached = new CountDownLatch(1);
        final CountDownLatch resume = new CountDownLatch(1);

        PausingIndex(@Nullable String workflowId) {
            this.workflowId = workflowId;
        }

        WorkflowIndex decorate(WorkflowIndex delegate) {
            if (workflowId == null) {
                return delegate;
            }
            return new WorkflowIndex() {
                @Override
                public CompletableFuture<Optional<WorkflowIndexRows>> load(String module,
                                                                           Segment segment,
                                                                           @Nullable ProcessingContext context) {
                    return delegate.load(module, segment, context);
                }

                @Override
                public CompletableFuture<Optional<WorkflowIndexRows>> loadWorkflows(String module,
                                                                                    Collection<String> workflowIds,
                                                                                    @Nullable ProcessingContext context) {
                    return delegate.loadWorkflows(module, workflowIds, context);
                }

                @Override
                public CompletableFuture<Void> store(String module,
                                                     WorkflowIndexChanges changes,
                                                     @Nullable ProcessingContext context) {
                    boolean startsTheWorkflow = changes.changes().stream().anyMatch(
                            change -> change instanceof WorkflowIndexChange.WorkflowStarted started
                                    && started.workflowId().equals(workflowId)
                    );
                    if (startsTheWorkflow && reached.getCount() > 0) {
                        reached.countDown();
                        try {
                            resume.await(120, TimeUnit.SECONDS);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        }
                        System.out.println("PROBE paused write of " + workflowId + " goes on: " + changes.changes());
                    }
                    return delegate.store(module, changes, context);
                }

                @Override
                public CompletableFuture<Void> initialize(String module,
                                                          Set<String> runningWorkflowIds,
                                                          Collection<WaitAssociation> waits) {
                    return delegate.initialize(module, runningWorkflowIds, waits);
                }

                @Override
                public boolean storesWithToken() {
                    return delegate.storesWithToken();
                }
            };
        }
    }

    private AxonConfiguration startNode(String nodeId, Mode mode, PausingIndex pause) {
        var transactions = new JpaTransactionalExecutorProvider(entityManagerFactory);
        var transactionManager = new EntityManagerTransactionManager(entityManagerPerThread());
        var module = WorkflowModule.configure(MODULE, ProbeContext.class)
                                   .definition(d -> d.declarative(c -> WorkflowIndexWritePathProbeTest::body)
                                                     .workflowName(MODULE)
                                                     .on(c -> EventConditions.fromQualifiedName(
                                                             new QualifiedName("start")))
                                                     .customized((c, wc) -> wc.workflowIdProvider(
                                                             new PayloadPropertyWorkflowIdProvider("orderId"))))
                                   .processorConfiguration(pc -> pc.initialSegmentCount(1)
                                                                   .tokenClaimInterval(100)
                                                                   .unitOfWorkFactory(new TransactionalUnitOfWorkFactory(
                                                                           transactionManager, pc.unitOfWorkFactory())))
                                   .contextFactory(c -> ProbeContext::new);
        module.withoutHistory();
        var configurer = WorkflowConfigurer.create();
        if (mode != Mode.NO_INDEX) {
            var indexConfiguration = JpaWorkflowIndexConfiguration.DEFAULT
                    .storesWithToken(mode == Mode.INDEX_STORES_WITH_TOKEN);
            configurer.registerWorkflowIndex(cfg -> pause.decorate(new JpaWorkflowIndex(
                    transactions, cfg.getComponent(GeneralConverter.class), indexConfiguration
            )));
        }
        // A long claim timeout keeps an idle claim from expiring during the probe; claims move only on purpose.
        var tokenConfiguration = JpaTokenStoreConfiguration.DEFAULT.nodeId(nodeId).claimTimeout(Duration.ofSeconds(60));
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> storage)
                .registerComponent(TokenStore.class, cfg -> new JpaTokenStore(
                        transactions, cfg.getComponent(GeneralConverter.class), tokenConfiguration))
                .registerModule(module));
        var configuration = configurer.build();
        nodes.add(configuration);
        configuration.start();
        return configuration;
    }

    private static void body(ProbeContext ctx) {
        var orderId = String.valueOf(ctx.workflowPayload().get("orderId"));
        ctx.awaitEvent(new WaitForStepDefinition(
                new PrimitiveMetadata("awaitPaid", DefaultEventNameCustomizer.Builder.defaults()),
                EventConditions.fromQualifiedName(new QualifiedName("paid"),
                                                  Associations.associate(payloadProperty("orderId"), "=", orderId)),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5))
        ));
    }

    private void startWorkflow(AxonConfiguration node, String orderId) {
        publish(node, "start", orderId);
        await().atMost(30, TimeUnit.SECONDS).until(() -> started(node, orderId));
    }

    /**
     * Makes every token advance of the workflow processor fail in the database, while claims and claim extensions,
     * which keep the token as it is, still pass.
     */
    private static void refuseTokenAdvances(boolean refuse) {
        try (var connection = DriverManager.getConnection(postgres.getJdbcUrl(),
                                                          postgres.getUsername(),
                                                          postgres.getPassword());
             var statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS probe_refuse(x int)");
            statement.execute("""
                                      CREATE OR REPLACE FUNCTION probe_refuse_token() RETURNS trigger
                                      LANGUAGE plpgsql AS $$
                                      BEGIN
                                        IF EXISTS (SELECT 1 FROM probe_refuse)
                                           AND OLD.token IS DISTINCT FROM NEW.token THEN
                                          RAISE EXCEPTION 'probe: token advance refused';
                                        END IF;
                                        RETURN NEW;
                                      END $$""");
            statement.execute("DROP TRIGGER IF EXISTS probe_refuse_token ON tokenentry");
            statement.execute("CREATE TRIGGER probe_refuse_token BEFORE UPDATE ON tokenentry "
                                      + "FOR EACH ROW EXECUTE FUNCTION probe_refuse_token()");
            statement.execute("DELETE FROM probe_refuse");
            if (refuse) {
                statement.execute("INSERT INTO probe_refuse VALUES (1)");
            }
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private byte[] storedToken() {
        try (var entityManager = entityManagerFactory.createEntityManager()) {
            return entityManager.createQuery("select t.token from TokenEntry t where t.processorName = :p",
                                             byte[].class)
                                .setParameter("p", MODULE)
                                .getResultList()
                                .stream()
                                .findFirst()
                                .orElse(new byte[0]);
        }
    }

    private void giveTheClaimTo(String nodeId) {
        try (var entityManager = entityManagerFactory.createEntityManager()) {
            entityManager.getTransaction().begin();
            entityManager.createQuery("update TokenEntry t set t.owner = :owner where t.processorName = :p")
                         .setParameter("owner", nodeId)
                         .setParameter("p", MODULE)
                         .executeUpdate();
            entityManager.getTransaction().commit();
        }
    }

    private List<String> rowIds() {
        try (var entityManager = entityManagerFactory.createEntityManager()) {
            return entityManager.createQuery(
                    "select e.workflowId from WorkflowIndexEntry e where e.workflowModule = :m", String.class
            ).setParameter("m", MODULE).getResultList();
        } catch (RuntimeException e) {
            return List.of();
        }
    }

    private List<String> waitIds() {
        try (var entityManager = entityManagerFactory.createEntityManager()) {
            return entityManager.createQuery(
                    "select e.workflowId from WorkflowIndexWaitEntry e where e.workflowModule = :m", String.class
            ).setParameter("m", MODULE).getResultList();
        } catch (RuntimeException e) {
            return List.of();
        }
    }

    private static void stop(AxonConfiguration node) {
        processor(node).shutdown().orTimeout(30, TimeUnit.SECONDS).exceptionally(e -> null).join();
    }

    private static void publish(AxonConfiguration configuration, String eventName, String orderId) {
        var event = new GenericEventMessage(new MessageType(eventName), Map.of("orderId", orderId));
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish-" + eventName)
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, event)
                                                            .thenApply(ignored -> event))
                     .orTimeout(8, TimeUnit.SECONDS)
                     .join();
    }

    private static boolean started(AxonConfiguration configuration, String workflowId) {
        var state = durableState(configuration, workflowId);
        return state != null && state.workflowStatus() == WorkflowStatus.STARTED
                && state.getStep("awaitPaid") != null;
    }

    private static boolean terminal(AxonConfiguration configuration, String workflowId) {
        var state = durableState(configuration, workflowId);
        return state != null && state.workflowStatus() != null && state.workflowStatus().isTerminal();
    }

    @SuppressWarnings("unchecked")
    private static @Nullable EventSourcedWorkflowState durableState(AxonConfiguration configuration,
                                                                    String workflowId) {
        try {
            var repository = (Repository<String, EventSourcedWorkflowState>) find(
                    configuration, Repository.class,
                    r -> ((Repository<?, ?>) r).entityType().equals(EventSourcedWorkflowState.class)
            ).orElseThrow();
            return configuration.getComponent(UnitOfWorkFactory.class)
                                .create("read-" + workflowId)
                                .executeWithResult(ctx -> repository.loadOrCreate(workflowId, ctx)
                                                                    .thenApply(managed -> managed.entity()))
                                .orTimeout(8, TimeUnit.SECONDS)
                                .join();
        } catch (RuntimeException failure) {
            return null;
        }
    }

    private static List<Integer> segmentIds(AxonConfiguration configuration) {
        return List.copyOf(processor(configuration).processingStatus().keySet());
    }

    private static PooledStreamingEventProcessor processor(Configuration configuration) {
        return find(configuration, EventProcessor.class,
                    p -> p instanceof PooledStreamingEventProcessor psep && MODULE.equals(psep.name()))
                .map(PooledStreamingEventProcessor.class::cast)
                .orElseThrow();
    }

    @SuppressWarnings({"unchecked"})
    private static <T> Optional<T> find(Configuration configuration,
                                        Class<T> type,
                                        java.util.function.Predicate<Object> filter) {
        Optional<T> direct = (Optional<T>) configuration.getComponents(type).values().stream().filter(filter)
                                                        .findFirst();
        if (direct.isPresent()) {
            return direct;
        }
        return configuration.getModuleConfigurations()
                            .stream()
                            .map(module -> find(module, type, filter))
                            .flatMap(Optional::stream)
                            .findFirst();
    }

    private static void waitQuietly(java.util.concurrent.Callable<Boolean> condition, int seconds) {
        try {
            await().atMost(seconds, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(250)).until(condition);
        } catch (RuntimeException ignored) {
            // the score counts what is still open
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static Map<String, Object> jdbcProperties() {
        return Map.of("jakarta.persistence.jdbc.driver", "org.postgresql.Driver",
                      "jakarta.persistence.jdbc.url", postgres.getJdbcUrl(),
                      "jakarta.persistence.jdbc.user", postgres.getUsername(),
                      "jakarta.persistence.jdbc.password", postgres.getPassword());
    }

    private EntityManagerProvider entityManagerPerThread() {
        var factory = entityManagerFactory;
        ThreadLocal<EntityManager> entityManagers = ThreadLocal.withInitial(factory::createEntityManager);
        return () -> {
            var entityManager = entityManagers.get();
            if (!entityManager.getTransaction().isActive()) {
                entityManager.clear();
            }
            return entityManager;
        };
    }

    static class ProbeContext extends AbstractWorkflowContext {

        ProbeContext(Map<String, @Nullable Object> payload,
                     String workflowId,
                     ProcessingContext processingContext,
                     WorkflowConfiguration<?> workflowConfiguration) {
            super(workflowId, payload, processingContext, workflowConfiguration);
        }
    }
}
