/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.ExecuteStepDefinition;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.dsl.api.retry.RetryPolicy;
import io.axoniq.framework.workflow.index.jpa.JpaWorkflowIndex;
import io.axoniq.framework.workflow.index.jpa.JpaWorkflowIndexConfiguration;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowConfiguration;
import io.axoniq.framework.workflow.runtime.association.Associations;
import io.axoniq.framework.workflow.runtime.execution.AbstractWorkflowContext;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.PayloadPropertyWorkflowIdProvider;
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
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jpa.JpaTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jpa.JpaTokenStoreConfiguration;
import org.axonframework.modelling.repository.Repository;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.awaitility.Awaitility.await;

/**
 * Lifecycle probes of the JPA workflow index through {@link WorkflowConfigurer}, with a {@link JpaTokenStore} and the
 * index in one Postgres database, as users wire it: (1) two nodes initialize a module that already has running
 * workflows at the same moment, while those workflows progress; (2) the index is turned off for one run and on again
 * without emptying its tables; (3) the token rows of the workflow processor are deleted without emptying the tables.
 * <p>
 * Every workflow awaits {@code paid}; the "two" kind then awaits {@code shipped}. A workflow that is not completed at
 * the end of a scenario lost an awaited event. Read lines that start with {@code PROBE}.
 */
@Timeout(value = 30, unit = TimeUnit.MINUTES)
class WorkflowIndexLifecycleProbeTest {

    private static final String MODULE = "index-lifecycle-probe";
    private static final int ROUNDS = Integer.getInteger("probe.rounds", 5);

    private static PostgreSQLContainer postgres;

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

    @Test
    void twoNodesInitializeAModuleWithRunningWorkflowsAtTheSameMoment() throws Exception {
        int lostTotal = 0;
        int ghostTotal = 0;
        int duplicateWaitTotal = 0;
        for (int round = 1; round <= ROUNDS; round++) {
            var storage = new InMemoryEventStorageEngine();
            var emf = Persistence.createEntityManagerFactory("workflow-index", jdbcProperties());
            List<AxonConfiguration> nodes = new ArrayList<>();
            try {
                // given: workflows that run before the index exists
                var old = startNode("node-old", false, 2, storage, emf);
                List<String> ids = new ArrayList<>();
                for (int i = 0; i < 40; i++) {
                    String id = "r" + round + "-w" + i;
                    ids.add(id);
                    publish(old, "start", id, i % 2 == 0 ? "two" : "one");
                }
                await().atMost(60, TimeUnit.SECONDS).until(() -> ids.stream().allMatch(id -> started(old, id)));
                stop(old);
                nodes.add(old);

                // when: two nodes start together, each claims one segment and initializes the index,
                // while every workflow progresses
                var startA = CompletableFuture.supplyAsync(() -> startNode("node-a", true, 1, storage, emf));
                var startB = CompletableFuture.supplyAsync(() -> startNode("node-b", true, 1, storage, emf));
                var nodeA = startA.get(60, TimeUnit.SECONDS);
                var nodeB = startB.get(60, TimeUnit.SECONDS);
                nodes.add(nodeA);
                nodes.add(nodeB);
                ids.forEach(id -> publish(nodeA, "paid", id, ""));
                await().atMost(90, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(250)).until(
                        () -> ids.stream().allMatch(id -> isOne(id) ? terminal(nodeA, id) : waitsForShipped(nodeA, id))
                );
                Thread.sleep(3000);
                var rowsAfterInit = rows(emf);
                nodes.forEach(WorkflowIndexLifecycleProbeTest::stop);

                // then: a fresh node claims both segments from the rows and the last events still arrive
                var nodeC = startNode("node-c", true, 2, storage, emf);
                nodes.add(nodeC);
                await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(nodeC).size() == 2);
                ids.stream().filter(id -> !isOne(id)).forEach(id -> publish(nodeC, "shipped", id, ""));
                waitQuietly(() -> ids.stream().allMatch(id -> terminal(nodeC, id)), 60);
                int lost = (int) ids.stream().filter(id -> !terminal(nodeC, id)).count();
                int ghosts = (int) rowsAfterInit.workflows.stream().filter(id -> isOne(id)).count();
                lostTotal += lost;
                ghostTotal += ghosts;
                duplicateWaitTotal += rowsAfterInit.duplicateWaits;
                System.out.println("PROBE init round=" + round + " lost=" + lost
                                           + " ghostRowsOfEndedWorkflowsAfterInit=" + ghosts
                                           + " duplicateWaitRows=" + rowsAfterInit.duplicateWaits
                                           + " initializationRows=" + rowsAfterInit.initializations
                                           + " rowsAfterInit=" + rowsAfterInit.workflows.size()
                                           + " finalRows=" + rows(emf).workflows.size());
            } finally {
                nodes.forEach(AxonConfiguration::shutdown);
                emf.close();
            }
        }
        System.out.println("PROBE SUMMARY init rounds=" + ROUNDS + " lost=" + lostTotal + " ghostRows=" + ghostTotal
                                   + " duplicateWaitRows=" + duplicateWaitTotal);
    }

    @Test
    void resetTokensOfTheWorkflowProcessor() {
        for (boolean index : new boolean[]{true, false}) {
            var storage = new InMemoryEventStorageEngine();
            var emf = Persistence.createEntityManagerFactory("workflow-index", jdbcProperties());
            var node = startNode("node-reset-" + index, index, 2, storage, emf);
            try {
                await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(node).size() == 2);
                stop(node);
                var processor = processor(node);
                String outcome;
                try {
                    processor.resetTokens().orTimeout(20, TimeUnit.SECONDS).join();
                    outcome = "reset done";
                } catch (Exception e) {
                    outcome = e.getClass().getSimpleName() + ": " + e.getMessage();
                }
                System.out.println("PROBE resetTokens index=" + index + " supportsReset="
                                           + processor.supportsReset() + " outcome=" + outcome);
            } finally {
                node.shutdown();
                emf.close();
            }
        }
    }

    @Test
    void indexTurnedOffAndOnAgainWithoutEmptyingTheTables() throws Exception {
        runOffOn(true);
    }

    @Test
    void controlIndexOffThroughout() throws Exception {
        runOffOn(false);
    }

    private void runOffOn(boolean indexInFirstAndLastRun) throws Exception {
        int lostTotal = 0;
        for (int round = 1; round <= ROUNDS; round++) {
            var storage = new InMemoryEventStorageEngine();
            var emf = Persistence.createEntityManagerFactory("workflow-index", jdbcProperties());
            List<AxonConfiguration> nodes = new ArrayList<>();
            try {
                // given: a run with the index, then a run without it that starts more workflows
                var first = startNode("node-1", indexInFirstAndLastRun, 2, storage, emf);
                nodes.add(first);
                List<String> before = startWorkflows(first, "r" + round + "-before-", 10);
                stop(first);
                var off = startNode("node-2", false, 2, storage, emf);
                nodes.add(off);
                await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(off).size() == 2);
                List<String> during = startWorkflows(off, "r" + round + "-during-", 10);
                stop(off);

                // when: the index is on again, its tables untouched
                var again = startNode("node-3", indexInFirstAndLastRun, 2, storage, emf);
                nodes.add(again);
                await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(again).size() == 2);
                Thread.sleep(2000);
                List<String> all = new ArrayList<>(before);
                all.addAll(during);
                all.forEach(id -> publish(again, "paid", id, ""));

                // then
                waitQuietly(() -> all.stream().allMatch(id -> terminal(again, id)), 45);
                int lostBefore = (int) before.stream().filter(id -> !terminal(again, id)).count();
                int lostDuring = (int) during.stream().filter(id -> !terminal(again, id)).count();
                lostTotal += lostBefore + lostDuring;
                System.out.println("PROBE offon index=" + indexInFirstAndLastRun + " round=" + round
                                           + " lostStartedWithIndex=" + lostBefore
                                           + " lostStartedWhileOff=" + lostDuring);
            } finally {
                nodes.forEach(AxonConfiguration::shutdown);
                emf.close();
            }
        }
        System.out.println("PROBE SUMMARY offon index=" + indexInFirstAndLastRun + " rounds=" + ROUNDS
                                   + " lost=" + lostTotal + " of " + (ROUNDS * 20));
    }

    @Test
    void tokenRowsDeletedWithoutEmptyingTheTables() throws Exception {
        int lostTotal = 0;
        for (int round = 1; round <= ROUNDS; round++) {
            var storage = new InMemoryEventStorageEngine();
            var emf = Persistence.createEntityManagerFactory("workflow-index", jdbcProperties());
            List<AxonConfiguration> nodes = new ArrayList<>();
            try {
                // given
                var first = startNode("node-1", true, 2, storage, emf);
                nodes.add(first);
                List<String> before = startWorkflows(first, "r" + round + "-before-", 10);
                stop(first);

                // when: an operator deletes the tokens of the workflow processor, but keeps the index tables
                try (var em = emf.createEntityManager()) {
                    em.getTransaction().begin();
                    int deleted = em.createQuery("delete from TokenEntry t where t.processorName = :name")
                                    .setParameter("name", MODULE)
                                    .executeUpdate();
                    em.getTransaction().commit();
                    System.out.println("PROBE reset deletedTokenRows=" + deleted);
                }
                var again = startNode("node-2", true, 2, storage, emf);
                nodes.add(again);
                await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(again).size() == 2);
                List<String> after = startWorkflows(again, "r" + round + "-after-", 10);
                stop(again);
                var third = startNode("node-3", true, 2, storage, emf);
                nodes.add(third);
                await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(third).size() == 2);
                Thread.sleep(2000);
                List<String> all = new ArrayList<>(before);
                all.addAll(after);
                all.forEach(id -> publish(third, "paid", id, ""));

                // then
                waitQuietly(() -> all.stream().allMatch(id -> terminal(third, id)), 45);
                int lostBefore = (int) before.stream().filter(id -> !terminal(third, id)).count();
                int lostAfter = (int) after.stream().filter(id -> !terminal(third, id)).count();
                lostTotal += lostBefore + lostAfter;
                System.out.println("PROBE reset round=" + round + " lostStartedBeforeReset=" + lostBefore
                                           + " lostStartedAfterReset=" + lostAfter);
            } finally {
                nodes.forEach(AxonConfiguration::shutdown);
                emf.close();
            }
        }
        System.out.println("PROBE SUMMARY reset rounds=" + ROUNDS + " lost=" + lostTotal + " of " + (ROUNDS * 20));
    }

    private static void stop(AxonConfiguration node) {
        processor(node).shutdown().orTimeout(20, TimeUnit.SECONDS).join();
    }

    private static volatile boolean inMemoryIndex;

    @Test
    void inMemoryIndexOnTwoNodesSharingADurableTokenStore() throws Exception {
        runInMemoryOnTwoNodes(true);
    }

    @Test
    void controlNoIndexOnTwoNodesSharingADurableTokenStore() throws Exception {
        runInMemoryOnTwoNodes(false);
    }

    private void runInMemoryOnTwoNodes(boolean index) throws Exception {
        inMemoryIndex = true;
        int lostTotal = 0;
        try {
            for (int round = 1; round <= ROUNDS; round++) {
                var storage = new InMemoryEventStorageEngine();
                var emf = Persistence.createEntityManagerFactory("workflow-index", jdbcProperties());
                List<AxonConfiguration> nodes = new ArrayList<>();
                try {
                    // given: node B owns both segments and starts workflows, then node A takes over and starts more
                    var nodeB = startNode("node-b", index, 2, storage, emf);
                    nodes.add(nodeB);
                    await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(nodeB).size() == 2);
                    List<String> onB = startWorkflows(nodeB, "r" + round + "-onB-", 10);
                    stop(nodeB);
                    var nodeA = startNode("node-a", index, 2, storage, emf);
                    nodes.add(nodeA);
                    await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(nodeA).size() == 2);
                    List<String> onA = startWorkflows(nodeA, "r" + round + "-onA-", 10);
                    stop(nodeA);

                    // when: node B claims the segments again
                    processor(nodeB).start().orTimeout(20, TimeUnit.SECONDS).join();
                    await().atMost(30, TimeUnit.SECONDS).until(() -> segmentIds(nodeB).size() == 2);
                    Thread.sleep(2000);
                    List<String> all = new ArrayList<>(onB);
                    all.addAll(onA);
                    all.forEach(id -> publish(nodeB, "paid", id, ""));

                    // then
                    waitQuietly(() -> all.stream().allMatch(id -> terminal(nodeB, id)), 45);
                    int lostB = (int) onB.stream().filter(id -> !terminal(nodeB, id)).count();
                    int lostA = (int) onA.stream().filter(id -> !terminal(nodeB, id)).count();
                    lostTotal += lostA + lostB;
                    System.out.println("PROBE inmemory index=" + index + " round=" + round
                                               + " lostStartedOnB=" + lostB + " lostStartedWhileAOwned=" + lostA);
                } finally {
                    nodes.forEach(AxonConfiguration::shutdown);
                    emf.close();
                }
            }
        } finally {
            inMemoryIndex = false;
        }
        System.out.println("PROBE SUMMARY inmemory index=" + index + " rounds=" + ROUNDS + " lost=" + lostTotal
                                   + " of " + (ROUNDS * 20));
    }

    private List<String> startWorkflows(AxonConfiguration node, String prefix, int count) {
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            ids.add(prefix + i);
            publish(node, "start", prefix + i, "one");
        }
        await().atMost(60, TimeUnit.SECONDS).until(() -> ids.stream().allMatch(id -> started(node, id)));
        try {
            Thread.sleep(2000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return ids;
    }

    private static boolean isOne(String id) {
        return Integer.parseInt(id.substring(id.lastIndexOf('w') + 1)) % 2 == 1;
    }

    private static void waitQuietly(java.util.concurrent.Callable<Boolean> condition, int seconds) {
        try {
            await().atMost(seconds, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(250)).until(condition);
        } catch (RuntimeException ignored) {
            // the score counts what is still open
        }
    }

    private AxonConfiguration startNode(String nodeId,
                                        boolean index,
                                        int maxClaimedSegments,
                                        EventStorageEngine storageEngine,
                                        EntityManagerFactory emf) {
        var transactions = new JpaTransactionalExecutorProvider(emf);
        var transactionManager = new EntityManagerTransactionManager(entityManagerPerThread(emf));
        var module = WorkflowModule.configure(MODULE, ProbeContext.class)
                                   .definition(d -> d.declarative(c -> WorkflowIndexLifecycleProbeTest::body)
                                                     .workflowName(MODULE)
                                                     .on(c -> EventConditions.fromQualifiedName(new QualifiedName("start")))
                                                     .customized((c, wc) -> wc.workflowIdProvider(
                                                             new PayloadPropertyWorkflowIdProvider("orderId"))))
                                   .processorConfiguration(pc -> pc.initialSegmentCount(2)
                                                                   .maxClaimedSegments(maxClaimedSegments)
                                                                   .tokenClaimInterval(100)
                                                                   .unitOfWorkFactory(new TransactionalUnitOfWorkFactory(
                                                                           transactionManager, pc.unitOfWorkFactory())))
                                   .contextFactory(c -> ProbeContext::new);
        module.withoutHistory();
        var configurer = WorkflowConfigurer.create();
        if (index && inMemoryIndex) {
            configurer.registerWorkflowIndex(cfg -> new io.axoniq.framework.workflow.index.inmemory.InMemoryWorkflowIndex());
        } else if (index) {
            configurer.registerWorkflowIndex(cfg -> new JpaWorkflowIndex(
                    transactions, cfg.getComponent(GeneralConverter.class), JpaWorkflowIndexConfiguration.DEFAULT
            ));
        }
        var tokenConfiguration = JpaTokenStoreConfiguration.DEFAULT.nodeId(nodeId).claimTimeout(Duration.ofSeconds(3));
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> storageEngine)
                .registerComponent(TokenStore.class, cfg -> new JpaTokenStore(
                        transactions, cfg.getComponent(GeneralConverter.class), tokenConfiguration))
                .registerModule(module));
        var configuration = configurer.build();
        configuration.start();
        return configuration;
    }

    private static void body(ProbeContext ctx) {
        var orderId = String.valueOf(ctx.workflowPayload().get("orderId"));
        ctx.awaitExecute(mark());
        ctx.awaitEvent(waitFor("awaitPaid", "paid", orderId));
        if ("two".equals(String.valueOf(ctx.workflowPayload().get("kind")))) {
            ctx.awaitEvent(waitFor("awaitShipped", "shipped", orderId));
        }
    }

    private static ExecuteStepDefinition mark() {
        return new ExecuteStepDefinition(
                new PrimitiveMetadata("mark", DefaultEventNameCustomizer.Builder.defaults()),
                Map.of(),
                (context, payload) -> Map.of(),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(1)),
                RetryPolicy.maxRetries(0)
        );
    }

    private static WaitForStepDefinition waitFor(String stepName, String eventName, String orderId) {
        return new WaitForStepDefinition(
                new PrimitiveMetadata(stepName, DefaultEventNameCustomizer.Builder.defaults()),
                EventConditions.fromQualifiedName(new QualifiedName(eventName),
                                                  Associations.associate(payloadProperty("orderId"), "=", orderId)),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5))
        );
    }

    private static void publish(AxonConfiguration configuration, String eventName, String orderId, String kind) {
        var event = new GenericEventMessage(new MessageType(eventName), Map.of("orderId", orderId, "kind", kind));
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish-" + eventName)
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, event)
                                                            .thenApply(ignored -> event))
                     .orTimeout(8, TimeUnit.SECONDS)
                     .join();
    }

    private static boolean started(AxonConfiguration configuration, String workflowId) {
        try {
            var state = durableState(configuration, workflowId);
            return state != null && state.workflowStatus() == WorkflowStatus.STARTED
                    && state.getStep("awaitPaid") != null;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static boolean waitsForShipped(AxonConfiguration configuration, String workflowId) {
        try {
            var state = durableState(configuration, workflowId);
            return state != null && state.getStep("awaitShipped") != null;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static boolean terminal(AxonConfiguration configuration, String workflowId) {
        var state = durableState(configuration, workflowId);
        return state != null && state.workflowStatus() != null && state.workflowStatus().isTerminal();
    }

    @SuppressWarnings("unchecked")
    private static @Nullable EventSourcedWorkflowState durableState(AxonConfiguration configuration,
                                                                    String workflowId) {
        try {
            var repository = (Repository<String, EventSourcedWorkflowState>) find(configuration, Repository.class,
                                                                                    r -> ((Repository<?, ?>) r).entityType()
                                                                                            .equals(EventSourcedWorkflowState.class))
                    .orElseThrow();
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

    @SuppressWarnings({"unchecked", "rawtypes"})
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

    private static Rows rows(EntityManagerFactory emf) {
        try (var em = emf.createEntityManager()) {
            List<String> workflows = em.createQuery(
                    "select e.workflowId from WorkflowIndexEntry e where e.workflowModule = :m", String.class
            ).setParameter("m", MODULE).getResultList();
            Long duplicates = em.createQuery(
                    "select count(e) from WorkflowIndexWaitEntry e where e.workflowModule = :m", Long.class
            ).setParameter("m", MODULE).getSingleResult();
            Long distinct = (long) em.createQuery(
                    "select distinct e.workflowId, e.stepName from WorkflowIndexWaitEntry e where e.workflowModule = :m",
                    Object[].class
            ).setParameter("m", MODULE).getResultList().size();
            Long initializations = em.createQuery(
                    "select count(e) from WorkflowIndexInitialization e where e.workflowModule = :m", Long.class
            ).setParameter("m", MODULE).getSingleResult();
            return new Rows(workflows, (int) (duplicates - distinct), initializations);
        }
    }

    private record Rows(List<String> workflows, int duplicateWaits, long initializations) {

    }

    private static Map<String, Object> jdbcProperties() {
        return Map.of("jakarta.persistence.jdbc.driver", "org.postgresql.Driver",
                      "jakarta.persistence.jdbc.url", postgres.getJdbcUrl(),
                      "jakarta.persistence.jdbc.user", postgres.getUsername(),
                      "jakarta.persistence.jdbc.password", postgres.getPassword());
    }

    private static EntityManagerProvider entityManagerPerThread(EntityManagerFactory emf) {
        ThreadLocal<EntityManager> entityManagers = ThreadLocal.withInitial(emf::createEntityManager);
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
