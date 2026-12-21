/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.integrationtests.workflow;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.axoniq.framework.axonserver.connector.configuration.AxonServerConfigurationEnhancer;
import io.axoniq.framework.mongo.DefaultMongoTemplate;
import io.axoniq.framework.mongo.MongoTemplate;
import io.axoniq.framework.mongo.transaction.ClientSessionTransactionManager;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.workflow.configuration.WorkflowConfigurer;
import io.axoniq.framework.workflow.configuration.WorkflowModule;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.dsl.simple.SimpleWorkflowContext;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowStatusChangeListener;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.Message;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.transaction.Transaction;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventstreaming.EventCriteria;
import org.axonframework.eventsourcing.eventstore.TerminalEventMessage;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.junit.jupiter.api.*;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Probe for PR 885 / issue 884: what a {@link WorkflowStatusChangeListener} can do with the {@link ProcessingContext}
 * it gets, wired the way a user wires it (configuration modules, real axoniq-mongo on Testcontainers).
 * <p>
 * Each test prints one {@code PROBE} line with its counts, so the same file can be run on the base and on the PR.
 */
class StatusListenerTransactionProbeTest {

    private static final Logger LOGGER = LoggerFactory.getLogger(StatusListenerTransactionProbeTest.class);

    private static final int WORKFLOWS = 20;
    private static final String START = "probeStart";
    private static final MongoDBContainer MONGO = new MongoDBContainer("mongo:7.0").withReplicaSet();

    private final Queue<String> notes = new ConcurrentLinkedQueue<>();
    private final Queue<Throwable> listenerFailures = new ConcurrentLinkedQueue<>();
    private final AtomicInteger completedListenerCalls = new AtomicInteger();
    private @Nullable AxonConfiguration configuration;
    private @Nullable InMemoryEventStorageEngine engine;

    @AfterEach
    void tearDown() {
        if (configuration != null) {
            configuration.shutdown();
        }
    }

    @Nested
    class Mongo {

        private MongoClient client;
        private MongoCollection<Document> rows;

        @BeforeEach
        void setUp() {
            if (!MONGO.isRunning()) {
                MONGO.start();
            }
            var mongo = MONGO;
            client = MongoClients.create(mongo.getReplicaSetUrl("probe"));
            rows = client.getDatabase("probe").getCollection("completed-" + UUID.randomUUID());
            client.getDatabase("probe").createCollection(rows.getNamespace().getCollectionName());
        }

        @AfterEach
        void closeClient() {
            client.close();
        }

        @Test
        void listenerWriteThroughGivenContextIsStored() {
            var provider = new MongoTransactionalExecutorProvider(client);
            WorkflowStatusChangeListener listener = (status, context, pc) -> {
                completedListenerCalls.incrementAndGet();
                try {
                    provider.findTransactionalExecutor(pc)
                            .apply(session -> rows.insertOne(session, new Document("workflowId", context.workflowId())))
                            .orTimeout(10, TimeUnit.SECONDS)
                            .join();
                } catch (Throwable e) {
                    listenerFailures.add(e);
                }
            };
            var stepRows = client.getDatabase("probe").getCollection(rows.getNamespace().getCollectionName() + "-steps");
            client.getDatabase("probe").createCollection(stepRows.getNamespace().getCollectionName());
            var stepFailures = new ConcurrentLinkedQueue<Throwable>();
            start(listener, r -> r
                    .registerComponent(MongoTemplate.class,
                                       c -> DefaultMongoTemplate.builder().mongoDatabase(client, "probe").build())
                    .registerComponent(MongoTransactionalExecutorProvider.class, c -> provider)
                    .registerComponent(TransactionManager.class, c -> new ClientSessionTransactionManager(client)),
                  ctx -> ctx.awaitExecute("step", Map.of(), (pc, payload) -> {
                      // a step writes through its own context too
                      try {
                          provider.findTransactionalExecutor(pc)
                                  .apply(session -> stepRows.insertOne(session, new Document("step", ctx.workflowId())))
                                  .orTimeout(10, TimeUnit.SECONDS)
                                  .join();
                      } catch (Throwable e) {
                          stepFailures.add(e);
                      }
                      return Map.of();
                  }));

            publishStarts();

            awaitQuietly(() -> completedListenerCalls.get() == WORKFLOWS);
            // give a late commit time to land
            await().pollDelay(2, TimeUnit.SECONDS).until(() -> true);
            long stored = rows.countDocuments();
            LOGGER.warn("PROBE mongo-listener-write: completedEvents=" + storedOfType("ProbeCompleted").size()
                                       + " stepCompleted=" + storedOfType("StepCompleted").size()
                                       + " listenerCalls=" + completedListenerCalls.get()
                                       + " rowsStored=" + stored + " listenerFailures=" + listenerFailures.size()
                                       + " failureKinds=" + failureKinds()
                                       + " stepRowsStored=" + stepRows.countDocuments()
                                       + " stepFailures=" + stepFailures.size());
            assertThat(listenerFailures).isEmpty();
            assertThat(stored).isEqualTo(WORKFLOWS);
        }
    }

    @Nested
    class InMemory {

        @Test
        void listenerPublishThroughGivenContextIsStored() {
            WorkflowStatusChangeListener listener = (status, context, pc) -> {
                completedListenerCalls.incrementAndGet();
                notes.add("listener message=" + typeOf(Message.fromContext(pc))
                                  + " token=" + TrackingToken.fromContext(pc).isPresent()
                                  + " segment=" + Segment.fromContext(pc).isPresent()
                                  + " thread=" + Thread.currentThread().isVirtual());
                try {
                    pc.component(EventStore.class)
                      .publish(pc, new GenericEventMessage(new MessageType("listenerPublished"),
                                                           Map.of("workflowId", context.workflowId())))
                      .orTimeout(10, TimeUnit.SECONDS)
                      .join();
                } catch (Throwable e) {
                    listenerFailures.add(e);
                }
            };
            start(listener, UnaryOperator.identity());

            publishStarts();

            awaitQuietly(() -> completedListenerCalls.get() == WORKFLOWS);
            await().pollDelay(2, TimeUnit.SECONDS).until(() -> true);
            var published = storedOfType("listenerPublished");
            LOGGER.warn("PROBE inmemory-listener-publish: listenerCalls=" + completedListenerCalls.get()
                                       + " eventsStored=" + published.size()
                                       + " listenerFailures=" + listenerFailures.size()
                                       + " firstFailure=" + listenerFailures.stream().findFirst()
                                                                            .map(Throwable::toString).orElse("none")
                                       + " metadataOfFirst=" + published.stream().findFirst()
                                                                        .map(e -> e.metadata().toString())
                                                                        .orElse("none")
                                       + " contexts=" + notes.stream().distinct().toList());
            assertThat(listenerFailures).isEmpty();
            assertThat(published).hasSize(WORKFLOWS);
        }

        @Test
        void transactionsPerWorkflow() {
            var counting = new CountingTransactionManager();
            start((status, context, pc) -> completedListenerCalls.incrementAndGet(),
                  r -> r.registerComponent(TransactionManager.class, c -> counting));
            int before = counting.started.get();

            publishStarts();

            awaitQuietly(() -> completedListenerCalls.get() == WORKFLOWS);
            await().pollDelay(2, TimeUnit.SECONDS).until(() -> true);
            int used = counting.started.get() - before;
            LOGGER.warn("PROBE tx-count: workflows=" + WORKFLOWS + " transactions=" + used
                                       + " perWorkflow=" + (used / (double) WORKFLOWS)
                                       + " maxOpen=" + counting.maxOpen.get() + " openAtEnd=" + counting.open.get());
            assertThat(counting.open.get()).isZero();
        }

        @Test
        void transactionThatCannotBeginOnTheWorkflowThread() {
            var workflowThread = new java.util.concurrent.atomic.AtomicReference<Thread>();
            var failNext = new java.util.concurrent.atomic.AtomicBoolean();
            var simulatedFailures = new AtomicInteger();
            TransactionManager flaky = () -> {
                if (Thread.currentThread() == workflowThread.get() && failNext.compareAndSet(true, false)) {
                    simulatedFailures.incrementAndGet();
                    throw new IllegalStateException("simulated: could not begin a transaction (pool timeout)");
                }
                return new Transaction() {
                    @Override
                    public void commit() {
                    }

                    @Override
                    public void rollback() {
                    }
                };
            };
            start((status, context, pc) -> completedListenerCalls.incrementAndGet(),
                  r -> r.registerComponent(TransactionManager.class, c -> flaky),
                  ctx -> {
                      workflowThread.set(Thread.currentThread());
                      ctx.awaitEvent("awaitPaid", EventConditions.fromQualifiedName(new QualifiedName("paid")));
                  });
            publish(new GenericEventMessage(new MessageType(START), Map.of("n", 0)));
            // the wait is open once its started event is stored
            await().atMost(10, TimeUnit.SECONDS).until(() -> storedTypes().stream().anyMatch(t -> t.contains("AwaitPaid")));
            await().pollDelay(1, TimeUnit.SECONDS).until(() -> true);

            // when: the next transaction the workflow thread begins fails once, as when the pool times out
            failNext.set(true);
            publish(new GenericEventMessage(new MessageType("paid"), Map.of("n", 0)));

            awaitQuietly(() -> storedTypes().stream().anyMatch(t -> t.endsWith("ProbeCompleted") || t.endsWith("ProbeFailed")));
            await().pollDelay(2, TimeUnit.SECONDS).until(() -> true);
            LOGGER.warn("PROBE tx-begin-failure: simulatedFailures=" + simulatedFailures.get()
                                       + " completedListenerCalls=" + completedListenerCalls.get()
                                       + " eventTypes=" + storedTypes());
            // the awaited event arrived, so a transient failure to begin a transaction must not fail the workflow
            assertThat(storedTypes()).anyMatch(t -> t.endsWith("ProbeCompleted"))
                                     .noneMatch(t -> t.endsWith("ProbeFailed"));
        }

        @Test
        void transactionBeginFailureSweep() {
            // fails the k-th transaction begun on a virtual (workflow) thread, for k = 1..6, one workflow each
            var outcomes = new java.util.ArrayList<String>();
            for (int k = 1; k <= 6; k++) {
                var target = k;
                var begins = new AtomicInteger();
                var simulatedFailures = new AtomicInteger();
                TransactionManager flaky = () -> {
                    if (Thread.currentThread().isVirtual() && begins.incrementAndGet() == target) {
                        simulatedFailures.incrementAndGet();
                        throw new IllegalStateException("simulated: could not begin a transaction (pool timeout)");
                    }
                    return new Transaction() {
                        @Override
                        public void commit() {
                        }

                        @Override
                        public void rollback() {
                        }
                    };
                };
                completedListenerCalls.set(0);
                start((status, context, pc) -> completedListenerCalls.incrementAndGet(),
                      r -> r.registerComponent(TransactionManager.class, c -> flaky),
                      ctx -> ctx.awaitEvent("awaitPaid",
                                            EventConditions.fromQualifiedName(new QualifiedName("paid"))));
                publish(new GenericEventMessage(new MessageType(START), Map.of("n", k)));
                try {
                    await().atMost(5, TimeUnit.SECONDS)
                           .until(() -> storedTypes().stream().anyMatch(t -> t.endsWith("AwaitPaidStarted")));
                    await().pollDelay(500, TimeUnit.MILLISECONDS).until(() -> true);
                    publish(new GenericEventMessage(new MessageType("paid"), Map.of("n", k)));
                    await().atMost(5, TimeUnit.SECONDS).until(() -> storedTypes().stream().anyMatch(
                            t -> t.endsWith("ProbeCompleted") || t.endsWith("ProbeFailed")));
                } catch (org.awaitility.core.ConditionTimeoutException e) {
                    // stuck: recorded below
                }
                await().pollDelay(1, TimeUnit.SECONDS).until(() -> true);
                var types = storedTypes();
                var outcome = types.stream().anyMatch(t -> t.endsWith("ProbeCompleted")) ? "COMPLETED"
                        : types.stream().anyMatch(t -> t.endsWith("ProbeFailed")) ? "FAILED" : "STUCK";
                outcomes.add("k=" + k + " hit=" + simulatedFailures.get() + " " + outcome
                                     + " listener=" + completedListenerCalls.get() + " virtualBegins=" + begins.get()
                                     + " types=" + types.stream().map(t -> t.substring(t.lastIndexOf('.') + 1))
                                                       .toList());
                configuration.shutdown();
                configuration = null;
            }
            outcomes.forEach(o -> LOGGER.warn("PROBE tx-begin-sweep: " + o));
        }

        @Test
        void throwingCompletedListener() {
            start((status, context, pc) -> {
                completedListenerCalls.incrementAndGet();
                throw new IllegalStateException("listener boom " + context.workflowId());
            }, UnaryOperator.identity());

            publishStarts();

            awaitQuietly(() -> completedListenerCalls.get() == WORKFLOWS);
            await().pollDelay(3, TimeUnit.SECONDS).until(() -> true);
            var completed = storedOfType("ProbeCompleted").size();
            LOGGER.warn("PROBE throwing-listener: listenerCalls=" + completedListenerCalls.get()
                                       + " workflowCompletedEvents=" + completed
                                       + " eventTypes=" + storedTypes());
        }
    }

    private void start(WorkflowStatusChangeListener completedListener,
                       UnaryOperator<org.axonframework.common.configuration.ComponentRegistry> extra) {
        start(completedListener, extra, ctx -> ctx.awaitExecute("step", Map.of(), (pc, payload) -> {
            notes.add("step message=" + typeOf(Message.fromContext(pc)));
            return Map.of();
        }));
    }

    private void start(WorkflowStatusChangeListener completedListener,
                       UnaryOperator<org.axonframework.common.configuration.ComponentRegistry> extra,
                       java.util.function.Consumer<SimpleWorkflowContext> body) {
        var module = WorkflowModule.defaults("probe", SimpleWorkflowContext.class).definition(
                d -> d.declarative(c -> (SimpleWorkflowContext ctx) -> body.accept(ctx))
                      .workflowName("probe")
                      .on(c -> EventConditions.fromQualifiedName(new QualifiedName(START)))
                      .customized((c, w) -> w.registerWorkflowStatusChangeListener(WorkflowStatus.COMPLETED,
                                                                                   completedListener))
        );
        engine = new InMemoryEventStorageEngine();
        var started = WorkflowConfigurer.create()
                                        .componentRegistry(r -> extra.apply(
                                                r.disableEnhancer(AxonServerConfigurationEnhancer.class)
                                                 .registerComponent(EventStorageEngine.class, c -> engine)
                                                 .registerModule(module)))
                                        .build();
        started.start();
        configuration = started;
    }

    /**
     * Waits up to 60 seconds without failing, so the PROBE line is printed on both sides.
     */
    private static void awaitQuietly(java.util.concurrent.Callable<Boolean> condition) {
        try {
            await().atMost(60, TimeUnit.SECONDS).until(condition);
        } catch (org.awaitility.core.ConditionTimeoutException e) {
            LOGGER.warn("PROBE timeout waiting for all listener calls");
        }
    }

    private void publishStarts() {
        for (int i = 0; i < WORKFLOWS; i++) {
            publish(new GenericEventMessage(new MessageType(START), Map.of("n", i)));
        }
    }

    private void publish(EventMessage event) {
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create()
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class).publish(ctx, event))
                     .orTimeout(10, TimeUnit.SECONDS)
                     .join();
    }

    private List<EventMessage> storedOfType(String typeName) {
        return stored().stream().filter(e -> e.type().name().endsWith(typeName)).toList();
    }

    private List<String> storedTypes() {
        return stored().stream().map(e -> e.type().name()).distinct().toList();
    }

    private List<EventMessage> stored() {
        return engine.source(SourcingCondition.conditionFor(EventCriteria.havingAnyTag()), null)
                     .<List<EventMessage>>reduce(new ArrayList<>(), (list, entry) -> {
                         if (!(entry.message() instanceof TerminalEventMessage)) {
                             list.add(entry.message());
                         }
                         return list;
                     })
                     .orTimeout(10, TimeUnit.SECONDS)
                     .join();
    }

    private Map<String, Long> failureKinds() {
        return listenerFailures.stream().collect(java.util.stream.Collectors.groupingBy(
                e -> {
                    var root = e.getCause() != null ? e.getCause() : e;
                    var message = String.valueOf(root.getMessage());
                    return root.getClass().getSimpleName() + ": " + message.substring(0, Math.min(70, message.length()));
                },
                java.util.stream.Collectors.counting()));
    }

    private static String typeOf(@Nullable Message message) {
        return message == null ? "none" : message.type().name();
    }

    private static final class CountingTransactionManager implements TransactionManager {

        private final AtomicInteger started = new AtomicInteger();
        private final AtomicInteger open = new AtomicInteger();
        private final AtomicInteger maxOpen = new AtomicInteger();

        @Override
        public Transaction startTransaction() {
            started.incrementAndGet();
            maxOpen.accumulateAndGet(open.incrementAndGet(), Math::max);
            return new Transaction() {
                @Override
                public void commit() {
                    open.decrementAndGet();
                }

                @Override
                public void rollback() {
                    open.decrementAndGet();
                }
            };
        }
    }
}
