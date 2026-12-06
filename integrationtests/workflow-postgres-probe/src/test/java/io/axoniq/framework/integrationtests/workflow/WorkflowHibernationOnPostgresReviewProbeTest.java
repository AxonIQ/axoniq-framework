/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.integrationtests.workflow;

import com.zaxxer.hikari.HikariDataSource;
import io.axoniq.framework.postgresql.PostgresqlEventStorageEngine;
import io.axoniq.framework.workflow.configuration.WorkflowConfigurer;
import io.axoniq.framework.workflow.configuration.WorkflowModule;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowConfiguration;
import io.axoniq.framework.workflow.runtime.association.Associations;
import io.axoniq.framework.workflow.runtime.execution.AbstractWorkflowContext;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.PayloadPropertyWorkflowIdProvider;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.conversion.Converter;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWork;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkConfiguration;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStoreConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.PostgresTokenTableFactory;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;
import org.axonframework.messaging.eventstreaming.StreamableEventSource;
import org.axonframework.messaging.eventstreaming.StreamingCondition;
import org.axonframework.modelling.repository.Repository;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;
import org.postgresql.util.PSQLException;
import org.postgresql.util.PSQLState;

import java.io.PrintWriter;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTransientConnectionException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Function;
import java.util.logging.Logger;
import javax.sql.DataSource;

import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * Review probe for PR 799, not for merge: does an awaited event reach a hibernated workflow when the workflow store
 * fails or is slow, on a real PostgreSQL event store (embedded, no Docker), a JDBC token store and the workflow
 * module's default processor settings (default error handler and batch size)?
 * <p>
 * The same file runs on the PR base (no hibernation API, the workflow stays in memory) and the head (hibernation on,
 * through reflection), so each row has a base and a head result.
 *
 * @author Mateusz Nowak
 */
class WorkflowHibernationOnPostgresReviewProbeTest {

    private static final String MODULE = "pgprobe";
    private static final String WAIT_STEP = "awaitPaid";
    private static final AtomicInteger DATABASES = new AtomicInteger();
    private static EmbeddedPostgres postgres;

    private final List<AxonConfiguration> configurations = new ArrayList<>();
    private final List<HikariDataSource> pools = new ArrayList<>();
    private FaultyDataSource store;
    private FaultyDataSource stream;
    private boolean hibernationOff;
    private @Nullable KillableJdbcTransactionManager killable;
    private boolean killWakeBackend;
    private boolean readOnWakeTransaction;
    private boolean springTransactionManager;
    private final List<String> wakeWork = java.util.Collections.synchronizedList(new ArrayList<>());
    private final List<String> kills = java.util.Collections.synchronizedList(new ArrayList<>());
    private final List<String> wakeOutcomes = java.util.Collections.synchronizedList(new ArrayList<>());

    @BeforeAll
    static void startPostgres() throws Exception {
        // HikariCP validates every borrowed connection, so a backend the probe killed is not handed to a later
        // transaction, which would fail that transaction instead of the wake's commit
        System.setProperty("com.zaxxer.hikari.aliveBypassWindowMs", "0");
        postgres = EmbeddedPostgres.builder().start();
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        postgres.close();
    }

    @AfterEach
    void tearDown() {
        configurations.forEach(AxonConfiguration::shutdown);
        pools.forEach(HikariDataSource::close);
    }

    @Nested
    class SplitStore {

        @RepeatedTest(3)
        void awaitedEventReachesTheWorkflowWhenTheStoreReadFailsOnce() {
            // given: the processor streams from its own pool; the workflow store's pool is a separate one
            var configuration = start(true);
            var workflowId = startWaitingWorkflow(configuration);

            // when: the next read of the workflow store fails like a statement timeout
            store.failNextReads.set(1);
            publish(configuration, "paid", "order-1");

            // then
            report("splitReadFailsOnce", configuration, workflowId);
        }

        @Test
        void awaitedEventReachesTheWorkflowWithoutFaults() {
            // given: the control, same setup without a fault
            var configuration = start(true);
            var workflowId = startWaitingWorkflow(configuration);

            // when
            publish(configuration, "paid", "order-1");

            // then
            report("splitControl", configuration, workflowId);
        }

        @RepeatedTest(3)
        void awaitedEventReachesTheWorkflowWhenTheStorePoolHasNoConnectionOnce() {
            // given
            var configuration = start(true);
            var workflowId = startWaitingWorkflow(configuration);

            // when: the next connection request of the store's pool fails like an exhausted pool
            store.failNextConnections.set(1);
            publish(configuration, "paid", "order-1");

            // then
            report("splitPoolExhaustedOnce", configuration, workflowId);
        }

        @RepeatedTest(3)
        void awaitedEventReachesTheWorkflowWhenTheStoreReadIsSlowerThanTheRestoreTimeout() {
            // given: a restore timeout of 1 second
            var configuration = start(true);
            restoreTimeout(configuration, Duration.ofSeconds(1));
            var workflowId = startWaitingWorkflow(configuration);

            // when: the next read of the workflow store takes 3 seconds
            store.delayNextReadMillis.set(3000);
            publish(configuration, "paid", "order-1");

            // then
            report("splitReadSlow", configuration, workflowId);
        }

        @Test
        void storeReadsForOneAwaitedEvent() {
            // given: 5 workflows wait for 5 orders
            var configuration = start(true);
            var ids = new ArrayList<String>();
            for (int i = 1; i <= 5; i++) {
                ids.add(startWaitingWorkflow(configuration, "order-" + i));
            }

            // when: one awaited event arrives
            var readsBefore = store.wakeReads.get();
            publish(configuration, "paid", "order-3");
            awaitStatus(configuration, "order-3", WorkflowStatus.COMPLETED, Duration.ofSeconds(15));
            var readsForTheEvent = store.wakeReads.get() - readsBefore;

            // then: report how many store reads the one event cost
            System.out.println("PROBE-PG storeReadsForOneAwaitedEvent hibernation=" + hibernationAvailable()
                                       + " wakeReads=" + readsForTheEvent + " hibernatedWaiters=" + ids.size());
        }
    }

    @Nested
    class SingleStore {

        @RepeatedTest(3)
        void awaitedEventReachesTheWorkflowWhenTheWakeReadHitsAStatementTimeout() {
            // given: one pool for the event store, the stream and the token store
            var configuration = start(false);
            var workflowId = startWaitingWorkflow(configuration);

            // when: only the wake's read is cancelled once, like a statement_timeout on a long history; the token
            // store and the stream keep working
            store.wakeReadsOnly = true;
            store.failNextReads.set(1);
            publish(configuration, "paid", "order-1");

            // then
            report("singleWakeReadTimeoutOnce", configuration, workflowId);
        }

        @RepeatedTest(3)
        void awaitedEventReachesTheWorkflowWhenTheDatabaseIsDownForThreeSecondsDuringItsBatch() {
            // given: one pool for the event store, the stream and the token store
            var configuration = start(false);
            var workflowId = startWaitingWorkflow(configuration);

            // when: the database becomes unreachable for 3 seconds at the first statement the workflow engine runs on
            // the processor thread after the awaited event was published: the batch holding it is fetched already.
            // Head: the wake's read. Base: delivery to a workflow in memory runs no statement, so no outage starts.
            store.outageOnNextProcessorStatement = true;
            publish(configuration, "paid", "order-1");

            // then
            report("singleOutage3s", configuration, workflowId);
        }
    }

    /**
     * F2 real: the wake's unit of work runs on a real JDBC transaction, and the probe terminates that transaction's
     * PostgreSQL backend with {@code pg_terminate_backend} in the wake's prepare-commit phase, so the real
     * {@code Connection#commit()} runs against a dead backend. Nothing fakes the failure: whether the commit fails is
     * up to the driver.
     */
    @Nested
    class WakeCommitOnAKilledBackend {

        @RepeatedTest(3)
        void wakeTransactionAsTheEngineLeavesIt() {
            // given: the wake as the engine runs it; it loads the workflow in a restore unit of work of its own
            killWakeBackend = true;
            var configuration = start(false);
            var workflowId = startWaitingWorkflow(configuration);

            // when
            publish(configuration, "paid", "order-1");

            // then
            reportWake("pgKillWakeAsIs", configuration, workflowId);
        }

        @RepeatedTest(3)
        void wakeOnSpringDataSourceTransactionManager() {
            // given: the transaction manager Spring Boot registers for JDBC: AF5's SpringTransactionManager over
            // Spring's DataSourceTransactionManager, with a SpringDataSourceConnectionProvider
            killWakeBackend = true;
            springTransactionManager = true;
            var configuration = start(false);
            var workflowId = startWaitingWorkflow(configuration);

            // when
            publish(configuration, "paid", "order-1");

            // then
            reportWake("pgKillWakeSpringJdbc", configuration, workflowId);
        }

        @RepeatedTest(3)
        void harnessControlWakeTransactionWithOneStatement() {
            // given: a harness control, not production behaviour: the probe runs SELECT 1 on the wake's transaction,
            // so the transaction is open and its commit has to reach the killed backend
            killWakeBackend = true;
            readOnWakeTransaction = true;
            var configuration = start(false);
            var workflowId = startWaitingWorkflow(configuration);

            // when
            publish(configuration, "paid", "order-1");

            // then
            reportWake("pgKillWakeTxWithSelect1", configuration, workflowId);
        }

        @RepeatedTest(3)
        void hibernationOffControl() {
            // given: the same transaction manager and kill hook, with hibernation off
            killWakeBackend = true;
            hibernationOff = true;
            var configuration = start(false);
            var workflowId = startWaitingWorkflow(configuration);

            // when
            publish(configuration, "paid", "order-1");

            // then
            reportWake("pgKillHibernationOff", configuration, workflowId);
        }
    }

    private void reportWake(String row, AxonConfiguration configuration, String workflowId) {
        var completed = awaitStatus(configuration, workflowId, WorkflowStatus.COMPLETED, Duration.ofSeconds(20));
        var engine = engine(configuration);
        var execution = engine.workflowExecutions().stream().filter(e -> e.workflowId().equals(workflowId))
                              .findFirst();
        System.out.println("PROBE-PG " + row + " hibernation=" + hibernating() + " completedWithin20s=" + completed
                                   + " inMemory=" + execution.isPresent()
                                   + " running=" + execution.map(e -> e.isRunning()).orElse(null)
                                   + " hibernated=" + hibernated(engine, workflowId)
                                   + " killed=" + kills + " wakeOutcomes=" + wakeOutcomes
                                   + " wakeQueuedAfterInvocation=" + wakeWork);
        assertThat(completed).as("%s: the awaited event completes the workflow", row).isTrue();
    }

    private static boolean hibernated(WorkflowEngine engine, String workflowId) {
        try {
            var field = WorkflowEngine.class.getDeclaredField("hibernationSupport");
            field.setAccessible(true);
            var support = field.get(engine);
            var hibernations = support.getClass().getDeclaredField("hibernations");
            hibernations.setAccessible(true);
            return ((Map<?, ?>) hibernations.get(support)).containsKey(workflowId);
        } catch (ReflectiveOperationException e) {
            return false;
        }
    }

    /**
     * Terminates the given backend from an admin connection and waits until PostgreSQL removed it.
     */
    private void terminate(int pid) {
        try (var connection = postgres.getPostgresDatabase().getConnection();
             var kill = connection.prepareStatement("SELECT pg_terminate_backend(?)");
             var alive = connection.prepareStatement("SELECT count(*) FROM pg_stat_activity WHERE pid = ?")) {
            kill.setInt(1, pid);
            kill.execute();
            alive.setInt(1, pid);
            for (int i = 0; i < 100; i++) {
                try (var result = alive.executeQuery()) {
                    result.next();
                    if (result.getInt(1) == 0) {
                        kills.add("pid " + pid);
                        return;
                    }
                }
                LockSupport.parkNanos(Duration.ofMillis(20).toNanos());
            }
            throw new IllegalStateException("backend " + pid + " still alive");
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
    }

    private static final org.axonframework.messaging.core.Context.ResourceKey<Connection> WAKE_TX =
            org.axonframework.messaging.core.Context.ResourceKey.withLabel("probe-wake-tx");

    /** Marks a wake's unit of work: lists its queued work and kills its backend before its commit. */
    private final class KillingWakeUnitOfWorkFactory implements UnitOfWorkFactory {

        private final UnitOfWorkFactory delegate;

        private KillingWakeUnitOfWorkFactory(UnitOfWorkFactory delegate) {
            this.delegate = delegate;
        }

        @Override
        public UnitOfWork create(String identifier,
                                 Function<UnitOfWorkConfiguration, UnitOfWorkConfiguration> customization) {
            var unitOfWork = delegate.create(identifier, customization);
            if (identifier.startsWith("wake-")) {
                unitOfWork.runOnPreInvocation(ctx -> ctx.putResource(WAKE_TX, springTransactionManager
                        ? ((org.springframework.jdbc.datasource.ConnectionHolder) java.util.Objects.requireNonNull(
                        org.springframework.transaction.support.TransactionSynchronizationManager.getResource(store)))
                        .getConnection()
                        : ctx.getResource(KillableJdbcTransactionManager.TX_CONNECTION)));
                if (readOnWakeTransaction) {
                    unitOfWork.runOnPreInvocation(ctx -> ctx.getResource(JdbcTransactionalExecutorProvider.SUPPLIER_KEY)
                                                             .get().accept(connection -> {
                                try (var statement = connection.createStatement()) {
                                    statement.execute("SELECT 1");
                                }
                            }).join());
                }
                WakeCommitInspector.recordAfterInvocation(unitOfWork, wakeWork);
                unitOfWork.whenComplete(ctx -> wakeOutcomes.add("completed"));
                unitOfWork.onError((ctx, phase, e) -> wakeOutcomes.add("failed in " + phase + ": " + e));
                unitOfWork.runOnPrepareCommit(ctx -> {
                    try {
                        var backend = ctx.getResource(WAKE_TX).unwrap(org.postgresql.core.BaseConnection.class);
                        wakeOutcomes.add("driver transaction state before commit=" + backend.getTransactionState());
                        terminate(backend.getBackendPID());
                    } catch (SQLException e) {
                        throw new IllegalStateException(e);
                    }
                });
            }
            return unitOfWork;
        }
    }

    private boolean hibernating() {
        return hibernationAvailable() && !hibernationOff;
    }

    // ---- harness ----

    private AxonConfiguration start(boolean split) {
        var database = "probe" + DATABASES.incrementAndGet();
        try (var connection = postgres.getPostgresDatabase().getConnection();
             var statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + database);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
        store = new FaultyDataSource(pool(database));
        stream = split ? new FaultyDataSource(pool(database)) : store;
        var tokenDataSource = stream;
        var module = WorkflowModule.configure(MODULE, ProbeContext.class)
                                   .definition(d -> d.declarative(c -> this::body)
                                                     .workflowName(MODULE)
                                                     .on(c -> EventConditions.fromQualifiedName(
                                                             new QualifiedName("start")))
                                                     .customized((c, wc) -> wc.workflowIdProvider(
                                                             new PayloadPropertyWorkflowIdProvider("orderId"))))
                                   .contextFactory(c -> ProbeContext::new);
        if (hibernating()) {
            try {
                var settingsType = Class.forName("io.axoniq.framework.workflow.configuration.WorkflowHibernationConfiguration");
                var settings = settingsType.getConstructor(java.time.Duration.class)
                                           .newInstance(java.time.Duration.ofMillis(60_000L));
                WorkflowModule.OptionalPhase.class.getMethod("withHibernation", settingsType).invoke(module, settings);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        }
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(DataSource.class, cfg -> store)
                .registerComponent(TokenStore.class, cfg -> {
                    var tokenStore = new JdbcTokenStore(new JdbcTransactionalExecutorProvider(tokenDataSource),
                                                        new org.axonframework.conversion.jackson.JacksonConverter(),
                                                        JdbcTokenStoreConfiguration.DEFAULT);
                    tokenStore.createSchema(PostgresTokenTableFactory.INSTANCE);
                    return tokenStore;
                })
                .registerComponent(org.axonframework.messaging.core.unitofwork.transaction.TransactionManager.class,
                                   cfg -> springTransactionManager
                                           ? new org.axonframework.extension.spring.messaging.unitofwork.SpringTransactionManager(
                                                   new org.springframework.jdbc.datasource.DataSourceTransactionManager(
                                                           tokenDataSource),
                                                   null,
                                                   new org.axonframework.extension.spring.jdbc.SpringDataSourceConnectionProvider(
                                                           tokenDataSource))
                                           : killWakeBackend
                                                   ? (killable = new KillableJdbcTransactionManager(tokenDataSource))
                                                   : new JdbcTransactionManagerForProbe(tokenDataSource))
                .registerModule(module));
        if (killWakeBackend) {
            configurer.componentRegistry(cr -> cr.registerDecorator(
                    org.axonframework.common.configuration.DecoratorDefinition.forType(UnitOfWorkFactory.class)
                                                                              .with((cfg, name, delegate) ->
                                                                                            new KillingWakeUnitOfWorkFactory(delegate))));
        }
        if (split) {
            // The workflow processor takes the registered StreamableEventSource (SimpleWorkflowModule, default
            // processor config), so it streams through its own pool while the engine reads the EventStore.
            configurer.componentRegistry(cr -> cr.registerComponent(
                    StreamableEventSource.class,
                    cfg -> new EngineSource(new PostgresqlEventStorageEngine(stream,
                                                                             cfg.getComponent(EventConverter.class)))
            ));
        }
        var configuration = configurer.build();
        configurations.add(configuration);
        configuration.start();
        return configuration;
    }

    private HikariDataSource pool(String database) {
        var pool = new HikariDataSource();
        pool.setJdbcUrl(postgres.getJdbcUrl("postgres", database));
        pool.setMaximumPoolSize(10);
        pools.add(pool);
        return pool;
    }

    private String startWaitingWorkflow(AxonConfiguration configuration) {
        return startWaitingWorkflow(configuration, "order-1");
    }

    private String startWaitingWorkflow(AxonConfiguration configuration, String orderId) {
        publish(configuration, "start", orderId);
        await().atMost(15, TimeUnit.SECONDS).ignoreExceptions()
               .until(() -> durableState(configuration, orderId).getStep(WAIT_STEP).status() == StepStatus.STARTED);
        if (hibernating()) {
            var engine = engine(configuration);
            await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(100)).until(() -> {
                runPass(engine);
                return engine.workflowExecutions().stream().noneMatch(e -> e.workflowId().equals(orderId));
            });
        }
        return orderId;
    }

    private void report(String row, AxonConfiguration configuration, String workflowId) {
        var completed = awaitStatus(configuration, workflowId, WorkflowStatus.COMPLETED, Duration.ofSeconds(20));
        String status;
        try {
            status = String.valueOf(durableState(configuration, workflowId).workflowStatus());
        } catch (RuntimeException e) {
            status = "unreadable";
        }
        System.out.println("PROBE-PG " + row + " hibernation=" + hibernationAvailable() + " status=" + status
                                   + " storeFailures=" + store.injected.get() + " outageStartedAt=" + store.outageStartedAt
                                   + " injectedAt=" + store.injectedWhere);
        assertThat(completed).as("%s: the awaited event completes the workflow (status %s)", row, status).isTrue();
    }

    private boolean awaitStatus(AxonConfiguration configuration, String workflowId, WorkflowStatus status,
                                Duration within) {
        try {
            await().atMost(within).pollInterval(Duration.ofMillis(200)).ignoreExceptions()
                   .until(() -> durableState(configuration, workflowId).workflowStatus() == status);
            return true;
        } catch (org.awaitility.core.ConditionTimeoutException e) {
            return false;
        }
    }

    private void body(ProbeContext ctx) {
        var orderId = String.valueOf(ctx.workflowPayload().get("orderId"));
        ctx.awaitEvent(new WaitForStepDefinition(
                new PrimitiveMetadata(WAIT_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                EventConditions.fromQualifiedName(new QualifiedName("paid"),
                                                  Associations.associate(payloadProperty("orderId"), "=", orderId)),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5))
        ));
    }

    private static void publish(AxonConfiguration configuration, String eventName, String orderId) {
        var event = new GenericEventMessage(new MessageType(eventName), Map.of("orderId", orderId));
        await().atMost(15, TimeUnit.SECONDS).ignoreExceptions().until(() -> {
            configuration.getComponent(UnitOfWorkFactory.class)
                         .create("publish-" + eventName)
                         .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                                .publish(ctx, event)
                                                                .thenApply(ignored -> event))
                         .orTimeout(5, TimeUnit.SECONDS)
                         .join();
            return true;
        });
    }

    @SuppressWarnings("unchecked")
    private static EventSourcedWorkflowState durableState(AxonConfiguration configuration, String workflowId) {
        var repository = (Repository<String, EventSourcedWorkflowState>) configuration
                .getComponents(Repository.class).values().stream()
                .filter(candidate -> candidate.entityType().equals(EventSourcedWorkflowState.class))
                .findFirst()
                .or(() -> configuration.getModuleConfigurations().stream()
                                       .flatMap(m -> m.getComponents(Repository.class).values().stream())
                                       .filter(candidate -> candidate.entityType()
                                                                     .equals(EventSourcedWorkflowState.class))
                                       .findFirst())
                .orElseThrow();
        return configuration.getComponent(UnitOfWorkFactory.class)
                            .create("read-" + workflowId)
                            .executeWithResult(ctx -> repository.loadOrCreate(workflowId, ctx)
                                                                .thenApply(managed -> managed.entity()))
                            .orTimeout(5, TimeUnit.SECONDS)
                            .join();
    }

    private static WorkflowEngine engine(Configuration configuration) {
        return configuration.getComponents(WorkflowEngine.class).values().stream().findFirst()
                            .or(() -> configuration.getModuleConfigurations().stream()
                                                   .flatMap(m -> m.getComponents(WorkflowEngine.class).values()
                                                                  .stream())
                                                   .findFirst())
                            .orElseThrow();
    }

    private static boolean hibernationAvailable() {
        try {
            Class.forName("io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationSupport");
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    private static void runPass(WorkflowEngine engine) {
        try {
            var field = WorkflowEngine.class.getDeclaredField("hibernationSupport");
            field.setAccessible(true);
            var support = field.get(engine);
            var pass = java.util.Arrays.stream(support.getClass().getDeclaredMethods()).filter(m -> m.getParameterCount() == 0 && (m.getName().equals("scanForIdleWorkflows") || m.getName().equals("pass"))).findFirst().orElseThrow();
            pass.setAccessible(true);
            pass.invoke(support);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void restoreTimeout(AxonConfiguration configuration, Duration timeout) {
        try {
            var field = WorkflowEngine.class.getDeclaredField("restoreTimeout");
            field.setAccessible(true);
            field.set(engine(configuration), timeout);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Streams from an event storage engine of its own, so the processor reads through another pool than the workflow
     * store.
     */
    private record EngineSource(PostgresqlEventStorageEngine engine) implements StreamableEventSource {

        @Override
        public MessageStream<EventMessage> open(StreamingCondition condition, @Nullable ProcessingContext context) {
            return engine.stream(condition);
        }

        @Override
        public CompletableFuture<TrackingToken> firstToken(@Nullable ProcessingContext context) {
            return engine.firstToken();
        }

        @Override
        public CompletableFuture<TrackingToken> latestToken(@Nullable ProcessingContext context) {
            return engine.latestToken();
        }

        @Override
        public CompletableFuture<TrackingToken> tokenAt(Instant at, @Nullable ProcessingContext context) {
            return engine.tokenAt(at);
        }
    }

    /**
     * Delegates to a pool and injects the failures a production database shows: a read cancelled by a statement
     * timeout (the exception PostgreSQL raises), a pool that has no connection (the exception HikariCP raises), a
     * slow read, and an outage of every connection for a while. Reads are the paged event reads ({@code page AS}).
     */
    private static final class FaultyDataSource implements DataSource {

        private final DataSource delegate;
        private final AtomicInteger failNextReads = new AtomicInteger();
        private final AtomicInteger failNextConnections = new AtomicInteger();
        private final AtomicInteger delayNextReadMillis = new AtomicInteger();
        private final AtomicInteger injected = new AtomicInteger();
        private final AtomicInteger reads = new AtomicInteger();
        private volatile long outageUntilNanos;
        private volatile boolean outageOnNextProcessorStatement;
        private volatile boolean wakeReadsOnly;
        private volatile String outageStartedAt = "never";

        private FaultyDataSource(DataSource delegate) {
            this.delegate = delegate;
        }

        private final java.util.Set<String> injectedWhere = java.util.concurrent.ConcurrentHashMap.newKeySet();

        private final AtomicInteger wakeReads = new AtomicInteger();

        private static boolean fromWake() {
            return StackWalker.getInstance().walk(stream -> stream.anyMatch(
                    frame -> frame.getClassName().contains("WorkflowEngineHibernationSupport")));
        }

        private static boolean fromWorkflowEngine() {
            return StackWalker.getInstance().walk(stream -> stream.anyMatch(
                    frame -> frame.getClassName().contains("WorkflowEngine")));
        }

        private void recordWhere() {
            var frames = StackWalker.getInstance().walk(stream -> stream
                    .map(StackWalker.StackFrame::getClassName)
                    .filter(name -> name.contains("HibernationSupport") || name.contains("WorkflowEngine")
                            || name.contains("SimpleWorkflowManager") || name.contains("ReviewProbeTest"))
                    .map(name -> name.substring(name.lastIndexOf('.') + 1))
                    .distinct()
                    .limit(3)
                    .toList());
            injectedWhere.add(Thread.currentThread().getName().replaceAll("\\d+", "N") + frames);
        }

        private boolean inOutage() {
            return System.nanoTime() < outageUntilNanos;
        }

        @Override
        public Connection getConnection() throws SQLException {
            if (inOutage() || (fromWorkflowEngine() && decrementIfPositive(failNextConnections))) {
                injected.incrementAndGet();
                recordWhere();
                throw new SQLTransientConnectionException(
                        "probe - Connection is not available, request timed out after 30000ms.");
            }
            return wrap(delegate.getConnection());
        }

        @Override
        public Connection getConnection(String username, String password) throws SQLException {
            return getConnection();
        }

        private Connection wrap(Connection connection) {
            InvocationHandler handler = (proxy, method, args) -> {
                if (outageOnNextProcessorStatement && Thread.currentThread().getName().startsWith("WorkPackage")
                        && method.getName().startsWith("prepare") && fromWorkflowEngine()) {
                    outageOnNextProcessorStatement = false;
                    outageStartedAt = Thread.currentThread().getName().replaceAll("\\d+", "N")
                            + (fromWake() ? " in the wake" : " in the engine");
                    outageUntilNanos = System.nanoTime() + Duration.ofSeconds(3).toNanos();
                }
                if (inOutage() && !method.getName().equals("close")) {
                    injected.incrementAndGet();
                    throw new PSQLException("An I/O error occurred while sending to the backend.",
                                            PSQLState.CONNECTION_FAILURE);
                }
                var result = invoke(method, connection, args);
                if (method.getName().equals("prepareStatement") && args != null && args.length > 0
                        && args[0] instanceof String sql && sql.contains("page AS")) {
                    return statement((PreparedStatement) result);
                }
                return result;
            };
            return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(),
                                                       new Class<?>[]{Connection.class}, handler);
        }

        private PreparedStatement statement(PreparedStatement statement) {
            InvocationHandler handler = (proxy, method, args) -> {
                if (method.getName().startsWith("execute")) {
                    reads.incrementAndGet();
                    if (fromWake()) {
                        wakeReads.incrementAndGet();
                    }
                    if (inOutage() || ((!wakeReadsOnly || fromWake()) && decrementIfPositive(failNextReads))) {
                        injected.incrementAndGet();
                        recordWhere();
                        throw new PSQLException("ERROR: canceling statement due to statement timeout",
                                                PSQLState.QUERY_CANCELED);
                    }
                    var delay = delayNextReadMillis.getAndSet(0);
                    if (delay > 0) {
                        injected.incrementAndGet();
                        recordWhere();
                        LockSupport.parkNanos(Duration.ofMillis(delay).toNanos());
                    }
                }
                return invoke(method, statement, args);
            };
            return (PreparedStatement) Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),
                                                              new Class<?>[]{PreparedStatement.class}, handler);
        }

        private static Object invoke(java.lang.reflect.Method method, Object target, Object[] args)
                throws Throwable {
            try {
                return method.invoke(target, args);
            } catch (java.lang.reflect.InvocationTargetException e) {
                throw e.getCause();
            }
        }

        private static boolean decrementIfPositive(AtomicInteger counter) {
            return counter.getAndUpdate(value -> value > 0 ? value - 1 : 0) > 0;
        }

        @Override
        public PrintWriter getLogWriter() throws SQLException {
            return delegate.getLogWriter();
        }

        @Override
        public void setLogWriter(PrintWriter out) throws SQLException {
            delegate.setLogWriter(out);
        }

        @Override
        public void setLoginTimeout(int seconds) throws SQLException {
            delegate.setLoginTimeout(seconds);
        }

        @Override
        public int getLoginTimeout() throws SQLException {
            return delegate.getLoginTimeout();
        }

        @Override
        public Logger getParentLogger() throws SQLFeatureNotSupportedException {
            return delegate.getParentLogger();
        }

        @Override
        public <T> T unwrap(Class<T> iface) throws SQLException {
            return delegate.unwrap(iface);
        }

        @Override
        public boolean isWrapperFor(Class<?> iface) throws SQLException {
            return delegate.isWrapperFor(iface);
        }
    }

    /**
     * Workflow context of the probe workflows.
     */
    static class ProbeContext extends AbstractWorkflowContext {

        ProbeContext(Map<String, @Nullable Object> payload,
                     String workflowId,
                     ProcessingContext processingContext,
                     WorkflowConfiguration<?> workflowConfiguration) {
            super(workflowId, payload, processingContext, workflowConfiguration);
        }
    }
}
