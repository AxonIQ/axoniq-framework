/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.springboot.workflow;

import io.axoniq.framework.testcontainer.AxonServerContainer;
import io.axoniq.framework.testcontainer.SharedAxonServerContainer;
import io.axoniq.framework.workflow.annotation.Workflow;
import io.axoniq.framework.workflow.dsl.simple.SimpleWorkflowContext;
import jakarta.persistence.EntityManagerFactory;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.conversion.GeneralConverter;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.transaction.jpa.JpaTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jpa.JpaTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jpa.JpaTokenStoreConfiguration;
import org.junit.jupiter.api.*;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.axoniq.framework.workflow.dsl.api.EventAssociationsUtils.equalsTo;
import static io.axoniq.framework.workflow.dsl.api.EventAssociationsUtils.payloadProperty;
import static io.axoniq.framework.workflow.runtime.association.Associations.associate;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Probe: Spring Boot applications that start and run workflows on the base keep doing so after an upgrade to the
 * version with the workflow index, at the defaults (no {@code axon.workflow.index.*} property set). Each test uses a
 * fresh PostgreSQL database and the shared Axon Server as event store. The class compiles on the base too: it names no
 * class of the workflow index.
 */
class WorkflowIndexUpgradeAtDefaultsIT {

    private static final String START_EVENT = "io.axoniq.index.UpgradeProbeStarted";
    private static final Set<String> STARTED = ConcurrentHashMap.newKeySet();
    private static final Set<String> COMPLETED = ConcurrentHashMap.newKeySet();
    private static final Map<String, AtomicInteger> RUNS = new ConcurrentHashMap<>();
    private static final AtomicInteger DATABASES = new AtomicInteger();

    private static final AxonServerContainer axonServer = SharedAxonServerContainer.INSTANCE;
    private static PostgreSQLContainer postgres;
    private String database;

    @BeforeAll
    static void startInfrastructure() {
        SharedAxonServerContainer.ensureStarted();
        postgres = new PostgreSQLContainer("postgres:16.2-alpine");
        postgres.start();
    }

    @AfterAll
    static void stopDatabase() {
        postgres.stop();
    }

    @BeforeEach
    void freshDatabase() throws SQLException {
        database = "upgrade" + DATABASES.incrementAndGet();
        try (var connection = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(),
                                                          postgres.getPassword());
             var statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + database);
        }
    }

    @Nested
    class AnApplicationThatRunsWorkflowsOnTheBase {

        @Test
        void keepsRunningThemWithAnInMemoryTokenStoreBean() {
            // given - JPA on the classpath, tokens kept in memory (common in tests and demos)
            ConfigurableApplicationContext started;
            try {
                started = start(WithInMemoryTokenStore.class, Map.of());
            } catch (RuntimeException e) {
                var cause = e;
                Throwable root = e;
                while (root.getCause() != null) {
                    root = root.getCause();
                }
                System.out.println("PROBE in-memory token store bean: startupFailed=" + root.getClass().getSimpleName()
                                           + ": " + root.getMessage());
                throw cause;
            }
            try (var context = started) {
                // when / then
                assertWorkflowRunsToCompletion(context);
            }
        }

        @Test
        void keepsRunningThemWithTwoTokenStoreBeans() {
            // given - a second token store for another processor (axon.eventhandling.processors.*.token-store), the first @Primary
            try (var context = start(WithTwoTokenStores.class, Map.of())) {
                // when / then
                assertWorkflowRunsToCompletion(context);
            }
        }

        @Test
        void keepsRunningThemWithADecoratedJpaTokenStoreBean() {
            // given - the JpaTokenStore wrapped by the application (metrics, logging)
            try (var context = start(WithDecoratedTokenStore.class, Map.of())) {
                // when / then
                assertWorkflowRunsToCompletion(context);
                System.out.println("PROBE decorated: " + describeIndex(context));
            }
        }
    }

    @Nested
    class AnUpgradeWithoutTheIndexTables {

        @Test
        @Disabled("Hangs on the base too (context close after a failed publish); JpaWorkflowIndexUpgradeWithoutTablesIT covers this case")
        void jpaWithDdlAutoNoneKeepsStoringTokens() throws Exception {
            // given / when / then - the upgraded application starts at the Spring Boot default for PostgreSQL
            upgradeKeepsStoringTokens(
                    Map.of("spring.jpa.hibernate.ddl-auto", "update", "axon.workflow.index.enabled", "false"),
                    Map.of("spring.jpa.hibernate.ddl-auto", "none"),
                    "SELECT segment, encode(token, 'hex') FROM token_entry"
                            + " WHERE processor_name NOT LIKE 'WorkflowHistory%' ORDER BY segment"
            );
        }

        @Test
        void jpaWithDdlAutoValidateStarts() {
            // given - the application ran before the upgrade
            try (var context = start(WaitingWorkflowApplication.class, Map.of(
                    "spring.jpa.hibernate.ddl-auto", "update",
                    "axon.workflow.index.enabled", "false"))) {
                awaitProcessorReady(context);
            }

            // when - the upgraded application validates its schema
            try (var context = start(WaitingWorkflowApplication.class,
                                     Map.of("spring.jpa.hibernate.ddl-auto", "validate"))) {
                // then
                assertWorkflowRunsToCompletion(context);
            }
        }

        @Test
        void jdbcKeepsStoringTokens() throws Exception {
            // given - a JDBC application with its token table
            try (var connection = connection();
                 var statement = connection.createStatement()) {
                statement.execute("CREATE TABLE TokenEntry (processorName VARCHAR(255) NOT NULL, "
                                          + "segment INTEGER NOT NULL, mask INTEGER NOT NULL, token BYTEA NULL, "
                                          + "tokenType VARCHAR(255) NULL, timestamp VARCHAR(255) NULL, "
                                          + "owner VARCHAR(255) NULL, PRIMARY KEY (processorName,segment))");
            }
            // when / then - the upgraded application starts at the defaults
            upgradeKeepsStoringTokens(
                    withoutJpa(Map.of("axon.workflow.index.enabled", "false")),
                    withoutJpa(Map.of()),
                    "SELECT segment, encode(token, 'hex') FROM TokenEntry"
                            + " WHERE processorName NOT LIKE 'WorkflowHistory%' ORDER BY segment"
            );
        }

        /**
         * Runs the application once as before the upgrade with a waiting workflow, then upgraded: the waiting
         * workflow and a new one complete, and the tokens of the workflow processor move. Then restarts it, and
         * prints how often the completed workflows ran their body.
         */
        private void upgradeKeepsStoringTokens(Map<String, Object> beforeUpgrade,
                                               Map<String, Object> afterUpgrade,
                                               String tokenQuery) throws Exception {
            var before = newOrderId();
            try (var context = start(WaitingWorkflowApplication.class, beforeUpgrade)) {
                awaitProcessorReady(context);
                publishStart(context, before);
                await().atMost(30, TimeUnit.SECONDS).until(() -> STARTED.contains(before));
            }

            String tokensAtStart;
            String tokensAfterWork;
            var after = newOrderId();
            try (var context = start(WaitingWorkflowApplication.class, afterUpgrade)) {
                System.out.println("PROBE tables: " + tables());
                awaitProcessorReady(context);
                tokensAtStart = queryRows(tokenQuery);
                publishPaid(context, before);
                var completed = completesWithin(before, 30);
                System.out.println("PROBE upgraded: waitingWorkflowCompletedWithin30s=" + completed
                                           + " tokensMovedSinceStart=" + !tokensAtStart.equals(queryRows(tokenQuery)));
                assertThat(completed).as("the workflow waiting from before the upgrade completes").isTrue();
                publishStart(context, after);
                await().atMost(30, TimeUnit.SECONDS).until(() -> STARTED.contains(after));
                publishPaid(context, after);
                await().atMost(30, TimeUnit.SECONDS).until(() -> COMPLETED.contains(after));
                Thread.sleep(3000);
                tokensAfterWork = queryRows(tokenQuery);
            }
            var runsBeforeRestart = RUNS.get(after).get();
            try (var context = start(WaitingWorkflowApplication.class, afterUpgrade)) {
                awaitProcessorReady(context);
                Thread.sleep(3000);
            }
            System.out.println("PROBE tokensMoved=" + !tokensAtStart.equals(tokensAfterWork)
                                       + " runsOfCompletedWorkflowBeforeRestart=" + runsBeforeRestart
                                       + " afterRestart=" + RUNS.get(after).get());
            assertThat(tokensAfterWork).isNotEqualTo(tokensAtStart);
            assertThat(RUNS.get(after).get()).isEqualTo(runsBeforeRestart);
        }
    }

    private static boolean completesWithin(String orderId, int seconds) {
        try {
            await().atMost(seconds, TimeUnit.SECONDS).until(() -> COMPLETED.contains(orderId));
            return true;
        } catch (org.awaitility.core.ConditionTimeoutException e) {
            return false;
        }
    }

    private String queryRows(String sql) throws SQLException {
        try (var connection = connection();
             var statement = connection.prepareStatement(sql);
             var result = statement.executeQuery()) {
            var rows = new ArrayList<String>();
            while (result.next()) {
                rows.add(result.getString(1) + ":" + result.getString(2));
            }
            return rows.toString();
        }
    }

    private static Map<String, Object> withoutJpa(Map<String, Object> properties) {
        var all = new HashMap<String, Object>(properties);
        all.put("spring.autoconfigure.exclude",
                "org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration,"
                        + "org.springframework.boot.autoconfigure.data.jpa.JpaRepositoriesAutoConfiguration");
        return all;
    }

    /**
     * Publishes a start event for a new workflow and its awaited event, and waits until the workflow completed.
     */
    private static void assertWorkflowRunsToCompletion(ConfigurableApplicationContext context) {
        awaitProcessorReady(context);
        var orderId = newOrderId();
        publishStart(context, orderId);
        await().atMost(30, TimeUnit.SECONDS).until(() -> STARTED.contains(orderId));
        publishPaid(context, orderId);
        await().atMost(30, TimeUnit.SECONDS).until(() -> COMPLETED.contains(orderId));
    }

    /**
     * The processor starts at the head of the stream: publish warm-up starts until one of them runs.
     */
    private static void awaitProcessorReady(ConfigurableApplicationContext context) {
        var warmUps = new ArrayList<String>();
        try {
            await().atMost(60, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(500)).until(() -> {
                var warmUp = "warmup-" + UUID.randomUUID();
                warmUps.add(warmUp);
                publishStart(context, warmUp);
                return warmUps.stream().anyMatch(STARTED::contains);
            });
        } catch (org.awaitility.core.ConditionTimeoutException e) {
            System.out.println("PROBE processor ready: no workflow started within 60s, " + warmUps.size()
                                       + " start events published");
            throw e;
        }
    }

    private ConfigurableApplicationContext start(Class<?> application, Map<String, Object> extra) {
        var properties = new HashMap<String, Object>(Map.of(
                "axon.axonserver.servers", axonServer.getHost() + ":" + axonServer.getGrpcPort(),
                "axon.postgresql.enabled", "false",
                "axon.springcloud.enabled", "false",
                "axon.multitenancy.enabled", "false",
                "spring.datasource.url", jdbcUrl(),
                "spring.datasource.username", postgres.getUsername(),
                "spring.datasource.password", postgres.getPassword(),
                "spring.jpa.hibernate.ddl-auto", "update"
        ));
        properties.putAll(extra);
        return new SpringApplicationBuilder(application).web(WebApplicationType.NONE).properties(properties).run();
    }

    private String jdbcUrl() {
        return "jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getMappedPort(5432) + "/" + database;
    }

    private java.sql.Connection connection() throws SQLException {
        return DriverManager.getConnection(jdbcUrl(), postgres.getUsername(), postgres.getPassword());
    }

    private List<String> tables() throws SQLException {
        try (var connection = connection();
             var statement = connection.prepareStatement(
                     "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY 1");
             var result = statement.executeQuery()) {
            var names = new ArrayList<String>();
            while (result.next()) {
                names.add(result.getString(1));
            }
            return names;
        }
    }

    private static String describeIndex(ConfigurableApplicationContext context) {
        try {
            var type = Class.forName("io.axoniq.framework.workflow.runtime.execution.WorkflowIndex");
            var indexes = context.getBeansOfType(type);
            var description = new StringBuilder();
            for (var index : indexes.values()) {
                description.append(index.getClass().getSimpleName()).append(" storesWithToken=")
                           .append(type.getMethod("storesWithToken").invoke(index));
            }
            return description.toString();
        } catch (ReflectiveOperationException e) {
            return "no workflow index (" + e.getClass().getSimpleName() + ")";
        }
    }

    private static String newOrderId() {
        return "order-" + UUID.randomUUID();
    }

    private static void publishStart(ConfigurableApplicationContext context, String orderId) {
        publish(context.getBean(AxonConfiguration.class),
                new GenericEventMessage(new MessageType(START_EVENT), Map.of("orderId", orderId)));
    }

    private static void publishPaid(ConfigurableApplicationContext context, String orderId) {
        var configuration = context.getBean(AxonConfiguration.class);
        var paid = new UpgradeProbePaid(orderId);
        publish(configuration, new GenericEventMessage(
                configuration.getComponent(MessageTypeResolver.class).resolveOrThrow(paid), paid
        ));
    }

    private static void publish(AxonConfiguration configuration, EventMessage event) {
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish")
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, event)
                                                            .thenApply(ignored -> event))
                     .orTimeout(5, TimeUnit.SECONDS)
                     .join();
    }

    private static JpaTokenStore jpaTokenStore(EntityManagerFactory entityManagerFactory, GeneralConverter converter) {
        return new JpaTokenStore(new JpaTransactionalExecutorProvider(entityManagerFactory),
                                 converter,
                                 JpaTokenStoreConfiguration.DEFAULT);
    }

    @Configuration
    @EnableAutoConfiguration
    static class WaitingWorkflowApplication {

        @Bean
        UpgradeProbeWorkflow upgradeProbeWorkflow() {
            return new UpgradeProbeWorkflow();
        }
    }

    @Configuration
    static class WithInMemoryTokenStore extends WaitingWorkflowApplication {

        @Bean
        TokenStore tokenStore() {
            return new InMemoryTokenStore();
        }
    }

    @Configuration
    static class WithTwoTokenStores extends WaitingWorkflowApplication {

        @Bean
        @Primary
        TokenStore tokenStore(EntityManagerFactory entityManagerFactory, GeneralConverter converter) {
            return jpaTokenStore(entityManagerFactory, converter);
        }

        @Bean
        TokenStore reportingTokenStore(EntityManagerFactory entityManagerFactory, GeneralConverter converter) {
            return jpaTokenStore(entityManagerFactory, converter);
        }
    }

    @Configuration
    static class WithDecoratedTokenStore extends WaitingWorkflowApplication {

        @Bean
        TokenStore tokenStore(EntityManagerFactory entityManagerFactory, GeneralConverter converter) {
            TokenStore delegate = jpaTokenStore(entityManagerFactory, converter);
            return (TokenStore) Proxy.newProxyInstance(
                    TokenStore.class.getClassLoader(), new Class<?>[]{TokenStore.class},
                    (proxy, method, arguments) -> {
                        try {
                            return method.invoke(delegate, arguments);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    });
        }
    }

    public record UpgradeProbePaid(String orderId) {

    }

    public static class UpgradeProbeWorkflow {

        @Workflow(workflowName = "UpgradeProbeWorkflow", idProperty = "orderId", startOnEventName = START_EVENT)
        public void run(SimpleWorkflowContext context) {
            var orderId = String.valueOf(context.workflowPayload().get("orderId"));
            STARTED.add(orderId);
            RUNS.computeIfAbsent(orderId, id -> new AtomicInteger()).incrementAndGet();
            context.awaitEvent("awaitPaid", UpgradeProbePaid.class,
                               associate(payloadProperty("orderId"), equalsTo(orderId)),
                               step -> step.timeout(Duration.ofMinutes(5)));
            COMPLETED.add(orderId);
        }
    }
}
