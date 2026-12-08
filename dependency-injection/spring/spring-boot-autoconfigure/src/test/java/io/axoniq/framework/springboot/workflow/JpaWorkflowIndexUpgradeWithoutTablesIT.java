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
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import jakarta.persistence.EntityManagerFactory;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.junit.jupiter.api.*;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.DriverManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import static io.axoniq.framework.workflow.dsl.api.EventAssociationsUtils.equalsTo;
import static io.axoniq.framework.workflow.dsl.api.EventAssociationsUtils.payloadProperty;
import static io.axoniq.framework.workflow.runtime.association.Associations.associate;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Probe: a Spring Boot application with JPA whose schema is managed by migrations ({@code ddl-auto=none}) upgrades to
 * the version with the workflow index, which is on by default, without adding the four index tables.
 */
class JpaWorkflowIndexUpgradeWithoutTablesIT {

    private static final String START_EVENT = "io.axoniq.index.UpgradeStarted";
    private static final Set<String> COMPLETED = ConcurrentHashMap.newKeySet();

    private static final AxonServerContainer axonServer = SharedAxonServerContainer.INSTANCE;

    @BeforeAll
    static void startInfrastructure() {
        SharedAxonServerContainer.ensureStarted();
    }

    @Test
    void upgradeWithTheDefaultIndexAndNoIndexTables() throws Exception {
        runUpgrade("probe", List.of());
    }

    @Test
    void controlUpgradeWithTheIndexTurnedOff() throws Exception {
        runUpgrade("control", List.of("--axon.workflow.index.enabled=false"));
    }

    private void runUpgrade(String label, List<String> upgradedProperties) throws Exception {
        try (var postgres = new PostgreSQLContainer("postgres:16.2-alpine")) {
            postgres.start();
            // given - the old version (no index entities, so no index tables) created its schema and a waiting workflow
            var waitingBefore = newOrderId();
            try (var old = start(postgres, "update", List.of("--axon.workflow.index.enabled=false"))) {
                await().atMost(30, TimeUnit.SECONDS).until(() -> storedTokens(old) > 0);
                publishStart(old.getBean(AxonConfiguration.class), waitingBefore);
                Thread.sleep(3000);
            }
            var tablesBefore = indexTables(postgres);

            // when - the upgraded version starts on the schema the migrations manage, without index tables
            ConfigurableApplicationContext upgraded;
            try {
                upgraded = start(postgres, "none", upgradedProperties);
            } catch (Exception e) {
                System.out.println("PROBE-UPGRADE " + label + " startupFailed=" + e);
                return;
            }
            try (upgraded) {
                var configuration = upgraded.getBean(AxonConfiguration.class);
                var startedAfter = newOrderId();
                publishStart(configuration, startedAfter);
                Thread.sleep(2000);
                var tokensBefore = tokens(postgres);
                publishPaid(configuration, waitingBefore);
                publishPaid(configuration, startedAfter);
                boolean bothCompleted;
                try {
                    await().atMost(20, TimeUnit.SECONDS)
                           .until(() -> COMPLETED.containsAll(List.of(waitingBefore, startedAfter)));
                    bothCompleted = true;
                } catch (Exception timeout) {
                    bothCompleted = false;
                }
                Thread.sleep(3000);
                var tokensAfter = tokens(postgres);
                System.out.println("PROBE-UPGRADE " + label
                                           + " indexBeans=" + upgraded.getBeansOfType(WorkflowIndex.class).size()
                                           + " indexTablesBefore=" + tablesBefore
                                           + " waitingBeforeCompleted=" + COMPLETED.contains(waitingBefore)
                                           + " startedAfterCompleted=" + COMPLETED.contains(startedAfter)
                                           + " bothCompletedWithin20s=" + bothCompleted
                                           + " tokenRowsChangedAfterPaid=" + !tokensBefore.equals(tokensAfter)
                                           + " tokenRows=" + tokensAfter.size());
                // then - both workflows complete, as they do with the index off
                assertThat(COMPLETED).contains(waitingBefore, startedAfter);
            }
        }
    }

    private static ConfigurableApplicationContext start(PostgreSQLContainer postgres,
                                                        String ddlAuto,
                                                        List<String> properties) {
        Map<String, Object> defaults = new HashMap<>();
        defaults.put("axon.axonserver.servers", axonServer.getHost() + ":" + axonServer.getGrpcPort());
        defaults.put("axon.postgresql.enabled", "false");
        defaults.put("axon.springcloud.enabled", "false");
        defaults.put("axon.multitenancy.enabled", "false");
        defaults.put("spring.datasource.url", postgres.getJdbcUrl());
        defaults.put("spring.datasource.username", postgres.getUsername());
        defaults.put("spring.datasource.password", postgres.getPassword());
        defaults.put("spring.jpa.hibernate.ddl-auto", ddlAuto);
        return new SpringApplicationBuilder(UpgradeApplication.class)
                .web(WebApplicationType.NONE)
                .properties(defaults)
                .run(properties.toArray(String[]::new));
    }

    private static List<String> indexTables(PostgreSQLContainer postgres) throws Exception {
        var tables = new ArrayList<String>();
        try (var connection = DriverManager.getConnection(postgres.getJdbcUrl(),
                                                          postgres.getUsername(),
                                                          postgres.getPassword());
             var rs = connection.createStatement().executeQuery(
                     "select table_name from information_schema.tables where table_name like '%workflow_index%'")) {
            while (rs.next()) {
                tables.add(rs.getString(1));
            }
        }
        return tables;
    }

    private static Map<String, String> tokens(PostgreSQLContainer postgres) throws Exception {
        var tokens = new HashMap<String, String>();
        try (var connection = DriverManager.getConnection(postgres.getJdbcUrl(),
                                                          postgres.getUsername(),
                                                          postgres.getPassword());
             var rs = connection.createStatement().executeQuery(
                     "select processor_name, segment, token::text || '@' || timestamp from token_entry")) {
            while (rs.next()) {
                tokens.put(rs.getString(1) + "/" + rs.getInt(2), rs.getString(3));
            }
        }
        return tokens;
    }

    private static long storedTokens(ConfigurableApplicationContext context) {
        try (var entityManager = context.getBean(EntityManagerFactory.class).createEntityManager()) {
            return entityManager.createQuery("select count(t) from TokenEntry t", Long.class).getSingleResult();
        }
    }

    private static String newOrderId() {
        return "order-" + UUID.randomUUID();
    }

    private static void publishStart(AxonConfiguration configuration, String orderId) {
        publish(configuration, new GenericEventMessage(new MessageType(START_EVENT), Map.of("orderId", orderId)));
    }

    private static void publishPaid(AxonConfiguration configuration, String orderId) {
        var paid = new UpgradePaid(orderId);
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

    @Configuration
    @EnableAutoConfiguration
    static class UpgradeApplication {

        @Bean
        UpgradeWorkflow upgradeWorkflow() {
            return new UpgradeWorkflow();
        }
    }

    public record UpgradePaid(String orderId) {

    }

    public static class UpgradeWorkflow {

        @Workflow(workflowName = "UpgradeWorkflow", idProperty = "orderId", startOnEventName = START_EVENT)
        public void run(SimpleWorkflowContext context) {
            var orderId = String.valueOf(context.workflowPayload().get("orderId"));
            context.awaitEvent("awaitPaid", UpgradePaid.class,
                               associate(payloadProperty("orderId"), equalsTo(orderId)),
                               step -> step.timeout(Duration.ofMinutes(5)));
            COMPLETED.add(orderId);
        }
    }
}
