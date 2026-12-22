/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.springboot.workflow;

import io.axoniq.framework.testcontainer.AxonServerContainer;
import io.axoniq.framework.workflow.annotation.Workflow;
import io.axoniq.framework.workflow.dsl.simple.SimpleWorkflowContext;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;

/**
 * Probe: prints how often a workflow runs for JPA and JDBC tokens after a restart, and for a node that is already up when
 * it claims the segments of a crashed node. Prints only, it asserts nothing.
 */
class WorkflowStartedTwiceSetupsProbeIT {

    private static final Logger logger = LoggerFactory.getLogger(WorkflowStartedTwiceSetupsProbeIT.class);
    private static final String START_EVENT = "io.axoniq.probe.CatchUpStarted";
    private static boolean jdbc;
    // Not the shared container: it is reused by every build on the machine, and their events would mix with these.
    private static final AxonServerContainer axonServer =
            new AxonServerContainer("docker.axoniq.io/axoniq/axonserver:latest")
                    .withAxonServerHostname("localhost")
                    .withDcbContext(true);
    private static final List<String> BODY_RUNS = new CopyOnWriteArrayList<>();
    private static final List<String> CHARGES = new CopyOnWriteArrayList<>();
    private static final List<String> FINISHED = new CopyOnWriteArrayList<>();

    @ParameterizedTest
    @CsvSource({"jpa,restart", "jdbc,restart", "jpa,claimLater", "jpa,claimLaterStartedLive"})
    void printsTheRuns(String tokens, String scenario) throws Exception {
        System.clearProperty("spring.autoconfigure.exclude");
        jdbc = tokens.equals("jdbc");
        if (!axonServer.isRunning()) {
            axonServer.start();
        }
        try (var postgres = new PostgreSQLContainer("postgres:16.2-alpine")) {
            postgres.start();
            if (jdbc) {
                sql(postgres, "CREATE TABLE TokenEntry (processorName VARCHAR(255) NOT NULL, segment INTEGER NOT NULL, "
                        + "mask INTEGER NOT NULL, token BYTEA NULL, tokenType VARCHAR(255) NULL, "
                        + "timestamp VARCHAR(255) NULL, owner VARCHAR(255) NULL, PRIMARY KEY (processorName,segment))");
            }
            var first = start(postgres, true);
            await().pollDelay(2, TimeUnit.SECONDS).until(() -> true);
            publish(first, "io.axoniq.probe.Unrelated", "none");
            await().pollDelay(3, TimeUnit.SECONDS).until(() -> true);
            var tokenStore = first.getBean(TokenStore.class).getClass().getSimpleName();
            closesWithin20Seconds(first);
            if (scenario.startsWith("claimLater")) {
                // A node that crashed just now still owns every segment, until the claim timeout of 10 seconds.
                var now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
                logger.warn("PROBE-SETUPS dead node owns {} rows", sql(postgres,
                        "UPDATE token_entry SET owner = 'dead-node', timestamp = '" + now + "'"));
            }
            var orderId = "order-" + UUID.randomUUID();
            var startedLive = scenario.endsWith("StartedLive");
            if (!startedLive) {
                try (var publisher = start(postgres, false)) {
                    publish(publisher, START_EVENT, orderId);
                }
                if (scenario.startsWith("claimLater")) {
                    var now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
                    sql(postgres, "UPDATE token_entry SET owner = 'dead-node', timestamp = '" + now + "'");
                }
            }
            var node = start(postgres, true);
            var up = System.nanoTime();
            if (startedLive) {
                publish(node, START_EVENT, orderId);
            }
            await().atMost(30, TimeUnit.SECONDS).until(() -> BODY_RUNS.contains(orderId));
            var millis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - up);
            await().pollDelay(2, TimeUnit.SECONDS).until(() -> true);
            logger.warn("PROBE-SETUPS tokens={} scenario={} bodyRuns={} charges={} firstRunMillisAfterNodeUp={}",
                        tokenStore, scenario, count(BODY_RUNS, orderId), count(CHARGES, orderId), millis);
            logger.warn("PROBE-SETUPS closedWithin20s={}", closesWithin20Seconds(node));
        }
    }

    private static int sql(PostgreSQLContainer postgres, String statement) throws SQLException {
        try (var connection = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(),
                                                          postgres.getPassword());
             var update = connection.createStatement()) {
            return update.executeUpdate(statement);
        }
    }

    private static boolean closesWithin20Seconds(ConfigurableApplicationContext context) {
        try {
            CompletableFuture.runAsync(context::close).orTimeout(20, TimeUnit.SECONDS).join();
            return true;
        } catch (CompletionException e) {
            return false;
        }
    }

    private static long count(List<String> list, String orderId) {
        return list.stream().filter(orderId::equals).count();
    }

    private static ConfigurableApplicationContext start(PostgreSQLContainer postgres, boolean workflows) {
        Configurator.setLevel("io.axoniq.framework.workflow.runtime.execution", Level.DEBUG);
        return new SpringApplicationBuilder(CatchUpApplication.class)
                .web(WebApplicationType.NONE)
                .properties(Map.<String, Object>of(
                        "axon.axonserver.servers", axonServer.getHost() + ":" + axonServer.getGrpcPort(),
                        "axon.workflow.enabled", String.valueOf(workflows),
                        "axon.postgresql.enabled", "false",
                        "axon.springcloud.enabled", "false",
                        "axon.multitenancy.enabled", "false",
                        "spring.datasource.url", postgres.getJdbcUrl(),
                        "spring.datasource.username", postgres.getUsername(),
                        "spring.datasource.password", postgres.getPassword(),
                        "spring.main.banner-mode", "off"
                ))
                .run("--spring.jpa.hibernate.ddl-auto=update", "--spring.autoconfigure.exclude=" + (jdbc
                        ? "org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration,"
                        + "org.springframework.boot.autoconfigure.data.jpa.JpaRepositoriesAutoConfiguration" : ""));
    }

    private static void publish(ConfigurableApplicationContext context, String eventName, String orderId) {
        var configuration = context.getBean(AxonConfiguration.class);
        var event = new GenericEventMessage(new MessageType(eventName), Map.of("orderId", orderId));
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
    static class CatchUpApplication {

        @Bean
        ChargingWorkflow chargingWorkflow() {
            return new ChargingWorkflow();
        }
    }

    public static class ChargingWorkflow {

        @Workflow(workflowName = "ChargingWorkflow", idProperty = "orderId", startOnEventName = START_EVENT)
        public void run(SimpleWorkflowContext context) {
            var orderId = String.valueOf(context.workflowPayload().get("orderId"));
            BODY_RUNS.add(orderId);
            context.execute("charge", (processingContext, payload) -> {
                CHARGES.add(orderId);
                return Map.of("charge", "done");
            });
            FINISHED.add(orderId);
        }
    }
}
