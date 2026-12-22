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
import jakarta.persistence.EntityManagerFactory;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.config.Configurator;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Probe: a Spring Boot workflow application at defaults (Axon Server, JPA tokens on Postgres, workflow index on, 16
 * segments, batch size 1) restarts after another application published one start event while it was down.
 */
class WorkflowStartOnCatchUpProbeIT {

    private static final Logger logger = LoggerFactory.getLogger(WorkflowStartOnCatchUpProbeIT.class);
    private static final String START_EVENT = "io.axoniq.probe.CatchUpStarted";
    private static final int ROUNDS = 5;
    // Not the shared container: it is reused by every build on the machine, and their events would mix with these.
    private static final AxonServerContainer axonServer =
            new AxonServerContainer("docker.axoniq.io/axoniq/axonserver:latest")
                    .withAxonServerHostname("localhost")
                    .withDcbContext(true);
    private static final List<String> BODY_RUNS = new CopyOnWriteArrayList<>();
    private static final List<String> CHARGES = new CopyOnWriteArrayList<>();
    private static final List<String> FINISHED = new CopyOnWriteArrayList<>();

    @Test
    void runsAWorkflowStartedWhileTheApplicationWasDownOnce() {
        axonServer.start();
        var report = new ArrayList<String>();
        try (var postgres = new PostgreSQLContainer("postgres:16.2-alpine")) {
            postgres.start();
            // given: the application stored its tokens and stopped
            try (var first = start(postgres, true)) {
                await().atMost(30, TimeUnit.SECONDS).until(() -> tokenRows(first, "").size() >= 16);
                publish(first, "io.axoniq.probe.Unrelated", "none");
                try {
                    await().atMost(15, TimeUnit.SECONDS)
                           .until(() -> tokenRows(first, "and t.token is not null").size() >= 16);
                } finally {
                    logger.warn("PROBE-CATCHUP stored tokens {}", tokenRows(first, "and t.token is not null"));
                }
            }
            for (int round = 1; round <= ROUNDS; round++) {
                // when: another application publishes a start event, then the application starts again
                var orderId = "order-" + UUID.randomUUID();
                try (var publisher = start(postgres, false)) {
                    publish(publisher, START_EVENT, orderId);
                }
                var restarted = start(postgres, true);
                var startedAt = System.nanoTime();
                try {
                    await().atMost(20, TimeUnit.SECONDS).until(() -> FINISHED.contains(orderId));
                } catch (ConditionTimeoutException e) {
                    // Reported below as finished=0.
                }
                await().pollDelay(1, TimeUnit.SECONDS).until(() -> true);
                logger.warn("PROBE-CATCHUP round={} order={} millis={}", round, orderId,
                            TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedAt));
                var closed = closesWithin20Seconds(restarted);
                var line = "bodyRuns=" + count(BODY_RUNS, orderId) + " charges=" + count(CHARGES, orderId)
                        + " finished=" + count(FINISHED, orderId) + " closedWithin20s=" + closed;
                logger.warn("PROBE-CATCHUP round={} {}", round, line);
                report.add(line);
                if (!closed) {
                    // The application that hangs keeps its segments, so a next round says nothing.
                    break;
                }
            }
        }
        assertThat(report).containsOnly("bodyRuns=1 charges=1 finished=1 closedWithin20s=true");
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
                .run("--spring.jpa.hibernate.ddl-auto=update");
    }

    private static List<String> tokenRows(ConfigurableApplicationContext context, String condition) {
        try (var entityManager = context.getBean(EntityManagerFactory.class).createEntityManager()) {
            return entityManager.createQuery("select concat(t.processorName, '/', t.segment) from TokenEntry t "
                                                     + "where t.processorName not like '%History%' "
                                                     + condition,
                                             String.class).getResultList();
        }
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
