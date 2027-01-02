/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.integrationtests.workflow;

import io.axoniq.framework.workflow.annotation.Workflow;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.simple.SimpleWorkflowContext;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.junit.jupiter.api.*;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Verifies, on the real autoconfiguration with a JPA token store on PostgreSQL, that a segment waiting for a workflow
 * with a full task queue does not keep a connection of the pool. With more such segments than the pool has
 * connections, any other transaction of the application would otherwise fail.
 */
class WorkflowTaskQueueBackpressureConnectionPoolIT {

    private static final int POOL_SIZE = 2;
    private static final int BUSY_WORKFLOWS = 3;
    private static final int TASK_QUEUE_CAPACITY = 5;
    private static final int SEGMENTS = 4;

    private static PostgreSQLContainer postgres;

    @BeforeAll
    static void startDatabase() {
        postgres = new PostgreSQLContainer("postgres:16.2-alpine");
        postgres.start();
    }

    @AfterAll
    static void stopDatabase() {
        postgres.stop();
    }

    @Test
    void anotherTransactionGetsAConnectionWhileMoreTaskQueuesAreFullThanThePoolHasConnections() {
        try (var application = start()) {
            var workflow = application.getBean(BusyWorkflow.class);
            try {
                // given - busy workflows, each in a segment of its own, that get more events than their queue holds
                publish(application, workflowIdsInDifferentSegments().map(id -> event("start", Map.of("id", id))));
                await().atMost(20, TimeUnit.SECONDS).until(() -> workflow.busy.getCount() == 0);
                publish(application,
                        IntStream.range(0, 4 * TASK_QUEUE_CAPACITY).mapToObj(i -> event("tick", Map.of())));
                await().atMost(20, TimeUnit.SECONDS).until(() -> fullTaskQueues(application) >= POOL_SIZE);

                // when - any other part of the application needs the database
                var otherTransaction = CompletableFuture.supplyAsync(() -> selectInTransaction(application));

                // then
                assertThat(otherTransaction).succeedsWithin(Duration.ofSeconds(5)).isEqualTo(1);
                await().atMost(10, TimeUnit.SECONDS).until(() -> fullTaskQueues(application) == BUSY_WORKFLOWS);
            } finally {
                workflow.mayContinue.countDown();
            }
        }
    }

    private static ConfigurableApplicationContext start() {
        return new SpringApplicationBuilder(BusyWorkflowApplication.class)
                .web(WebApplicationType.NONE)
                .properties(Map.<String, Object>ofEntries(
                        Map.entry("axon.axonserver.enabled", "false"),
                        Map.entry("axon.postgresql.enabled", "false"),
                        Map.entry("axon.springcloud.enabled", "false"),
                        Map.entry("axon.multitenancy.enabled", "false"),
                        Map.entry("axon.workflow.initial-segment-count", SEGMENTS),
                        Map.entry("axon.workflow.task-queue-capacity", TASK_QUEUE_CAPACITY),
                        Map.entry("spring.datasource.url", postgres.getJdbcUrl()),
                        Map.entry("spring.datasource.username", postgres.getUsername()),
                        Map.entry("spring.datasource.password", postgres.getPassword()),
                        Map.entry("spring.datasource.hikari.maximum-pool-size", POOL_SIZE),
                        Map.entry("spring.jpa.hibernate.ddl-auto", "update")
                ))
                .run();
    }

    private static Stream<String> workflowIdsInDifferentSegments() {
        return Segment.splitBalanced(Segment.ROOT_SEGMENT, SEGMENTS - 1)
                      .stream()
                      .limit(BUSY_WORKFLOWS)
                      .map(segment -> IntStream.iterate(0, i -> i + 1)
                                               .mapToObj(i -> "busy-" + i)
                                               .filter(segment::matches)
                                               .findFirst()
                                               .orElseThrow());
    }

    private static long fullTaskQueues(ConfigurableApplicationContext application) {
        return application.getBean(AxonConfiguration.class)
                          .getComponents(WorkflowEngine.class)
                          .get("WorkflowEngine[SimpleWorkflowContext]")
                          .workflowExecutions()
                          .stream()
                          .filter(execution -> !execution.hasRemainingCapacity())
                          .count();
    }

    private static Integer selectInTransaction(ConfigurableApplicationContext application) {
        var jdbcTemplate = application.getBean(JdbcTemplate.class);
        return new TransactionTemplate(application.getBean(PlatformTransactionManager.class))
                .execute(status -> jdbcTemplate.queryForObject("select 1", Integer.class));
    }

    private static EventMessage event(String name, Map<String, Object> payload) {
        return new GenericEventMessage(new MessageType(new QualifiedName(name)), payload);
    }

    private static void publish(ConfigurableApplicationContext application, Stream<EventMessage> events) {
        List<EventMessage> messages = events.toList();
        var configuration = application.getBean(AxonConfiguration.class);
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish")
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class).publish(ctx, messages))
                     .orTimeout(5, TimeUnit.SECONDS)
                     .join();
    }

    @Configuration
    @EnableAutoConfiguration
    static class BusyWorkflowApplication {

        @Bean
        BusyWorkflow busyWorkflow() {
            return new BusyWorkflow();
        }

        @Bean
        EventStorageEngine eventStorageEngine() {
            return new InMemoryEventStorageEngine();
        }
    }

    /**
     * Waits for ticks, but stays busy in code of its own until the test lets it continue. Meanwhile, it takes no task
     * from its queue.
     */
    public static class BusyWorkflow {

        private final CountDownLatch busy = new CountDownLatch(BUSY_WORKFLOWS);
        private final CountDownLatch mayContinue = new CountDownLatch(1);

        @Workflow(workflowName = "BusyWorkflow", idProperty = "id", startOnEventName = "start")
        public void run(SimpleWorkflowContext context) throws InterruptedException {
            var tick = context.waitForEvent("awaitTick", EventConditions.fromQualifiedName(new QualifiedName("tick")));
            busy.countDown();
            mayContinue.await();
            tick.await();
        }
    }
}
