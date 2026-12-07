/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.index.jdbc;

import io.axoniq.framework.workflow.runtime.execution.SegmentKeyRange;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange.WakesAtSet;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange.WorkflowStarted;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChanges;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexRows;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.junit.jupiter.api.*;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.SQLException;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Shows what a node at the head of this change does when it meets workflow index rows of another shape, as a later
 * version of the engine could write them. Prints one line per case; the cases never fail on purpose.
 */
class WorkflowIndexShapeProbeTest {

    private static PostgreSQLContainer postgres;
    private PGSimpleDataSource dataSource;
    private JdbcWorkflowIndex index;

    @BeforeAll
    static void start() {
        postgres = new PostgreSQLContainer("postgres:16.2-alpine");
        postgres.start();
    }

    @AfterAll
    static void stop() {
        postgres.stop();
    }

    @BeforeEach
    void emptyDatabase() throws SQLException {
        dataSource = new PGSimpleDataSource();
        dataSource.setUrl(postgres.getJdbcUrl());
        dataSource.setUser(postgres.getUsername());
        dataSource.setPassword(postgres.getPassword());
        sql("DROP SCHEMA public CASCADE", "CREATE SCHEMA public");
        index = new JdbcWorkflowIndex(new JdbcTransactionalExecutorProvider(dataSource),
                                      new JacksonConverter(),
                                      JdbcWorkflowIndexConfiguration.DEFAULT);
        index.createSchema(PostgresWorkflowIndexTableFactory.INSTANCE, null).orTimeout(10, TimeUnit.SECONDS).join();
        index.initialize("orders", Set.of(), List.of()).orTimeout(10, TimeUnit.SECONDS).join();
    }

    @Test
    void createSchemaTwice() {
        report("createSchema twice", () -> {
            index.createSchema(PostgresWorkflowIndexTableFactory.INSTANCE, null)
                 .orTimeout(10, TimeUnit.SECONDS).join();
            return "second call succeeded";
        });
    }

    @Test
    void extraNullableColumnWrittenByANewerNode() throws SQLException {
        sql("ALTER TABLE WorkflowIndexEntry ADD COLUMN state VARCHAR(32)",
            "INSERT INTO WorkflowIndexEntry (workflowModule, workflowId, segmentKey, wakesAt, state) VALUES ('orders', "
                    + "'order-new', " + SegmentKeyRange.keyOf("order-new") + ", NULL, 'PAUSED')");
        report("extra nullable column, old node loads", () -> "running=" + root().runningWorkflowIds());
        report("extra nullable column, old node stores", () -> {
            store(new WorkflowStarted("order-old"));
            return "running=" + root().runningWorkflowIds();
        });
    }

    @Test
    void extraNotNullColumnWrittenByANewerNode() throws SQLException {
        sql("ALTER TABLE WorkflowIndexEntry ADD COLUMN state VARCHAR(32) NOT NULL");
        report("extra NOT NULL column, old node stores", () -> {
            store(new WorkflowStarted("order-old"));
            return "running=" + root().runningWorkflowIds();
        });
    }

    @Test
    void wakesAtInAnotherFormat() throws SQLException {
        store(new WorkflowStarted("order-1"), new WakesAtSet("order-1", Instant.parse("2026-12-24T18:00:00Z")));
        sql("UPDATE WorkflowIndexEntry SET wakesAt = '1798135200000' WHERE workflowId = 'order-1'");
        report("wakesAt as epoch millis, old node loads", () -> "wakesAt=" + root().wakesAt());
    }

    @Test
    void segmentKeyOfAnotherFunction() throws SQLException {
        long otherKey = Integer.toUnsignedLong("order-1".hashCode());
        sql("INSERT INTO WorkflowIndexEntry (workflowModule, workflowId, segmentKey, wakesAt) VALUES ('orders', "
                    + "'order-1', " + otherKey + ", NULL)");
        Segment[] halves = Segment.ROOT_SEGMENT.split();
        Segment owner = halves[0].matches("order-1") ? halves[0] : halves[1];
        report("segment key of another function, owner " + owner + " loads",
               () -> "running=" + load(owner).runningWorkflowIds() + " (keyOf=" + SegmentKeyRange.keyOf("order-1")
                       + ", stored=" + otherKey + ")");
    }

    private void store(io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange... changes) {
        index.store("orders", new WorkflowIndexChanges(List.of(changes)), null).orTimeout(10, TimeUnit.SECONDS).join();
    }

    private WorkflowIndexRows root() {
        return load(Segment.ROOT_SEGMENT);
    }

    private WorkflowIndexRows load(Segment segment) {
        return index.load("orders", segment, null).orTimeout(10, TimeUnit.SECONDS).join().orElseThrow();
    }

    private void sql(String... statements) throws SQLException {
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            for (String each : statements) {
                statement.execute(each);
            }
        }
    }

    private static void report(String name, java.util.concurrent.Callable<String> action) {
        String outcome;
        try {
            outcome = "OK    " + action.call();
        } catch (Throwable e) {
            Throwable root = e;
            while (root.getCause() != null) {
                root = root.getCause();
            }
            outcome = "FAILS " + e.getClass().getSimpleName() + " <- " + root.getClass().getSimpleName() + ": "
                    + root.getMessage().lines().findFirst().orElse("");
        }
        System.out.println("PROBE-SHAPE | " + name + " | " + outcome);
    }
}
