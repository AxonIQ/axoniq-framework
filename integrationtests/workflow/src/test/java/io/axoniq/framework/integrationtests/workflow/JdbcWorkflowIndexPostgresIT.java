/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.integrationtests.workflow;

import io.axoniq.framework.workflow.index.jdbc.PostgresWorkflowIndexTableFactory;
import io.axoniq.framework.workflow.index.jdbc.WorkflowIndexTableFactory;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.PostgresTokenTableFactory;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.TokenTableFactory;
import org.junit.jupiter.api.*;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;

/**
 * Runs the {@link JdbcWorkflowIndexIntegrationTest} on PostgreSQL.
 *
 * @author Stefan Dragisic
 */
class JdbcWorkflowIndexPostgresIT extends JdbcWorkflowIndexIntegrationTest {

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

    @Override
    DataSource buildDataSource() {
        var dataSource = new PGSimpleDataSource();
        dataSource.setUrl(postgres.getJdbcUrl());
        dataSource.setUser(postgres.getUsername());
        dataSource.setPassword(postgres.getPassword());
        return dataSource;
    }

    @Override
    TokenTableFactory tokenTableFactory() {
        return PostgresTokenTableFactory.INSTANCE;
    }

    @Override
    WorkflowIndexTableFactory workflowIndexTableFactory() {
        return PostgresWorkflowIndexTableFactory.INSTANCE;
    }
}
