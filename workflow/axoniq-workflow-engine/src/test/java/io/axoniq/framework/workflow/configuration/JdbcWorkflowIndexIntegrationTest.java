/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.index.jdbc.GenericWorkflowIndexTableFactory;
import io.axoniq.framework.workflow.index.jdbc.JdbcWorkflowIndex;
import io.axoniq.framework.workflow.index.jdbc.JdbcWorkflowIndexConfiguration;
import io.axoniq.framework.workflow.index.jdbc.WorkflowIndexTableFactory;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import org.axonframework.common.jdbc.ConnectionExecutor;
import org.axonframework.conversion.CachingSupplier;
import org.axonframework.conversion.Converter;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.GenericTokenTableFactory;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStoreConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.TokenTableFactory;
import org.hsqldb.jdbc.JDBCDataSource;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import javax.sql.DataSource;

/**
 * Runs the {@link WorkflowIndexIntegrationTestSuite} for a {@link JdbcWorkflowIndex} and a {@link JdbcTokenStore}, on
 * an in-memory HSQLDB database.
 *
 * @author Stefan Dragisic
 */
class JdbcWorkflowIndexIntegrationTest extends WorkflowIndexIntegrationTestSuite {

    private DataSource dataSource;
    private JdbcTransactionalExecutorProvider transactions;

    /**
     * Builds the {@link DataSource} of the database under test, once before every test.
     *
     * @return the data source of the database under test
     */
    DataSource buildDataSource() {
        var hsqldb = new JDBCDataSource();
        // A database of its own for every test. Multi-version concurrency lets the segments write at the same time.
        hsqldb.setUrl("jdbc:hsqldb:mem:" + UUID.randomUUID() + ";hsqldb.tx=mvcc");
        hsqldb.setUser("sa");
        hsqldb.setPassword("");
        return hsqldb;
    }

    /**
     * Returns the factory of the token table for the database under test.
     *
     * @return the factory of the token table
     */
    TokenTableFactory tokenTableFactory() {
        return GenericTokenTableFactory.INSTANCE;
    }

    /**
     * Returns the factory of the index tables for the database under test.
     *
     * @return the factory of the index tables
     */
    WorkflowIndexTableFactory workflowIndexTableFactory() {
        return GenericWorkflowIndexTableFactory.INSTANCE;
    }

    @Override
    void setUpStorage() {
        dataSource = buildDataSource();
        transactions = new JdbcTransactionalExecutorProvider(dataSource);
        var tokenStore = JdbcTokenStoreConfiguration.DEFAULT;
        var index = JdbcWorkflowIndexConfiguration.DEFAULT;
        // A database that outlives a test still holds the tables of that test.
        try (var connection = dataSource.getConnection(); var statement = connection.createStatement()) {
            for (String table : List.of(tokenStore.schema().tokenTable(),
                                        index.schema().workflowTable(),
                                        index.schema().waitTable(),
                                        index.schema().initializationTable())) {
                statement.executeUpdate("DROP TABLE IF EXISTS " + table);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Could not drop the tables of an earlier test.", e);
        }
        var converter = new JacksonConverter();
        new JdbcTokenStore(transactions, converter, tokenStore).createSchema(tokenTableFactory());
        new JdbcWorkflowIndex(transactions, converter, index).createSchema(workflowIndexTableFactory(), null)
                                                             .orTimeout(10, TimeUnit.SECONDS)
                                                             .join();
    }

    @Override
    WorkflowIndex buildWorkflowIndex(Converter converter) {
        return new JdbcWorkflowIndex(transactions, converter, JdbcWorkflowIndexConfiguration.DEFAULT);
    }

    @Override
    TokenStore buildTokenStore(Converter converter) {
        return new JdbcTokenStore(transactions, converter, JdbcTokenStoreConfiguration.DEFAULT);
    }

    @Override
    void giveEveryClaimToAnotherNode(String processorName) {
        var schema = JdbcTokenStoreConfiguration.DEFAULT.schema();
        try (var connection = dataSource.getConnection();
             var statement = connection.prepareStatement(
                     "UPDATE " + schema.tokenTable() + " SET " + schema.ownerColumn() + " = ? WHERE "
                             + schema.processorNameColumn() + " = ?"
             )) {
            statement.setString(1, "another-node");
            statement.setString(2, processorName);
            statement.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException("Could not give the claims to another node.", e);
        }
    }

    /**
     * Opens a connection before the handlers of a unit of work run and hands it to the
     * {@link JdbcTransactionalExecutorProvider}, the way the transaction manager of an application does. The
     * connection commits with the unit of work and rolls back when the unit of work fails.
     */
    @Override
    UnitOfWorkFactory buildUnitOfWorkFactory(UnitOfWorkFactory delegate) {
        return (identifier, customization) -> {
            var unitOfWork = delegate.create(identifier, customization);
            unitOfWork.runOnPreInvocation(context -> {
                var connection = beginTransaction();
                var concluded = new AtomicBoolean(false);
                context.putResource(JdbcTransactionalExecutorProvider.SUPPLIER_KEY,
                                    CachingSupplier.of(() -> new ConnectionExecutor(() -> connection)));
                context.runOnCommit(committing -> {
                    if (concluded.compareAndSet(false, true)) {
                        end(connection, true);
                    }
                });
                context.onError((failing, phase, error) -> {
                    if (concluded.compareAndSet(false, true)) {
                        end(connection, false);
                    }
                });
            });
            return unitOfWork;
        };
    }

    private Connection beginTransaction() {
        try {
            var connection = dataSource.getConnection();
            connection.setAutoCommit(false);
            return connection;
        } catch (SQLException e) {
            throw new IllegalStateException("Could not begin a transaction.", e);
        }
    }

    private static void end(Connection connection, boolean commit) {
        try (connection) {
            if (commit) {
                connection.commit();
            } else {
                connection.rollback();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Could not end the transaction.", e);
        }
    }
}
