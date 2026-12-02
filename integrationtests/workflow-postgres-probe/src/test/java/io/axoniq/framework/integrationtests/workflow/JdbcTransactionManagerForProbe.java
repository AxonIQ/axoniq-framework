/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.integrationtests.workflow;

import org.axonframework.common.jdbc.ConnectionExecutor;
import org.axonframework.messaging.core.unitofwork.ProcessingLifecycle;
import org.axonframework.messaging.core.unitofwork.transaction.Transaction;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import javax.sql.DataSource;

/**
 * Review probe helper for PR 799: binds one JDBC connection to each unit of work, the way
 * {@code SpringTransactionManager} does for a {@code ConnectionProvider}, so a JDBC token store runs in the processor's
 * transaction without Spring.
 *
 * @author Mateusz Nowak
 */
final class JdbcTransactionManagerForProbe implements TransactionManager {

    private final DataSource dataSource;

    JdbcTransactionManagerForProbe(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    public void attachToProcessingLifecycle(ProcessingLifecycle processingLifecycle) {
        processingLifecycle.runOnPreInvocation(pc -> {
            var transaction = (JdbcTransaction) startTransaction();
            pc.putResource(JdbcTransactionalExecutorProvider.SUPPLIER_KEY,
                           () -> new ConnectionExecutor(transaction::shared));
            pc.runOnCommit(p -> transaction.commit());
            pc.onError((p, phase, e) -> transaction.rollback());
        });
    }

    @Override
    public Transaction startTransaction() {
        try {
            var connection = dataSource.getConnection();
            connection.setAutoCommit(false);
            return new JdbcTransaction(connection);
        } catch (SQLException e) {
            throw new IllegalStateException("Could not start a JDBC transaction", e);
        }
    }

    private record JdbcTransaction(Connection connection) implements Transaction {

        private Connection shared() {
            return (Connection) Proxy.newProxyInstance(
                    Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                    (proxy, method, args) -> {
                        if (method.getName().equals("close")) {
                            return null;
                        }
                        try {
                            return method.invoke(connection, args);
                        } catch (InvocationTargetException e) {
                            throw e.getCause();
                        }
                    }
            );
        }

        @Override
        public void commit() {
            try (connection) {
                connection.commit();
            } catch (SQLException e) {
                throw new IllegalStateException("Could not commit", e);
            }
        }

        @Override
        public void rollback() {
            try (connection) {
                connection.rollback();
            } catch (SQLException e) {
                throw new IllegalStateException("Could not roll back", e);
            }
        }
    }
}
