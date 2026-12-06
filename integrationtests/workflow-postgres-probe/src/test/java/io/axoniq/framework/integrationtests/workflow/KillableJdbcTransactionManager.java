/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.integrationtests.workflow;

import org.axonframework.common.jdbc.ConnectionExecutor;
import org.axonframework.messaging.core.Context;
import org.axonframework.messaging.core.unitofwork.ProcessingLifecycle;
import org.axonframework.messaging.core.unitofwork.transaction.Transaction;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import javax.sql.DataSource;

/**
 * Review probe helper for PR 799, not for merge: a JDBC transaction per unit of work, bound the way
 * {@code SpringTransactionManager} binds a {@code ConnectionProvider} (one cached {@link ConnectionExecutor} per unit of
 * work). It records the PostgreSQL backend of each transaction, read before the transaction starts so no statement
 * opens it, so a probe can terminate that backend with {@code pg_terminate_backend} before the real commit runs.
 * Every commit's outcome is recorded.
 *
 * @author Mateusz Nowak
 */
final class KillableJdbcTransactionManager implements TransactionManager {

    /** The PostgreSQL backend process of the unit of work's transaction. */
    static final Context.ResourceKey<Integer> BACKEND_PID = Context.ResourceKey.withLabel("probe-backend-pid");

    /** The connection of the unit of work's transaction. */
    static final Context.ResourceKey<Connection> TX_CONNECTION = Context.ResourceKey.withLabel("probe-tx-connection");

    /** The statements run on the unit of work's transaction, through its bound connection executor. */
    static final Context.ResourceKey<List<String>> STATEMENTS = Context.ResourceKey.withLabel("probe-statements");

    private final DataSource dataSource;
    final List<String> commits = Collections.synchronizedList(new ArrayList<>());

    KillableJdbcTransactionManager(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    @Override
    public void attachToProcessingLifecycle(ProcessingLifecycle processingLifecycle) {
        processingLifecycle.runOnPreInvocation(pc -> {
            var connection = begin();
            var pid = pid(connection);
            pc.putResource(BACKEND_PID, pid);
            pc.putResource(TX_CONNECTION, connection);
            var statements = Collections.synchronizedList(new ArrayList<String>());
            pc.putResource(STATEMENTS, statements);
            var executor = new ConnectionExecutor(() -> shared(connection, statements));
            pc.putResource(JdbcTransactionalExecutorProvider.SUPPLIER_KEY, () -> executor);
            pc.runOnCommit(p -> commit(connection, pid));
            pc.onError((p, phase, e) -> rollback(connection));
        });
    }

    @Override
    public Transaction startTransaction() {
        var connection = begin();
        var pid = pid(connection);
        return new Transaction() {
            @Override
            public void commit() {
                KillableJdbcTransactionManager.this.commit(connection, pid);
            }

            @Override
            public void rollback() {
                KillableJdbcTransactionManager.this.rollback(connection);
            }
        };
    }

    /**
     * Takes a connection and reads its backend before turning auto-commit off, so the transaction is still idle.
     */
    private Connection begin() {
        try {
            var connection = dataSource.getConnection();
            connection.setAutoCommit(true);
            return connection;
        } catch (SQLException e) {
            throw new IllegalStateException("Could not start a JDBC transaction", e);
        }
    }

    private static int pid(Connection connection) {
        try (var statement = connection.createStatement();
             var result = statement.executeQuery("SELECT pg_backend_pid()")) {
            result.next();
            var pid = result.getInt(1);
            connection.setAutoCommit(false);
            return pid;
        } catch (SQLException e) {
            throw new IllegalStateException("Could not read the backend", e);
        }
    }

    private void commit(Connection connection, int pid) {
        try (connection) {
            connection.commit();
            commits.add("pid " + pid + " committed");
        } catch (SQLException e) {
            commits.add("pid " + pid + " commit FAILED: " + e.getMessage());
            throw new IllegalStateException("Could not commit", e);
        }
    }

    private void rollback(Connection connection) {
        try (connection) {
            connection.rollback();
        } catch (SQLException e) {
            throw new IllegalStateException("Could not roll back", e);
        }
    }

    private static Connection shared(Connection connection, List<String> statements) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("close")) {
                        return null;
                    }
                    if (method.getName().startsWith("prepare") || method.getName().equals("createStatement")) {
                        statements.add(args != null && args.length > 0 ? String.valueOf(args[0]).replaceAll("\\s+", " ")
                                .substring(0, Math.min(60, String.valueOf(args[0]).replaceAll("\\s+", " ").length()))
                                : method.getName());
                    }
                    try {
                        return method.invoke(connection, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                }
        );
    }
}
