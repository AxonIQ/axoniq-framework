/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.index.jdbc;

import io.axoniq.framework.workflow.runtime.execution.SegmentKeyRange;
import io.axoniq.framework.workflow.runtime.execution.WaitAssociation;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange.WaitClosed;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange.WaitOpened;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange.WorkflowEnded;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange.WorkflowHibernated;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange.WorkflowStarted;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange.WorkflowWoke;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexRows;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexUtils;
import org.axonframework.common.IdentifierFactory;
import org.axonframework.common.TypeReference;
import org.axonframework.common.jdbc.JdbcException;
import org.axonframework.common.tx.TransactionalExecutor;
import org.axonframework.conversion.Converter;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.jspecify.annotations.Nullable;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static java.util.Objects.requireNonNull;

/**
 * JDBC implementation of {@link WorkflowIndex}, on the tables of a {@link WorkflowIndexSchema}. With the default
 * schema, it writes the same tables as the {@link io.axoniq.framework.workflow.index.jpa.JpaWorkflowIndex}. Give it the
 * {@link TransactionalExecutorProvider} of the token store, such as a
 * {@link org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider} on the
 * {@code DataSource} of a {@code JdbcTokenStore}, so the rows and the token commit together.
 * <p>
 * Create the tables with {@link #createSchema(WorkflowIndexTableFactory, ProcessingContext)}, or with a tool of your
 * own. Example usage:
 * <pre>{@code
 * WorkflowConfigurer.create().registerWorkflowIndex(config -> new JdbcWorkflowIndex(
 *         new JdbcTransactionalExecutorProvider(dataSource), config.getComponent(Converter.class),
 *         JdbcWorkflowIndexConfiguration.DEFAULT));
 * }</pre>
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
@SuppressWarnings({"SqlDialectInspection", "SqlNoDataSourceInspection", "SqlSourceToSinkFlow"})
public class JdbcWorkflowIndex implements WorkflowIndex {

    // Rows that one batch of an initialization inserts, so a large module is not held in one batch.
    private static final int BATCH_SIZE = 1000;
    private static final TypeReference<HashSet<String>> ASSOCIATIONS_TYPE_REF = new TypeReference<>() {
    };

    private final TransactionalExecutorProvider<Connection> transactionalExecutorProvider;
    private final Converter converter;
    private final WorkflowIndexSchema schema;

    /**
     * Creates a JDBC workflow index.
     *
     * @param transactionalExecutorProvider provides the {@link TransactionalExecutor} every statement runs through
     * @param converter                     converts the associations of a wait to and from the bytes of its row
     * @param configuration                 the configuration of this index
     */
    public JdbcWorkflowIndex(TransactionalExecutorProvider<Connection> transactionalExecutorProvider,
                             Converter converter,
                             JdbcWorkflowIndexConfiguration configuration) {
        this.transactionalExecutorProvider = requireNonNull(
                transactionalExecutorProvider, "The TransactionalExecutorProvider must not be null."
        );
        this.converter = requireNonNull(converter, "The Converter must not be null.");
        this.schema = requireNonNull(configuration, "The configuration must not be null.").schema();
    }

    /**
     * Creates the tables and indices of this index.
     *
     * @param tableFactory the factory of the statement that creates the tables and indices of the configured schema
     * @param context      the context to create them in, or {@code null} for a transaction of their own
     * @return a future completing once the tables and indices exist, or failing with a {@link JdbcException}
     */
    public CompletableFuture<Void> createSchema(WorkflowIndexTableFactory tableFactory,
                                                @Nullable ProcessingContext context) {
        return executor(context).accept(connection -> {
            try (Statement statement = tableFactory.createTableStatement(connection, schema)) {
                statement.executeBatch();
            } catch (SQLException e) {
                throw new JdbcException("Failed to create the tables or indices of the workflow index", e);
            }
        });
    }

    @Override
    public CompletableFuture<Optional<WorkflowIndexRows>> load(String module,
                                                               Segment segment,
                                                               @Nullable ProcessingContext context) {
        var range = SegmentKeyRange.of(segment);
        return executor(context).apply(connection -> {
            if (!isInitialized(connection, module)) {
                return Optional.<WorkflowIndexRows>empty();
            }
            var running = new HashSet<String>();
            var wakesAt = new HashMap<String, Instant>();
            try (var statement = prepare(connection,
                                         "SELECT " + schema.workflowIdColumn() + ", " + schema.wakesAtColumn()
                                                 + " FROM " + schema.workflowTable() + " WHERE "
                                                 + schema.workflowModuleColumn() + " = ? AND "
                                                 + schema.segmentKeyColumn() + " BETWEEN ? AND ?",
                                         module, range.lowestKey(), range.highestKey());
                 var result = statement.executeQuery()) {
                while (result.next()) {
                    var workflowId = result.getString(1);
                    running.add(workflowId);
                    var wakes = result.getString(2);
                    if (wakes != null) {
                        wakesAt.put(workflowId, Instant.parse(wakes));
                    }
                }
            }
            List<WaitAssociation> waits = new ArrayList<>();
            try (var statement = prepare(connection,
                                         "SELECT " + schema.workflowIdColumn() + ", " + schema.stepNameColumn() + ", "
                                                 + schema.eventNameColumn() + ", " + schema.associationsColumn()
                                                 + " FROM " + schema.waitTable() + " WHERE "
                                                 + schema.workflowModuleColumn() + " = ? AND "
                                                 + schema.segmentKeyColumn() + " BETWEEN ? AND ?",
                                         module, range.lowestKey(), range.highestKey());
                 var result = statement.executeQuery()) {
                while (result.next()) {
                    Set<String> associations = converter.convert(result.getBytes(4), ASSOCIATIONS_TYPE_REF.getType());
                    var eventName = result.getString(3);
                    waits.add(new WaitAssociation(result.getString(1),
                                                  result.getString(2),
                                                  eventName == null ? null : new QualifiedName(eventName),
                                                  associations == null ? Set.of() : associations));
                }
            }
            return Optional.of(new WorkflowIndexRows(running, wakesAt, waits));
        });
    }

    @Override
    public CompletableFuture<Void> store(String module,
                                         List<WorkflowIndexChange> changes,
                                         @Nullable ProcessingContext context) {
        return executor(context).accept(connection -> {
            for (WorkflowIndexChange change : changes) {
                doStore(connection, module, change);
            }
        });
    }

    private void doStore(Connection connection, String module, WorkflowIndexChange change) throws SQLException {
        switch (change) {
            case WorkflowStarted started -> {
                if (!hasWorkflow(connection, module, started.workflowId())) {
                    insertWorkflow(connection, module, started.workflowId(), null);
                }
            }
            case WorkflowEnded ended -> {
                update(connection,
                       "DELETE FROM " + schema.workflowTable() + " WHERE " + schema.workflowModuleColumn()
                               + " = ? AND " + schema.workflowIdColumn() + " = ?",
                       module, ended.workflowId());
                update(connection,
                       "DELETE FROM " + schema.waitTable() + " WHERE " + schema.workflowModuleColumn()
                               + " = ? AND " + schema.workflowIdColumn() + " = ?",
                       module, ended.workflowId());
            }
            case WaitOpened opened -> {
                var wait = opened.association();
                removeWait(connection, module, wait.workflowId(), wait.stepName());
                insertWait(connection, module, wait);
            }
            case WaitClosed closed -> removeWait(connection, module, closed.workflowId(), closed.stepName());
            case WorkflowHibernated set -> {
                // Added when missing: a workflow can hibernate before its start is stored.
                if (setWakesAt(connection, module, set.workflowId(), set.wakesAt().toString()) == 0) {
                    insertWorkflow(connection, module, set.workflowId(), set.wakesAt().toString());
                }
            }
            // Never added: a workflow that woke and ended must not return.
            case WorkflowWoke cleared -> setWakesAt(connection, module, cleared.workflowId(), null);
        }
    }

    @Override
    public CompletableFuture<Void> initialize(String module,
                                              Set<String> runningWorkflowIds,
                                              Collection<WaitAssociation> waits) {
        return executor(null).accept(connection -> {
            var storedWorkflows = new HashSet<String>();
            try (var statement = prepare(connection,
                                         "SELECT " + schema.workflowIdColumn() + " FROM " + schema.workflowTable()
                                                 + " WHERE " + schema.workflowModuleColumn() + " = ?",
                                         module);
                 var result = statement.executeQuery()) {
                while (result.next()) {
                    storedWorkflows.add(result.getString(1));
                }
            }
            insertAll(connection,
                      insertWorkflowSql(),
                      runningWorkflowIds.stream()
                                        .filter(workflowId -> !storedWorkflows.contains(workflowId))
                                        .map(workflowId -> workflowRow(module, workflowId, null))
                                        .iterator());
            var storedWaits = new HashSet<List<String>>();
            try (var statement = prepare(connection,
                                         "SELECT " + schema.workflowIdColumn() + ", " + schema.stepNameColumn()
                                                 + " FROM " + schema.waitTable() + " WHERE "
                                                 + schema.workflowModuleColumn() + " = ?",
                                         module);
                 var result = statement.executeQuery()) {
                while (result.next()) {
                    storedWaits.add(List.of(result.getString(1), result.getString(2)));
                }
            }
            insertAll(connection,
                      insertWaitSql(),
                      waits.stream()
                           .filter(wait -> runningWorkflowIds.contains(wait.workflowId()))
                           .filter(wait -> !storedWaits.contains(List.of(wait.workflowId(), wait.stepName())))
                           .map(wait -> waitRow(module, wait))
                           .iterator());
            if (!isInitialized(connection, module)) {
                update(connection,
                       "INSERT INTO " + schema.initializationTable() + " (" + schema.workflowModuleColumn()
                               + ") VALUES (?)",
                       module);
            }
        });
    }

    @Override
    public CompletableFuture<Void> start() {
        return WorkflowIndexUtils.checkTables(
                List.of(schema.workflowTable(), schema.waitTable(), schema.initializationTable()),
                table -> executor(null).accept(connection -> {
                    try (var statement = connection.prepareStatement("SELECT 1 FROM " + table + " WHERE 1 = 0");
                         var ignored = statement.executeQuery()) {
                        // Reading no row is enough: the statement fails when the table does not exist.
                    } catch (SQLException e) {
                        throw new JdbcException("Failed to read table " + table + " of the workflow index", e);
                    }
                })
        );
    }

    private boolean isInitialized(Connection connection, String module) throws SQLException {
        try (var statement = prepare(connection,
                                     "SELECT COUNT(*) FROM " + schema.initializationTable() + " WHERE "
                                             + schema.workflowModuleColumn() + " = ?",
                                     module);
             var result = statement.executeQuery()) {
            return result.next() && result.getLong(1) > 0;
        }
    }

    private boolean hasWorkflow(Connection connection, String module, String workflowId) throws SQLException {
        try (var statement = prepare(connection,
                                     "SELECT COUNT(*) FROM " + schema.workflowTable() + " WHERE "
                                             + schema.workflowModuleColumn() + " = ? AND "
                                             + schema.workflowIdColumn() + " = ?",
                                     module, workflowId);
             var result = statement.executeQuery()) {
            return result.next() && result.getLong(1) > 0;
        }
    }

    private void insertWorkflow(Connection connection,
                                String module,
                                String workflowId,
                                @Nullable String wakesAt) throws SQLException {
        update(connection, insertWorkflowSql(), workflowRow(module, workflowId, wakesAt));
    }

    private String insertWorkflowSql() {
        return "INSERT INTO " + schema.workflowTable() + " (" + schema.workflowModuleColumn() + ", "
                + schema.workflowIdColumn() + ", " + schema.segmentKeyColumn() + ", "
                + schema.wakesAtColumn() + ") VALUES (?, ?, ?, ?)";
    }

    private static @Nullable Object[] workflowRow(String module, String workflowId, @Nullable String wakesAt) {
        return new Object[]{module, workflowId, SegmentKeyRange.keyOf(workflowId), wakesAt};
    }

    private int setWakesAt(Connection connection,
                           String module,
                           String workflowId,
                           @Nullable String wakesAt) throws SQLException {
        return update(connection,
                      "UPDATE " + schema.workflowTable() + " SET " + schema.wakesAtColumn() + " = ? WHERE "
                              + schema.workflowModuleColumn() + " = ? AND " + schema.workflowIdColumn() + " = ?",
                      wakesAt, module, workflowId);
    }

    private void insertWait(Connection connection, String module, WaitAssociation wait) throws SQLException {
        update(connection, insertWaitSql(), waitRow(module, wait));
    }

    private String insertWaitSql() {
        return "INSERT INTO " + schema.waitTable() + " (" + schema.waitIdColumn() + ", "
                + schema.workflowModuleColumn() + ", " + schema.workflowIdColumn() + ", "
                + schema.stepNameColumn() + ", " + schema.segmentKeyColumn() + ", "
                + schema.eventNameColumn() + ", " + schema.associationsColumn()
                + ") VALUES (?, ?, ?, ?, ?, ?, ?)";
    }

    private @Nullable Object[] waitRow(String module, WaitAssociation wait) {
        var eventName = wait.eventName();
        return new Object[]{
                IdentifierFactory.getInstance().generateIdentifier(),
                module,
                wait.workflowId(),
                wait.stepName(),
                SegmentKeyRange.keyOf(wait.workflowId()),
                eventName == null ? null : eventName.name(),
                requireNonNull(converter.convert(new HashSet<>(wait.associations()), byte[].class),
                               "The associations must convert to bytes.")
        };
    }

    private void removeWait(Connection connection,
                            String module,
                            String workflowId,
                            String stepName) throws SQLException {
        update(connection,
               "DELETE FROM " + schema.waitTable() + " WHERE " + schema.workflowModuleColumn() + " = ? AND "
                       + schema.workflowIdColumn() + " = ? AND " + schema.stepNameColumn() + " = ?",
               module, workflowId, stepName);
    }

    private static int update(Connection connection, String sql, @Nullable Object... parameters) throws SQLException {
        try (var statement = prepare(connection, sql, parameters)) {
            return statement.executeUpdate();
        }
    }

    /**
     * Inserts the given rows with the given statement, in batches of {@link #BATCH_SIZE} rows.
     */
    private static void insertAll(Connection connection, String sql, Iterator<@Nullable Object[]> rows)
            throws SQLException {
        try (var statement = connection.prepareStatement(sql)) {
            int inBatch = 0;
            while (rows.hasNext()) {
                bind(statement, rows.next());
                statement.addBatch();
                if (++inBatch == BATCH_SIZE) {
                    statement.executeBatch();
                    inBatch = 0;
                }
            }
            if (inBatch > 0) {
                statement.executeBatch();
            }
        }
    }

    private static PreparedStatement prepare(Connection connection,
                                             String sql,
                                             @Nullable Object... parameters) throws SQLException {
        var statement = connection.prepareStatement(sql);
        try {
            bind(statement, parameters);
            return statement;
        } catch (SQLException e) {
            statement.close();
            throw e;
        }
    }

    private static void bind(PreparedStatement statement, @Nullable Object... parameters) throws SQLException {
        for (int i = 0; i < parameters.length; i++) {
            switch (parameters[i]) {
                case null -> statement.setNull(i + 1, Types.VARCHAR);
                case Long value -> statement.setLong(i + 1, value);
                case byte[] value -> statement.setBytes(i + 1, value);
                case Object value -> statement.setString(i + 1, value.toString());
            }
        }
    }

    private TransactionalExecutor<Connection> executor(@Nullable ProcessingContext context) {
        return transactionalExecutorProvider.getTransactionalExecutor(context);
    }
}
