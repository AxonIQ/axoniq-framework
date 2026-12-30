/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.index.jpa;

import io.axoniq.framework.workflow.index.util.WorkflowIndexUtils;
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
import jakarta.persistence.EntityManager;
import org.axonframework.common.TypeReference;
import org.axonframework.common.tx.TransactionalExecutor;
import org.axonframework.conversion.Converter;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.jspecify.annotations.Nullable;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;

import static java.util.Objects.requireNonNull;

/**
 * JPA implementation of {@link WorkflowIndex}, on the entities {@link WorkflowIndexEntry} and
 * {@link WorkflowIndexWaitEntry}. Give it the {@link TransactionalExecutorProvider} of the token store, so the rows
 * and the token commit together.
 * <p>
 * Example usage:
 * <pre>{@code
 * WorkflowConfigurer.create().registerWorkflowIndex(config -> new JpaWorkflowIndex(
 *         new JpaTransactionalExecutorProvider(entityManagerFactory), config.getComponent(Converter.class)));
 * }</pre>
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
public class JpaWorkflowIndex implements WorkflowIndex {

    private static final TypeReference<HashSet<String>> ASSOCIATIONS_TYPE_REF = new TypeReference<>() {
    };
    private static final String MODULE_PARAM = "workflowModule";
    private static final String WORKFLOW_ID_PARAM = "workflowId";
    private static final String STEP_NAME_PARAM = "stepName";
    // Each query of a store checks every entity added before it, so a large store flushes and detaches them in batches.
    private static final int BATCH_SIZE = 50;

    private final TransactionalExecutorProvider<EntityManager> transactionalExecutorProvider;
    private final Converter converter;

    /**
     * Creates a JPA workflow index.
     *
     * @param transactionalExecutorProvider provides the {@link TransactionalExecutor} every statement runs through
     * @param converter                     converts the associations of a wait to and from the bytes of its row
     */
    public JpaWorkflowIndex(TransactionalExecutorProvider<EntityManager> transactionalExecutorProvider,
                            Converter converter) {
        this.transactionalExecutorProvider = requireNonNull(
                transactionalExecutorProvider, "The TransactionalExecutorProvider must not be null."
        );
        this.converter = requireNonNull(converter, "The Converter must not be null.");
    }

    @Override
    public CompletableFuture<Optional<WorkflowIndexRows>> load(String module,
                                                               Segment segment,
                                                               @Nullable ProcessingContext context) {
        var range = SegmentKeyRange.of(segment);
        return executor(context).apply(entityManager -> {
            if (!isInitialized(entityManager, module)) {
                return Optional.<WorkflowIndexRows>empty();
            }
            // Selects columns: no entity may stay in the persistence context shared with the token store.
            var running = new HashSet<String>();
            var wakesAt = new HashMap<String, Instant>();
            entityManager.createQuery(
                                 "select e.workflowId, e.wakesAt from WorkflowIndexEntry e "
                                         + "where e.workflowModule = :workflowModule "
                                         + "and e.segmentKey between :from and :to",
                                 Object[].class
                         )
                         .setParameter(MODULE_PARAM, module)
                         .setParameter("from", range.lowestKey())
                         .setParameter("to", range.highestKey())
                         .getResultList()
                         .forEach(row -> addRunning((String) row[0], (String) row[1], running, wakesAt));
            List<WaitAssociation> waits = new ArrayList<>();
            entityManager.createQuery(
                                 "select e.workflowId, e.stepName, e.eventName, e.associations "
                                         + "from WorkflowIndexWaitEntry e "
                                         + "where e.workflowModule = :workflowModule "
                                         + "and e.segmentKey between :from and :to",
                                 Object[].class
                         )
                         .setParameter(MODULE_PARAM, module)
                         .setParameter("from", range.lowestKey())
                         .setParameter("to", range.highestKey())
                         .getResultList()
                         .forEach(row -> waits.add(
                                 waitOf((String) row[0], (String) row[1], (String) row[2], (byte[]) row[3])
                         ));
            return Optional.of(new WorkflowIndexRows(running, wakesAt, waits));
        });
    }

    @Override
    public CompletableFuture<Void> store(String module,
                                         List<WorkflowIndexChange> changes,
                                         @Nullable ProcessingContext context) {
        return executor(context).accept(entityManager -> {
            // No entity may stay in the persistence context this store shares with the token store.
            List<Object> added = new ArrayList<>();
            for (WorkflowIndexChange change : changes) {
                doStore(entityManager, module, change, added);
                if (added.size() >= BATCH_SIZE) {
                    flushAndDetach(entityManager, added);
                }
            }
            flushAndDetach(entityManager, added);
        });
    }

    private void doStore(EntityManager entityManager, String module, WorkflowIndexChange change, List<Object> added) {
        switch (change) {
            case WorkflowStarted started -> {
                if (!hasWorkflow(entityManager, module, started.workflowId())) {
                    add(entityManager, added, new WorkflowIndexEntry(
                            module, started.workflowId(), SegmentKeyRange.keyOf(started.workflowId()), null
                    ));
                }
            }
            case WorkflowEnded ended -> {
                entityManager.createQuery("delete from WorkflowIndexEntry e "
                                                  + "where e.workflowModule = :workflowModule "
                                                  + "and e.workflowId = :workflowId")
                             .setParameter(MODULE_PARAM, module)
                             .setParameter(WORKFLOW_ID_PARAM, ended.workflowId())
                             .executeUpdate();
                entityManager.createQuery("delete from WorkflowIndexWaitEntry e "
                                                  + "where e.workflowModule = :workflowModule "
                                                  + "and e.workflowId = :workflowId")
                             .setParameter(MODULE_PARAM, module)
                             .setParameter(WORKFLOW_ID_PARAM, ended.workflowId())
                             .executeUpdate();
            }
            case WaitOpened opened -> {
                var wait = opened.association();
                removeWait(entityManager, module, wait.workflowId(), wait.stepName());
                add(entityManager, added, waitEntry(module, wait));
            }
            case WaitClosed closed -> removeWait(entityManager, module, closed.workflowId(), closed.stepName());
            case WorkflowHibernated set -> {
                // Added when missing: a workflow can hibernate before its start is stored.
                if (setWakesAt(entityManager, module, set.workflowId(), set.wakesAt().toString()) == 0) {
                    add(entityManager, added, new WorkflowIndexEntry(
                            module, set.workflowId(), SegmentKeyRange.keyOf(set.workflowId()), set.wakesAt().toString()
                    ));
                }
            }
            // Never added: a workflow that woke and ended must not return.
            case WorkflowWoke cleared -> setWakesAt(entityManager, module, cleared.workflowId(), null);
        }
    }

    @Override
    public CompletableFuture<Void> initialize(String module,
                                              Set<String> runningWorkflowIds,
                                              Collection<WaitAssociation> waits) {
        return executor(null).accept(entityManager -> {
            List<Object> added = new ArrayList<>();
            var storedWorkflows = new HashSet<>(
                    entityManager.createQuery("select e.workflowId from WorkflowIndexEntry e "
                                                      + "where e.workflowModule = :workflowModule", String.class)
                                 .setParameter(MODULE_PARAM, module)
                                 .getResultList()
            );
            runningWorkflowIds.stream()
                              .filter(workflowId -> !storedWorkflows.contains(workflowId))
                              .forEach(workflowId -> add(entityManager, added, new WorkflowIndexEntry(
                                      module, workflowId, SegmentKeyRange.keyOf(workflowId), null
                              )));
            var storedWaits = new HashSet<List<String>>();
            entityManager.createQuery("select e.workflowId, e.stepName from WorkflowIndexWaitEntry e "
                                              + "where e.workflowModule = :workflowModule", Object[].class)
                         .setParameter(MODULE_PARAM, module)
                         .getResultList()
                         .forEach(row -> storedWaits.add(List.of((String) row[0], (String) row[1])));
            waits.stream()
                 .filter(wait -> runningWorkflowIds.contains(wait.workflowId()))
                 .filter(wait -> !storedWaits.contains(List.of(wait.workflowId(), wait.stepName())))
                 .forEach(wait -> add(entityManager, added, waitEntry(module, wait)));
            if (!isInitialized(entityManager, module)) {
                add(entityManager, added, new WorkflowIndexEntry(WorkflowIndexUtils.CONFIG_MODULE, module, 0, null));
            }
            flushAndDetach(entityManager, added);
        });
    }

    private static boolean isInitialized(EntityManager entityManager, String module) {
        return hasWorkflow(entityManager, WorkflowIndexUtils.CONFIG_MODULE, module);
    }

    @Override
    public CompletableFuture<Void> start() {
        return WorkflowIndexUtils.checkTables(
                List.of("WorkflowIndexEntry", "WorkflowIndexWaitEntry"),
                entity -> executor(null).accept(
                        entityManager -> entityManager.createQuery("select e from " + entity + " e")
                                                      .setMaxResults(1)
                                                      .getResultList()
                )
        );
    }

    private static void add(EntityManager entityManager, List<Object> added, Object entry) {
        entityManager.persist(entry);
        added.add(entry);
    }

    private static void flushAndDetach(EntityManager entityManager, List<Object> added) {
        entityManager.flush();
        added.forEach(entityManager::detach);
        added.clear();
    }

    private static void addRunning(String workflowId,
                                   @Nullable String wakesAtValue,
                                   Set<String> running,
                                   Map<String, Instant> wakesAt) {
        running.add(workflowId);
        if (wakesAtValue != null) {
            wakesAt.put(workflowId, Instant.parse(wakesAtValue));
        }
    }

    private WorkflowIndexWaitEntry waitEntry(String module, WaitAssociation wait) {
        var eventName = wait.eventName();
        return new WorkflowIndexWaitEntry(
                module,
                wait.workflowId(),
                wait.stepName(),
                SegmentKeyRange.keyOf(wait.workflowId()),
                eventName == null ? null : eventName.name(),
                requireNonNull(converter.convert(new HashSet<>(wait.associations()), byte[].class),
                               "The associations must convert to bytes.")
        );
    }

    private static boolean hasWorkflow(EntityManager entityManager, String module, String workflowId) {
        return entityManager.createQuery("select count(e) from WorkflowIndexEntry e "
                                                 + "where e.workflowModule = :workflowModule "
                                                 + "and e.workflowId = :workflowId", Long.class)
                            .setParameter(MODULE_PARAM, module)
                            .setParameter(WORKFLOW_ID_PARAM, workflowId)
                            .getSingleResult() > 0;
    }

    private static int setWakesAt(EntityManager entityManager,
                                  String module,
                                  String workflowId,
                                  @Nullable String wakesAt) {
        return entityManager.createQuery("update WorkflowIndexEntry e set e.wakesAt = :wakesAt "
                                                 + "where e.workflowModule = :workflowModule "
                                                 + "and e.workflowId = :workflowId")
                            .setParameter("wakesAt", wakesAt)
                            .setParameter(MODULE_PARAM, module)
                            .setParameter(WORKFLOW_ID_PARAM, workflowId)
                            .executeUpdate();
    }

    private static void removeWait(EntityManager entityManager, String module, String workflowId, String stepName) {
        entityManager.createQuery("delete from WorkflowIndexWaitEntry e "
                                          + "where e.workflowModule = :workflowModule "
                                          + "and e.workflowId = :workflowId "
                                          + "and e.stepName = :stepName")
                     .setParameter(MODULE_PARAM, module)
                     .setParameter(WORKFLOW_ID_PARAM, workflowId)
                     .setParameter(STEP_NAME_PARAM, stepName)
                     .executeUpdate();
    }

    private WaitAssociation waitOf(String workflowId,
                                   String stepName,
                                   @Nullable String eventName,
                                   byte[] storedAssociations) {
        Set<String> associations = converter.convert(storedAssociations, ASSOCIATIONS_TYPE_REF.getType());
        return new WaitAssociation(workflowId,
                                   stepName,
                                   eventName == null ? null : new QualifiedName(eventName),
                                   associations == null ? Set.of() : associations);
    }

    private TransactionalExecutor<EntityManager> executor(@Nullable ProcessingContext context) {
        return transactionalExecutorProvider.getTransactionalExecutor(context);
    }
}
