/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.integrationtests.workflow;

import io.axoniq.framework.workflow.index.jpa.JpaWorkflowIndex;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.Persistence;
import org.axonframework.common.jpa.EntityManagerProvider;
import org.axonframework.conversion.Converter;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.transaction.jpa.EntityManagerTransactionManager;
import org.axonframework.messaging.core.unitofwork.transaction.jpa.JpaTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jpa.JpaTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jpa.JpaTokenStoreConfiguration;

import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;

/**
 * Runs the {@link WorkflowIndexIntegrationTestSuite} for a {@link JpaWorkflowIndex} and a {@link JpaTokenStore}, on an
 * in-memory HSQLDB database.
 *
 * @author Stefan Dragisic
 */
class JpaWorkflowIndexIntegrationTest extends WorkflowIndexIntegrationTestSuite {

    // A database of its own for every test. Multi-version concurrency lets the segments write at the same time.
    private final String url = "jdbc:hsqldb:mem:" + UUID.randomUUID() + ";hsqldb.tx=mvcc";
    private EntityManagerFactory entityManagerFactory;

    /**
     * Returns the JDBC settings of the database under test, as properties of the persistence unit.
     *
     * @return the driver, the url, the user and the password of the database
     */
    Map<String, Object> jdbcProperties() {
        return Map.of("jakarta.persistence.jdbc.driver", "org.hsqldb.jdbcDriver",
                      "jakarta.persistence.jdbc.url", url,
                      "jakarta.persistence.jdbc.user", "sa",
                      "jakarta.persistence.jdbc.password", "");
    }

    @Override
    void setUpStorage() {
        // The persistence unit drops and creates its tables, so every test starts with empty tables.
        entityManagerFactory = Persistence.createEntityManagerFactory("workflow-index", jdbcProperties());
    }

    @Override
    void tearDownStorage() {
        entityManagerFactory.close();
    }

    @Override
    WorkflowIndex buildWorkflowIndex(Converter converter) {
        return new JpaWorkflowIndex(new JpaTransactionalExecutorProvider(entityManagerFactory), converter);
    }

    @Override
    TokenStore buildTokenStore(Converter converter) {
        return new JpaTokenStore(new JpaTransactionalExecutorProvider(entityManagerFactory),
                                 converter,
                                 JpaTokenStoreConfiguration.DEFAULT);
    }

    @Override
    UnitOfWorkFactory buildUnitOfWorkFactory(UnitOfWorkFactory delegate) {
        return new TransactionalUnitOfWorkFactory(new EntityManagerTransactionManager(entityManagerPerThread()),
                                                  delegate);
    }

    @Override
    void giveEveryClaimToAnotherNode(String processorName) {
        inTransaction(entityManager -> entityManager
                .createQuery("update TokenEntry t set t.owner = :owner where t.processorName = :processorName")
                .setParameter("owner", "another-node")
                .setParameter("processorName", processorName)
                .executeUpdate());
    }

    private void inTransaction(Consumer<EntityManager> work) {
        try (var entityManager = entityManagerFactory.createEntityManager()) {
            entityManager.getTransaction().begin();
            work.accept(entityManager);
            entityManager.getTransaction().commit();
        }
    }

    /**
     * Provides one entity manager per thread, with an empty persistence context for every new transaction. The
     * {@link EntityManagerTransactionManager} begins and ends the transaction of a unit of work on it.
     */
    private EntityManagerProvider entityManagerPerThread() {
        ThreadLocal<EntityManager> entityManagers = ThreadLocal.withInitial(entityManagerFactory::createEntityManager);
        return () -> {
            var entityManager = entityManagers.get();
            if (!entityManager.getTransaction().isActive()) {
                entityManager.clear();
            }
            return entityManager;
        };
    }
}
