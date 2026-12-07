/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.index.jpa.JpaWorkflowIndex;
import io.axoniq.framework.workflow.index.jpa.JpaWorkflowIndexConfiguration;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.Persistence;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.common.jpa.EntityManagerProvider;
import org.axonframework.conversion.GeneralConverter;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.transaction.jpa.EntityManagerTransactionManager;
import org.axonframework.messaging.core.unitofwork.transaction.jpa.JpaTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jpa.JpaTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jpa.JpaTokenStoreConfiguration;

import java.util.Map;
import java.util.UUID;

/**
 * The JPA wiring of {@code JpaWorkflowIndexProcessorTransactionTestSuite} for the PR 817 probes: a {@link JpaTokenStore}
 * and a {@link JpaWorkflowIndex} in one HSQLDB database, joined by the transaction of each unit of work of the workflow
 * processor.
 */
final class Probe817Jpa {

    private final EntityManagerFactory entityManagerFactory = Persistence.createEntityManagerFactory(
            "workflow-index",
            Map.of("jakarta.persistence.jdbc.driver", "org.hsqldb.jdbcDriver",
                   "jakarta.persistence.jdbc.url", "jdbc:hsqldb:mem:" + UUID.randomUUID() + ";hsqldb.tx=mvcc",
                   "jakarta.persistence.jdbc.user", "sa",
                   "jakarta.persistence.jdbc.password", "")
    );
    private final JpaTransactionalExecutorProvider transactions =
            new JpaTransactionalExecutorProvider(entityManagerFactory);
    // Set by a probe that lets a node die: see freezable.
    java.util.concurrent.atomic.AtomicBoolean frozen = new java.util.concurrent.atomic.AtomicBoolean();
    // Reads and writes rows in transactions of its own.
    final JpaWorkflowIndex index = new JpaWorkflowIndex(transactions,
                                                        new JacksonConverter(),
                                                        JpaWorkflowIndexConfiguration.DEFAULT);

    void configure(WorkflowConfigurer configurer) {
        configurer.registerWorkflowIndex(cfg -> freezable(new JpaWorkflowIndex(
                transactions, cfg.getComponent(GeneralConverter.class), JpaWorkflowIndexConfiguration.DEFAULT
        )));
    }

    /**
     * Stores no rows while {@link #frozen} is set, the way a node behaves that dies before its next commit.
     */
    private WorkflowIndex freezable(WorkflowIndex delegate) {
        return (WorkflowIndex) java.lang.reflect.Proxy.newProxyInstance(
                WorkflowIndex.class.getClassLoader(), new Class<?>[]{WorkflowIndex.class}, (proxy, method, args) -> {
                    if (frozen.get() && method.getName().equals("store")) {
                        return java.util.concurrent.CompletableFuture.failedFuture(
                                new IllegalStateException("The probe froze the workflow index.")
                        );
                    }
                    try {
                        return method.invoke(delegate, args);
                    } catch (java.lang.reflect.InvocationTargetException e) {
                        throw e.getCause();
                    }
                }
        );
    }

    TokenStore tokenStore(Configuration configuration) {
        return new JpaTokenStore(transactions,
                                 configuration.getComponent(GeneralConverter.class),
                                 JpaTokenStoreConfiguration.DEFAULT);
    }

    PooledStreamingEventProcessorConfiguration processor(PooledStreamingEventProcessorConfiguration configuration) {
        return configuration.unitOfWorkFactory(new TransactionalUnitOfWorkFactory(
                new EntityManagerTransactionManager(entityManagerPerThread()), configuration.unitOfWorkFactory()
        ));
    }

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

    void close() {
        entityManagerFactory.close();
    }
}
