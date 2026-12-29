/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.configuration.AbstractEventSourcedEntityRepositoryTestBase.TestContext;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.index.eventsourced.EventSourcedWorkflowIndex;
import io.axoniq.framework.workflow.index.inmemory.InMemoryWorkflowIndex;
import io.axoniq.framework.workflow.index.jpa.JpaWorkflowIndex;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import jakarta.persistence.EntityManager;
import jakarta.persistence.EntityManagerFactory;
import jakarta.persistence.Persistence;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.jpa.EntityManagerProvider;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.transaction.jpa.EntityManagerTransactionManager;
import org.axonframework.messaging.core.unitofwork.transaction.jpa.JpaTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.progress.SegmentProgressStrategyFactory;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jpa.JpaTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jpa.JpaTokenStoreConfiguration;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.*;

/**
 * Tests the {@link SimpleWorkflowModule}.
 *
 * @author Stefan Dragisic
 */
class SimpleWorkflowModuleTest {

    private static final String MODULE = "orders";

    private final List<AxonConfiguration> configurations = new ArrayList<>();
    private EntityManagerFactory entityManagerFactory;

    @BeforeEach
    void setUp() {
        entityManagerFactory = Persistence.createEntityManagerFactory("workflow-index");
    }

    @AfterEach
    void tearDown() {
        configurations.forEach(AxonConfiguration::shutdown);
        entityManagerFactory.close();
    }

    /**
     * Tests that a workflow module with a {@link WorkflowIndex} that stores its rows refuses to start when its
     * processor could store a token past row changes the index does not hold yet, and that the default index has no
     * such rule.
     */
    @Nested
    class WorkflowIndexStart {

        @Test
        void startsWithAnInMemoryIndexAndAnInMemoryTokenStore() {
            assertThatCode(() -> start(new InMemoryWorkflowIndex(), UnaryOperator.identity()))
                    .doesNotThrowAnyException();
        }

        @Test
        void refusesAnIndexThatSurvivesARestartWhileTheTokensAreKeptInMemory() {
            // given
            var index = new JpaWorkflowIndex(new JpaTransactionalExecutorProvider(entityManagerFactory),
                                             new JacksonConverter());

            // when / then
            assertThatThrownBy(() -> start(index, UnaryOperator.identity()))
                    .satisfies(failure -> assertThat(rootCauseOf(failure))
                            .isInstanceOf(AxonConfigurationException.class)
                            .hasMessageContaining("InMemoryTokenStore"));
        }

        @Test
        void refusesAnInMemoryIndexWhileTheTokensAreSharedWithOtherNodes() {
            // given -- each node keeps its own rows, while a durable token store lets another node advance a segment
            Supplier<TokenStore> sharedTokenStore = () -> new JpaTokenStore(
                    new JpaTransactionalExecutorProvider(entityManagerFactory),
                    new JacksonConverter(),
                    JpaTokenStoreConfiguration.DEFAULT
            );

            UnaryOperator<PooledStreamingEventProcessorConfiguration> inTransactions =
                    processor -> processor.unitOfWorkFactory(new TransactionalUnitOfWorkFactory(
                            new EntityManagerTransactionManager(entityManagerPerThread()),
                            processor.unitOfWorkFactory()
                    ));

            // when / then
            assertThatThrownBy(() -> start(new InMemoryWorkflowIndex(), inTransactions, sharedTokenStore))
                    .satisfies(failure -> assertThat(rootCauseOf(failure))
                            .isInstanceOf(AxonConfigurationException.class)
                            .hasMessageContaining("InMemoryWorkflowIndex"));
        }

        @Test
        void refusesAProcessorThatStoresItsTokensInAnotherWay() {
            // given
            UnaryOperator<PooledStreamingEventProcessorConfiguration> storingTokensOnItsOwn =
                    processor -> processor.progressStrategyFactoryBuilder(
                            components -> SegmentProgressStrategyFactory.tokenStoring()
                    );

            // when / then
            assertThatThrownBy(() -> start(new InMemoryWorkflowIndex(), storingTokensOnItsOwn))
                    .satisfies(failure -> assertThat(rootCauseOf(failure))
                            .isInstanceOf(AxonConfigurationException.class)
                            .hasMessageContaining("decide when to store its tokens"));
        }

        @Test
        void refusesToStartWhenTheTablesOfTheIndexDoNotExist() {
            // given: an index on a database where its tables were never created, and a durable token store
            try (var withoutTables = Persistence.createEntityManagerFactory("workflow-index", Map.of(
                    "jakarta.persistence.jdbc.url", "jdbc:hsqldb:mem:no-workflow-index-" + UUID.randomUUID(),
                    "jakarta.persistence.schema-generation.database.action", "none"
            ))) {
                var index = new JpaWorkflowIndex(new JpaTransactionalExecutorProvider(withoutTables),
                                                 new JacksonConverter());
                Supplier<TokenStore> durableTokenStore = () -> new JpaTokenStore(
                        new JpaTransactionalExecutorProvider(entityManagerFactory),
                        new JacksonConverter(),
                        JpaTokenStoreConfiguration.DEFAULT
                );

                // when / then
                assertThatThrownBy(() -> start(index, UnaryOperator.identity(), durableTokenStore))
                        .hasStackTraceContaining("The workflow index cannot read its tables [WorkflowIndexEntry");
            }
        }

        @Nested
        class WithTheDefaultIndex {

            @Test
            void isTheEventSourcedIndex() {
                // when
                start(null, UnaryOperator.identity());

                // then
                assertThat(configurations.getLast().getComponent(WorkflowIndex.class))
                        .isInstanceOf(EventSourcedWorkflowIndex.class);
            }

            @Test
            void startsWhileTheTokensAreSharedWithOtherNodes() {
                // given -- the tokens are in a database, and the default index stores no rows next to them
                Supplier<TokenStore> sharedTokenStore = () -> new JpaTokenStore(
                        new JpaTransactionalExecutorProvider(entityManagerFactory),
                        new JacksonConverter(),
                        JpaTokenStoreConfiguration.DEFAULT
                );
                UnaryOperator<PooledStreamingEventProcessorConfiguration> inTransactions =
                        processor -> processor.unitOfWorkFactory(new TransactionalUnitOfWorkFactory(
                                new EntityManagerTransactionManager(entityManagerPerThread()),
                                processor.unitOfWorkFactory()
                        ));

                // when / then
                assertThatCode(() -> start(null, inTransactions, sharedTokenStore)).doesNotThrowAnyException();
            }

            @Test
            void startsWithAProcessorThatStoresItsTokensInAnotherWay() {
                // given
                UnaryOperator<PooledStreamingEventProcessorConfiguration> storingTokensOnItsOwn =
                        processor -> processor.progressStrategyFactoryBuilder(
                                components -> SegmentProgressStrategyFactory.tokenStoring()
                        );

                // when / then
                assertThatCode(() -> start(null, storingTokensOnItsOwn)).doesNotThrowAnyException();
            }
        }
    }

    private void start(@Nullable WorkflowIndex index,
                       UnaryOperator<PooledStreamingEventProcessorConfiguration> processor) {
        start(index, processor, InMemoryTokenStore::new);
    }

    private void start(@Nullable WorkflowIndex index,
                       UnaryOperator<PooledStreamingEventProcessorConfiguration> processor,
                       Supplier<TokenStore> tokenStore) {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d.declarative(c -> ctx -> {
                                                     })
                                                     .workflowName(MODULE)
                                                     .on(c -> EventConditions.fromQualifiedName(
                                                             new QualifiedName("start")
                                                     ))
                                                     .notCustomized())
                                   .processorConfiguration(processor::apply)
                                   .contextFactory(c -> TestContext::new);
        var configurer = WorkflowConfigurer.create();
        if (index != null) {
            configurer.registerWorkflowIndex(config -> index);
        }
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> new InMemoryEventStorageEngine())
                .registerComponent(TokenStore.class, cfg -> tokenStore.get())
                .registerModule(module));
        var configuration = configurer.build();
        configuration.start();
        configurations.add(configuration);
    }

    /**
     * Returns one entity manager per thread, so the token store joins the transaction of the unit of work.
     */
    private EntityManagerProvider entityManagerPerThread() {
        ThreadLocal<EntityManager> entityManagers = ThreadLocal.withInitial(entityManagerFactory::createEntityManager);
        return entityManagers::get;
    }

    private static Throwable rootCauseOf(Throwable failure) {
        var cause = failure;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        return cause;
    }
}
