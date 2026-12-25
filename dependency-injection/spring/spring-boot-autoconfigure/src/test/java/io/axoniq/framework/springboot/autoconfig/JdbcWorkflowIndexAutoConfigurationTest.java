/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.springboot.autoconfig;

import io.axoniq.framework.mongo.token.MongoTokenStore;
import io.axoniq.framework.workflow.configuration.WorkflowConfigurer;
import io.axoniq.framework.workflow.configuration.WorkflowModule;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.simple.SimpleWorkflowContext;
import io.axoniq.framework.workflow.index.jdbc.JdbcWorkflowIndex;
import io.axoniq.framework.workflow.index.jdbc.WorkflowIndexSchema;
import io.axoniq.framework.workflow.index.jpa.JpaWorkflowIndex;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import jakarta.persistence.EntityManagerFactory;
import org.axonframework.conversion.DelegatingGeneralConverter;
import org.axonframework.conversion.GeneralConverter;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.transaction.jpa.JpaTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.processing.streaming.StreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.hsqldb.jdbc.JDBCDataSource;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;

import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/**
 * Tests that the {@link JpaWorkflowIndexAutoConfiguration} and the {@link JdbcWorkflowIndexAutoConfiguration} register
 * the workflow index that {@code axon.workflow.index.store} names, and none without that property or when the
 * application defines its own.
 *
 * @author Stefan Dragisic
 */
class JdbcWorkflowIndexAutoConfigurationTest {

    private static final String STORE = "axon.workflow.index.store=";

    private final GeneralConverter converter = new DelegatingGeneralConverter(new JacksonConverter());
    private ApplicationContextRunner testContext;

    @BeforeEach
    void setUp() {
        var dataSource = new JDBCDataSource();
        dataSource.setUrl("jdbc:hsqldb:mem:workflowindexautoconfiguration");
        testContext = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(JpaWorkflowIndexAutoConfiguration.class,
                                                         JdbcWorkflowIndexAutoConfiguration.class))
                .withBean(DataSource.class, () -> dataSource)
                .withBean(EntityManagerFactory.class, () -> mock(EntityManagerFactory.class))
                .withBean(GeneralConverter.class, () -> converter);
    }

    @Test
    void registersNoIndexWithoutTheProperty() {
        testContext.run(context -> assertThat(context).doesNotHaveBean(WorkflowIndex.class)
                                                      .doesNotHaveBean(WorkflowIndexSchema.class));
    }

    @Test
    void registersAJpaIndexWhenThePropertyIsJpa() {
        testContext.withPropertyValues(STORE + "jpa")
                   .run(context -> assertThat(context.getBean(WorkflowIndex.class))
                           .isInstanceOf(JpaWorkflowIndex.class));
    }

    @Test
    void registersAJdbcIndexWhenThePropertyIsJdbc() {
        testContext.withPropertyValues(STORE + "jdbc")
                   .run(context -> assertThat(context.getBean(WorkflowIndex.class))
                           .isInstanceOf(JdbcWorkflowIndex.class));
    }

    @Test
    void failsWhenThePropertyIsJpaWithoutAnEntityManagerFactory() {
        new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(JpaWorkflowIndexAutoConfiguration.class))
                .withBean(GeneralConverter.class, () -> converter)
                .withPropertyValues(STORE + "jpa")
                .run(context -> assertThat(context).getFailure().hasMessageContaining("EntityManagerFactory"));
    }

    @Test
    void usesTheDefaultSchemaUnlessTheApplicationDefinesOne() {
        var schema = WorkflowIndexSchema.builder().workflowTable("workflow_index_entry").build();
        testContext.withPropertyValues(STORE + "jdbc")
                   .run(context -> assertThat(context.getBean(WorkflowIndexSchema.class).workflowTable())
                           .isEqualTo("WorkflowIndexEntry"));
        testContext.withPropertyValues(STORE + "jdbc")
                   .withBean(WorkflowIndexSchema.class, () -> schema)
                   .run(context -> assertThat(context.getBean(WorkflowIndexSchema.class)).isSameAs(schema));
    }

    @Test
    void yieldsToAWorkflowIndexOfTheApplication() {
        var own = new JpaWorkflowIndex(new JpaTransactionalExecutorProvider(mock(EntityManagerFactory.class)),
                                       converter);
        testContext.withPropertyValues(STORE + "jdbc")
                   .withBean(WorkflowIndex.class, () -> own)
                   .run(context -> assertThat(context.getBean(WorkflowIndex.class)).isSameAs(own));
    }

    @Nested
    class WithAMongoTokenStore {

        @Test
        void theWorkflowModuleRefusesAnIndexThatStoresItsRows() {
            testContext.withPropertyValues(STORE + "jdbc").run(context -> {
                // given
                var configurer = configurerWithMongoTokenStore()
                        .registerWorkflowIndex(c -> context.getBean(WorkflowIndex.class));

                // when / then
                assertThatThrownBy(() -> configurer.build().start())
                        .hasStackTraceContaining("keeps its tokens in a MongoTokenStore")
                        .hasStackTraceContaining("axon.workflow.index.store");
            });
        }

        @Test
        void theWorkflowModuleAcceptsTheDefaultIndex() {
            // given
            var configuration = configurerWithMongoTokenStore().build();

            // when / then: the processor is built, which checks the token store
            assertThatCode(() -> configuration.getModuleConfiguration("orders")
                                              .orElseThrow()
                                              .getComponents(StreamingEventProcessor.class)
                                              .size()).doesNotThrowAnyException();
        }

        private WorkflowConfigurer configurerWithMongoTokenStore() {
            var module = WorkflowModule.defaults("orders", SimpleWorkflowContext.class)
                                       .definition(d -> d.declarative(c -> workflow -> {
                                                         })
                                                         .workflowName("orders")
                                                         .on(c -> EventConditions.fromQualifiedName(
                                                                 new QualifiedName("start")
                                                         ))
                                                         .notCustomized());
            var configurer = WorkflowConfigurer.create();
            configurer.componentRegistry(cr -> cr
                    .registerComponent(TokenStore.class, c -> mock(MongoTokenStore.class))
                    .registerModule(module));
            return configurer;
        }
    }
}
