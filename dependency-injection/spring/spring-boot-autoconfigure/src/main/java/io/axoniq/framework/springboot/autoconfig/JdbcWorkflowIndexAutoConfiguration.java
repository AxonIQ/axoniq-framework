/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.springboot.autoconfig;

import io.axoniq.framework.workflow.index.jdbc.JdbcWorkflowIndex;
import io.axoniq.framework.workflow.index.jdbc.JdbcWorkflowIndexConfiguration;
import io.axoniq.framework.workflow.index.jdbc.WorkflowIndexSchema;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import org.axonframework.conversion.GeneralConverter;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

import javax.sql.DataSource;

/**
 * Spring Boot autoconfiguration that registers a {@link JdbcWorkflowIndex} on the application's {@code DataSource},
 * when {@code axon.workflow.index.store} is {@code jdbc}.
 * <p>
 * Not registered by default, as the index needs tables of its own and every node of the application must use it.
 * Declare your own {@link WorkflowIndex} bean to replace it. The index must be in the database of the token store. The
 * tables are not created: create them with {@link JdbcWorkflowIndex#createSchema}, or with the migration tool of the
 * application.
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
@AutoConfiguration(
        afterName = {
                "org.axonframework.extension.springboot.autoconfig.JdbcAutoConfiguration",
                "org.axonframework.extension.springboot.autoconfig.ConverterAutoConfiguration"
        }
)
@ConditionalOnClass({DataSource.class, WorkflowEngine.class})
@ConditionalOnProperty(prefix = "axon.workflow", name = "enabled", matchIfMissing = true)
@ConditionalOnProperty(prefix = "axon.workflow.index", name = "store", havingValue = "jdbc")
public class JdbcWorkflowIndexAutoConfiguration {

    /**
     * Creates the default {@link WorkflowIndexSchema}. Declare your own bean to rename tables or columns.
     *
     * @return the schema with the default table and column names
     */
    @Bean
    @ConditionalOnMissingBean
    public WorkflowIndexSchema workflowIndexSchema() {
        return WorkflowIndexSchema.defaultSchema();
    }

    /**
     * Creates a {@link JdbcWorkflowIndex} on the given {@code dataSource}.
     *
     * @param dataSource the {@link DataSource} the index writes to
     * @param converter  the {@link GeneralConverter} for the associations of an open wait
     * @param schema     the table and column names of the index
     * @return a {@link WorkflowIndex} backed by JDBC
     */
    @Bean
    @ConditionalOnMissingBean
    public WorkflowIndex jdbcWorkflowIndex(DataSource dataSource,
                                           GeneralConverter converter,
                                           WorkflowIndexSchema schema) {
        return new JdbcWorkflowIndex(
                new JdbcTransactionalExecutorProvider(dataSource),
                converter,
                JdbcWorkflowIndexConfiguration.DEFAULT.schema(schema)
        );
    }
}
