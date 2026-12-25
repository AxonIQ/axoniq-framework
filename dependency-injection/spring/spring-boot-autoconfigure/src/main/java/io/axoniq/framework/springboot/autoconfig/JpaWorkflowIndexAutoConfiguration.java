/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.springboot.autoconfig;

import io.axoniq.framework.workflow.index.jpa.JpaWorkflowIndex;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;
import jakarta.persistence.EntityManagerFactory;
import org.axonframework.conversion.GeneralConverter;
import org.axonframework.extension.springboot.util.RegisterDefaultEntities;
import org.axonframework.messaging.core.unitofwork.transaction.jpa.JpaTransactionalExecutorProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Spring Boot autoconfiguration that registers a {@link JpaWorkflowIndex} on the application's
 * {@code EntityManagerFactory}, and adds its entities to the persistence unit, when {@code axon.workflow.index.store}
 * is {@code jpa}.
 * <p>
 * Not registered by default, as the index needs tables of its own and every node of the application must use it.
 * Declare your own {@link WorkflowIndex} bean to replace it. The index must be in the database of the token store.
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
@AutoConfiguration(
        afterName = {
                "org.axonframework.extension.springboot.autoconfig.JpaAutoConfiguration",
                "org.axonframework.extension.springboot.autoconfig.ConverterAutoConfiguration"
        }
)
@ConditionalOnClass({EntityManagerFactory.class, WorkflowEngine.class})
@ConditionalOnProperty(prefix = "axon.workflow", name = "enabled", matchIfMissing = true)
@ConditionalOnProperty(prefix = "axon.workflow.index", name = "store", havingValue = "jpa")
@RegisterDefaultEntities(packages = {
        "io.axoniq.framework.workflow.index.jpa",
})
public class JpaWorkflowIndexAutoConfiguration {

    /**
     * Creates a {@link JpaWorkflowIndex} on the given {@code entityManagerFactory}.
     *
     * @param entityManagerFactory the JPA {@link EntityManagerFactory} used for persistence
     * @param converter            the {@link GeneralConverter} for the associations of an open wait
     * @return a {@link WorkflowIndex} backed by JPA
     */
    @Bean
    @ConditionalOnMissingBean
    public WorkflowIndex jpaWorkflowIndex(EntityManagerFactory entityManagerFactory, GeneralConverter converter) {
        return new JpaWorkflowIndex(new JpaTransactionalExecutorProvider(entityManagerFactory), converter);
    }
}
