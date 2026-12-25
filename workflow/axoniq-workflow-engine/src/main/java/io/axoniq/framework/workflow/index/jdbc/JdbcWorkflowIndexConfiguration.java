/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.index.jdbc;

import java.util.Objects;

/**
 * Configuration of a {@link JdbcWorkflowIndex}.
 *
 * @param schema the table and column names of the index
 * @author Stefan Dragisic
 * @since 5.5.0
 */
public record JdbcWorkflowIndexConfiguration(WorkflowIndexSchema schema) {

    /**
     * The default configuration, with the tables of the {@link WorkflowIndexSchema#defaultSchema() default schema}.
     */
    public static final JdbcWorkflowIndexConfiguration DEFAULT =
            new JdbcWorkflowIndexConfiguration(WorkflowIndexSchema.defaultSchema());

    /**
     * Creates a configuration.
     *
     * @param schema the table and column names of the index
     */
    public JdbcWorkflowIndexConfiguration {
        Objects.requireNonNull(schema, "The schema must not be null.");
    }

    /**
     * Sets the table and column names of the index. Defaults to the {@link WorkflowIndexSchema#defaultSchema()}.
     *
     * @param schema the table and column names to use
     * @return a copy of this configuration with the given schema
     */
    public JdbcWorkflowIndexConfiguration schema(WorkflowIndexSchema schema) {
        return new JdbcWorkflowIndexConfiguration(schema);
    }
}
