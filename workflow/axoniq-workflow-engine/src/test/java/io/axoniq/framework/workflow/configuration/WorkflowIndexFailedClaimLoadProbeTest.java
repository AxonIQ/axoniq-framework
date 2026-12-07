/*
 * Copyright (c) 2026. AxonIQ B.V.
 *
 * Licensed under the Axoniq Business Source License:
 * you may not use this file except in compliance with the license.
 * You may obtain a copy of the license at
 *
 *      https://github.com/AxonIQ/axoniq-framework/blob/main/LICENSE.md
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.index.inmemory.InMemoryWorkflowIndex;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndex;

/**
 * Probe: {@link WorkflowFailedClaimLoadProbeTest} with a workflow index on the node that claims while a list cannot
 * be read. It is the first start with an index, so the claim sources both lists to fill the index.
 */
class WorkflowIndexFailedClaimLoadProbeTest extends WorkflowFailedClaimLoadProbeTest {

    private final WorkflowIndex index = new InMemoryWorkflowIndex();

    @Override
    void registerIndex(WorkflowConfigurer configurer) {
        configurer.registerWorkflowIndex(configuration -> index);
    }
}
