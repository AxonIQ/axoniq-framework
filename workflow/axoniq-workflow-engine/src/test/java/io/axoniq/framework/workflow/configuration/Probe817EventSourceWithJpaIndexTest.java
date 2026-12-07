/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import org.axonframework.common.configuration.Configuration;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.junit.jupiter.api.*;

/**
 * Runs the probes of {@link Probe817EventSourceTest} with a JPA token store and a JPA workflow index in one database.
 */
class Probe817EventSourceWithJpaIndexTest extends Probe817EventSourceTest {

    private final Probe817Jpa jpa = new Probe817Jpa();

    @Override
    String variant() {
        return "jpa-index";
    }

    @Override
    void configure(WorkflowConfigurer configurer) {
        super.configure(configurer);
        // A node that dies stores neither its token nor its rows.
        jpa.frozen = frozen;
        jpa.configure(configurer);
    }

    @Override
    TokenStore tokenStore(Configuration configuration) {
        return jpa.tokenStore(configuration);
    }

    @Override
    PooledStreamingEventProcessorConfiguration processor(PooledStreamingEventProcessorConfiguration configuration) {
        return jpa.processor(configuration);
    }

    @Override
    @AfterEach
    void shutDown() {
        super.shutDown();
        jpa.close();
    }
}
