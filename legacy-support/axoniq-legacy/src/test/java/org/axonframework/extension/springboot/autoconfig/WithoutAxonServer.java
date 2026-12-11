/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package org.axonframework.extension.springboot.autoconfig;

import io.axoniq.framework.axonserver.connector.configuration.AxonServerConfigurationEnhancer;
import org.axonframework.common.configuration.ComponentRegistry;
import org.axonframework.common.configuration.ConfigurationEnhancer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Runs a Spring Boot test context without Axon Server, as {@code axon.axonserver.enabled=false} does in an
 * application. The Axon Server connector is on this module's test class path for the Axon Server event scheduler tests
 * and would connect every test context to Axon Server. The auto-configuration that disables it for that property is
 * not on this module's class path, so this configuration disables it instead. Test classes that import it also set
 * {@code axon.axonserver.enabled=false}, which keeps the Axon Server event scheduler from being auto-configured.
 *
 * @author Jakob Hatzl
 */
@Configuration
class WithoutAxonServer {

    @Bean
    ConfigurationEnhancer disableAxonServer() {
        return new ConfigurationEnhancer() {
            @Override
            public void enhance(ComponentRegistry registry) {
                registry.disableEnhancer(AxonServerConfigurationEnhancer.class);
            }

            @Override
            public int order() {
                return Integer.MIN_VALUE;
            }
        };
    }
}
