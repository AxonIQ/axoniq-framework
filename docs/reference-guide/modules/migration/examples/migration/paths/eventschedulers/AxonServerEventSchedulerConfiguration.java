/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package migration.paths.eventschedulers;

import io.axoniq.framework.axonserver.connector.api.AxonServerConnectionManager;
import org.axonframework.axonserver.connector.event.axon.AxonServerEventScheduler;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;

class AxonServerEventSchedulerConfiguration {

    void configure() {
        // tag::axon-server-event-scheduler[]
        MessagingConfigurer.create().componentRegistry(registry -> registry.registerComponent(
                EventScheduler.class,
                config -> AxonServerEventScheduler.builder()
                                                  .connectionManager(config.getComponent(AxonServerConnectionManager.class))
                                                  .converter(config.getComponent(EventConverter.class))
                                                  .build()
        ));
        // end::axon-server-event-scheduler[]
    }
}
