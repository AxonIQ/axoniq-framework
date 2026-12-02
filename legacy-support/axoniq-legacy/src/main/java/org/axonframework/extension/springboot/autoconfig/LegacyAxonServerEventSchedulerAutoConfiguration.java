/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.extension.springboot.autoconfig;

import io.axoniq.framework.axonserver.connector.api.AxonServerConnectionManager;
import org.axonframework.axonserver.connector.event.axon.AxonServerEventScheduler;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configuration registering an {@link AxonServerEventScheduler} as the application's {@link EventScheduler}
 * when Axon Server is used, as Axon Framework 4's Spring Boot auto-configuration did.
 * <p>
 * It applies when the Axon Server connector is on the class path, and neither {@code axon.axonserver.enabled} nor
 * {@code axon.axonserver.event-store.enabled} is {@code false}. It backs off when the application defines an
 * {@code EventScheduler} bean of its own. It runs before the JobRunr and db-scheduler event scheduler
 * auto-configurations, so with Axon Server, the Axon Server scheduler wins over them, as in Axon Framework 4.
 * <p>
 * It registers the scheduler whatever kind of context the application uses. Axon Server serves scheduled events for
 * aggregate-based contexts, and for DCB contexts from Axon Server 2026.1.3 on. On an older Axon Server, each call for
 * a DCB context fails with Axon Server's error, and such an application defines an {@code EventScheduler} bean of its
 * own to use another scheduler.
 * <p>
 * The scheduler uses the configuration's {@link AxonServerConnectionManager} and its default context, and writes the
 * payloads of scheduled events with the {@link EventConverter}, the converter of the event serializer. The
 * configuration starts and stops its dispatching with the application.
 *
 * @author Jakob Hatzl
 * @since 5.5.0
 */
@AutoConfiguration(beforeName = {
        "org.axonframework.extension.springboot.autoconfig.LegacyDbSchedulerEventSchedulerAutoConfiguration",
        "org.axonframework.extension.springboot.autoconfig.LegacyJobRunrEventSchedulerAutoConfiguration"
})
@ConditionalOnClass(AxonServerConnectionManager.class)
@ConditionalOnProperty(name = {"axon.axonserver.enabled", "axon.axonserver.event-store.enabled"},
        matchIfMissing = true)
public class LegacyAxonServerEventSchedulerAutoConfiguration {

    /**
     * Creates the {@link AxonServerEventScheduler}, unless the application defines its own {@link EventScheduler}.
     *
     * @param configuration  the Axon configuration, providing the {@link AxonServerConnectionManager}
     * @param eventConverter the converter of the payloads of scheduled events
     * @return the Axon Server event scheduler
     */
    @Bean
    @ConditionalOnMissingBean(EventScheduler.class)
    public AxonServerEventScheduler eventScheduler(Configuration configuration, EventConverter eventConverter) {
        return AxonServerEventScheduler.builder()
                                       .connectionManager(configuration.getComponent(
                                               AxonServerConnectionManager.class
                                       ))
                                       .converter(eventConverter)
                                       .build();
    }
}
