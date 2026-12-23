/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package migration.paths.eventschedulers;

import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.jobrunr.JobRunrEventScheduler;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventSink;
import org.jobrunr.scheduling.JobScheduler;

class JobRunrEventSchedulerConfiguration {

    void configure(JobScheduler jobScheduler) {
        // tag::jobrunr-event-scheduler[]
        MessagingConfigurer.create().componentRegistry(registry -> registry.registerComponent(
                EventScheduler.class,
                config -> JobRunrEventScheduler.builder()
                                               .jobScheduler(jobScheduler)
                                               // the counterpart of the serializer your Axon Framework 4 event scheduler used
                                               .converter(new JacksonConverter())
                                               .eventSink(config.getComponent(EventSink.class))
                                               .unitOfWorkFactory(config.getComponent(UnitOfWorkFactory.class))
                                               .messageTypeResolver(config.getComponent(MessageTypeResolver.class))
                                               .build()
        ));
        // end::jobrunr-event-scheduler[]
    }
}
