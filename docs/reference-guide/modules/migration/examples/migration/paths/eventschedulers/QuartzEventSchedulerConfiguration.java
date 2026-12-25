/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package migration.paths.eventschedulers;

import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.quartz.QuartzEventScheduler;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.quartz.Scheduler;
import org.springframework.context.annotation.Bean;

class QuartzEventSchedulerConfiguration {

    // tag::quartz-event-scheduler[]
    @Bean
    public EventScheduler eventScheduler(Scheduler scheduler,
                                         Configuration configuration,
                                         EventConverter eventConverter) {
        return QuartzEventScheduler.builder()
                                   .scheduler(scheduler)
                                   .converter(eventConverter) // <1>
                                   .eventSink(configuration.getComponent(EventSink.class))
                                   .unitOfWorkFactory(configuration.getComponent(UnitOfWorkFactory.class))
                                   .messageTypeResolver(configuration.getComponent(MessageTypeResolver.class))
                                   .build();
    }
    // end::quartz-event-scheduler[]
}
