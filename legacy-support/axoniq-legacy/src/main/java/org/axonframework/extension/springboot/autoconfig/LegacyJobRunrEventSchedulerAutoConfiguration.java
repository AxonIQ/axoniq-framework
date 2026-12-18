/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.extension.springboot.autoconfig;

import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.jobrunr.JobRunrEventScheduler;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.jobrunr.scheduling.JobScheduler;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configures a {@link JobRunrEventScheduler} when the application has a JobRunr {@link JobScheduler}, as Axon
 * Framework 4's Spring Boot auto-configuration did.
 * <p>
 * JobRunr's Spring integration resolves the scheduler as the target of the stored jobs, by its type. The scheduler
 * converts the events with the {@link EventConverter}, the counterpart of the event serializer Axon Framework 4 wired,
 * so that events an Axon Framework 4 application scheduled keep firing. A fired event is published on the
 * configuration's {@link EventSink}, in a unit of work from the configuration's {@link UnitOfWorkFactory}, with a type
 * resolved by the configuration's {@link MessageTypeResolver}.
 * <p>
 * This configuration runs after the db-scheduler event scheduler's, so that an application with both libraries gets
 * the db-scheduler event scheduler, as in Axon Framework 4. Define an {@link EventScheduler} bean to configure the
 * event scheduler differently, for example with an {@link org.axonframework.conversion.xstream.XStreamConverter} for
 * events an Axon Framework 4 application stored with its {@code XStreamSerializer}.
 *
 * @author Gerard Klijs
 * @author Jakob Hatzl
 * @since 4.8.0
 */
@AutoConfiguration(afterName = {
        "org.jobrunr.spring.autoconfigure.JobRunrAutoConfiguration",
        "org.axonframework.extension.springboot.autoconfig.LegacyDbSchedulerEventSchedulerAutoConfiguration"
})
@ConditionalOnClass({JobScheduler.class, JobRunrEventScheduler.class})
@ConditionalOnBean(JobScheduler.class)
public class LegacyJobRunrEventSchedulerAutoConfiguration {

    /**
     * Creates the {@link JobRunrEventScheduler}, unless the application defines its own {@link EventScheduler}.
     *
     * @param jobScheduler   the JobRunr scheduler storing and firing the events
     * @param configuration  the Axon configuration, providing the {@link EventSink} fired events are published on, the
     *                       {@link UnitOfWorkFactory} of the unit of work they are published in, and the
     *                       {@link MessageTypeResolver} resolving their type
     * @param eventConverter the converter of the stored events
     * @return the JobRunr event scheduler
     */
    @Bean
    @ConditionalOnMissingBean(EventScheduler.class)
    public JobRunrEventScheduler eventScheduler(JobScheduler jobScheduler,
                                                Configuration configuration,
                                                EventConverter eventConverter) {
        return JobRunrEventScheduler.builder()
                                    .jobScheduler(jobScheduler)
                                    .converter(eventConverter)
                                    .eventSink(configuration.getComponent(EventSink.class))
                                    .unitOfWorkFactory(configuration.getComponent(UnitOfWorkFactory.class))
                                    .messageTypeResolver(configuration.getComponent(MessageTypeResolver.class))
                                    .build();
    }
}
