/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.extension.springboot.autoconfig;

import com.github.kagkarlsson.scheduler.Scheduler;
import com.github.kagkarlsson.scheduler.task.Task;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.dbscheduler.DbSchedulerBinaryEventData;
import org.axonframework.eventhandling.scheduling.dbscheduler.DbSchedulerEventScheduler;
import org.axonframework.extension.springboot.util.ConditionalOnMissingQualifiedBean;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;

/**
 * Auto-configures a {@link DbSchedulerEventScheduler} when the application has a db-scheduler {@link Scheduler}, as
 * Axon Framework 4's Spring Boot auto-configuration did.
 * <p>
 * This configuration provides the {@code eventDataTask} firing the events stored as {@link DbSchedulerBinaryEventData},
 * which db-scheduler's own Spring Boot auto-configuration registers with the scheduler. It does so whenever db-scheduler
 * is on the class path, also when the application's {@link EventScheduler} is another one, so that no node leaves the
 * events Axon Framework 4 scheduled unresolved, which db-scheduler would delete after its
 * {@code deleteUnresolvedAfter}. Such events fire once the application's {@code EventScheduler} is a
 * {@link DbSchedulerEventScheduler}; until then, db-scheduler retries them.
 * <p>
 * The event scheduler converts the events with the {@link EventConverter}, the counterpart of the event serializer Axon
 * Framework 4 wired, so that events an Axon Framework 4 application scheduled keep firing. A fired event is published on
 * the configuration's {@link EventSink}, in a unit of work from the configuration's {@link UnitOfWorkFactory}, with a
 * type resolved by the configuration's {@link MessageTypeResolver}.
 * <p>
 * The scheduler's lifecycle stays with db-scheduler's auto-configuration, which starts the scheduler as soon as it
 * creates it, unless {@code db-scheduler.delay-startup-until-context-ready} is set. Set the property to have overdue
 * events fire only once the application has started.
 * <p>
 * Define an {@link EventScheduler} bean to configure the event scheduler differently, for example with an
 * {@link org.axonframework.conversion.xstream.XStreamConverter} for events an Axon Framework 4 application stored with
 * its {@code XStreamSerializer}, or a {@link Task} bean named or qualified {@code eventDataTask} to fire events stored
 * as {@link org.axonframework.eventhandling.scheduling.dbscheduler.DbSchedulerHumanReadableEventData}.
 *
 * @author Gerard Klijs
 * @author Jakob Hatzl
 * @since 4.8.0
 */
@AutoConfiguration(afterName = {
        "com.github.kagkarlsson.scheduler.boot.autoconfigure.DbSchedulerAutoConfiguration"
})
@ConditionalOnClass({Scheduler.class, DbSchedulerEventScheduler.class})
public class LegacyDbSchedulerEventSchedulerAutoConfiguration {

    /**
     * Creates the task firing the events the {@link DbSchedulerEventScheduler} stores, unless the application defines a
     * {@link Task} bean named or qualified {@code eventDataTask}, as Axon Framework 4 applications overriding this task
     * did. The task resolves the event scheduler when an event fires.
     *
     * @param context the application context to resolve the {@link DbSchedulerEventScheduler} from
     * @return the task firing scheduled events
     */
    @Bean(name = "eventDataTask")
    @ConditionalOnMissingQualifiedBean(beanClass = Task.class, qualifier = "eventDataTask")
    public Task<DbSchedulerBinaryEventData> dbSchedulerEventDataTask(ApplicationContext context) {
        return DbSchedulerEventScheduler.binaryTask(() -> context.getBean(DbSchedulerEventScheduler.class));
    }

    /**
     * Creates the {@link DbSchedulerEventScheduler}, unless the application defines its own {@link EventScheduler}.
     * The event scheduler neither starts nor stops the scheduler, as db-scheduler's Spring Boot auto-configuration
     * does.
     *
     * @param scheduler      the db-scheduler scheduler storing and firing the events
     * @param configuration  the Axon configuration, providing the {@link EventSink} fired events are published on, the
     *                       {@link UnitOfWorkFactory} of the unit of work they are published in, and the
     *                       {@link MessageTypeResolver} resolving their type
     * @param eventConverter the converter of the stored events
     * @return the db-scheduler event scheduler
     */
    @Bean
    @ConditionalOnBean(Scheduler.class)
    @ConditionalOnMissingBean(EventScheduler.class)
    public DbSchedulerEventScheduler eventScheduler(Scheduler scheduler,
                                                    Configuration configuration,
                                                    EventConverter eventConverter) {
        return DbSchedulerEventScheduler.builder()
                                        .scheduler(scheduler)
                                        .converter(eventConverter)
                                        .eventSink(configuration.getComponent(EventSink.class))
                                        .unitOfWorkFactory(configuration.getComponent(UnitOfWorkFactory.class))
                                        .messageTypeResolver(configuration.getComponent(MessageTypeResolver.class))
                                        .startScheduler(false)
                                        .stopScheduler(false)
                                        .build();
    }
}
