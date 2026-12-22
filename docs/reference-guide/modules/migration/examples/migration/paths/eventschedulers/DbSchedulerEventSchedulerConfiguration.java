/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package migration.paths.eventschedulers;

import com.github.kagkarlsson.scheduler.Scheduler;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.deadline.dbscheduler.DbSchedulerDeadlineManager;
import org.axonframework.deadline.dbscheduler.DbSchedulerDeadlineManagerSupplier;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.dbscheduler.DbSchedulerEventScheduler;
import org.axonframework.eventhandling.scheduling.dbscheduler.DbSchedulerEventSchedulerSupplier;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventSink;

import javax.sql.DataSource;

class DbSchedulerEventSchedulerConfiguration {

    void configure(DataSource dataSource) {
        // tag::db-scheduler-event-scheduler[]
        DbSchedulerEventSchedulerSupplier eventSchedulerSupplier = new DbSchedulerEventSchedulerSupplier();
        Scheduler scheduler = Scheduler.create(dataSource,
                                               DbSchedulerEventScheduler.binaryTask(eventSchedulerSupplier))
                                       .build();

        MessagingConfigurer.create().componentRegistry(registry -> registry.registerComponent(
                EventScheduler.class,
                config -> {
                    DbSchedulerEventScheduler eventScheduler =
                            DbSchedulerEventScheduler.builder()
                                                     .scheduler(scheduler)
                                                     // the counterpart of the serializer your Axon Framework 4 event scheduler used
                                                     .converter(new JacksonConverter())
                                                     .eventSink(config.getComponent(EventSink.class))
                                                     .unitOfWorkFactory(config.getComponent(UnitOfWorkFactory.class))
                                                     .messageTypeResolver(config.getComponent(MessageTypeResolver.class))
                                                     .build();
                    eventSchedulerSupplier.set(eventScheduler); // <1>
                    return eventScheduler;
                }
        ));
        // end::db-scheduler-event-scheduler[]
    }

    void createSchedulerForEventsAndDeadlines(DataSource dataSource) {
        // tag::db-scheduler-events-and-deadlines[]
        DbSchedulerEventSchedulerSupplier eventSchedulerSupplier = new DbSchedulerEventSchedulerSupplier();
        DbSchedulerDeadlineManagerSupplier deadlineManagerSupplier = new DbSchedulerDeadlineManagerSupplier();
        Scheduler scheduler = Scheduler.create(dataSource,
                                               DbSchedulerEventScheduler.binaryTask(eventSchedulerSupplier),
                                               DbSchedulerDeadlineManager.binaryTask(deadlineManagerSupplier))
                                       .build();
        // end::db-scheduler-events-and-deadlines[]
    }
}
