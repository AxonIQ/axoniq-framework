/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.dbscheduler;

import com.github.kagkarlsson.scheduler.Scheduler;
import com.github.kagkarlsson.scheduler.SchedulerState;
import com.github.kagkarlsson.scheduler.task.Task;
import com.github.kagkarlsson.scheduler.task.TaskDescriptor;
import com.github.kagkarlsson.scheduler.task.TaskInstance;
import com.github.kagkarlsson.scheduler.task.helper.Tasks;
import io.axoniq.framework.legacy.LegacySupportAxoniqAddon;
import io.axoniq.license.entitlement.EntitlementManager;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.ClockUtils;
import org.axonframework.common.IdentifierFactory;
import org.axonframework.conversion.Converter;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.axonframework.eventhandling.scheduling.ScheduledEventPublisher;
import org.axonframework.eventhandling.scheduling.SchedulingException;
import org.axonframework.eventhandling.scheduling.StoredEventConverter;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.annotation.AnnotationMessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventSink;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import static org.axonframework.common.BuilderUtils.assertNonNull;
import static org.axonframework.eventhandling.scheduling.dbscheduler.DbSchedulerScheduleToken.TASK_NAME;
import static org.slf4j.LoggerFactory.getLogger;

/**
 * An {@link EventScheduler} implementation that delegates scheduling and triggering to a db-scheduler
 * {@link Scheduler}.
 * <p>
 * Each event is stored as an instance of the task named {@code AxonScheduledEvent}, whose data is a
 * {@link DbSchedulerBinaryEventData} or, without {@link Builder#useBinaryPojo(boolean) useBinaryPojo}, a
 * {@link DbSchedulerHumanReadableEventData}. The scheduler has to know the matching task, from
 * {@link #binaryTask(Supplier)} or {@link #humanReadableTask(Supplier)}. The data keeps the layout of Axon Framework
 * 4.13, so that events scheduled by Axon Framework 4 fire here, and events scheduled here fire on Axon Framework 4
 * nodes sharing the scheduler's table. The payload and metadata are converted with the configured {@link Converter},
 * which has to match the serializer the Axon Framework 4 event scheduler used.
 * <p>
 * A fired event is a new {@link EventMessage}, with a new identifier and the firing time as timestamp, carrying the
 * stored payload and metadata. Its type is resolved from the payload through the configured
 * {@link MessageTypeResolver}, and it is published on the configured {@link EventSink} in a unit of work from the
 * configured {@link UnitOfWorkFactory}. A payload class that cannot be loaded, or a failing publication, fails the task,
 * which db-scheduler then retries.
 * <p>
 * Register it as the {@link EventScheduler} component of the configuration. The configuration then calls
 * {@link #start()} when the application starts, which starts the scheduler unless the
 * {@link Builder#startScheduler(boolean) startScheduler} setting leaves that to the application, and
 * {@link #shutdown()} when the application stops, which stops the scheduler unless the
 * {@link Builder#stopScheduler(boolean) stopScheduler} setting leaves that to the application:
 * <pre>{@code
 * DbSchedulerEventSchedulerSupplier supplier = new DbSchedulerEventSchedulerSupplier();
 * Scheduler scheduler = Scheduler.create(dataSource, DbSchedulerEventScheduler.binaryTask(supplier)).build();
 * MessagingConfigurer.create().componentRegistry(registry -> registry.registerComponent(
 *         EventScheduler.class,
 *         config -> {
 *             DbSchedulerEventScheduler eventScheduler =
 *                     DbSchedulerEventScheduler.builder()
 *                                              .scheduler(scheduler)
 *                                              .converter(new JacksonConverter())
 *                                              .eventSink(config.getComponent(EventSink.class))
 *                                              .unitOfWorkFactory(config.getComponent(UnitOfWorkFactory.class))
 *                                              .messageTypeResolver(config.getComponent(MessageTypeResolver.class))
 *                                              .build();
 *             supplier.set(eventScheduler);
 *             return eventScheduler;
 *         }
 * ));
 * }</pre>
 *
 * @author Gerard Klijs
 * @author Jakob Hatzl
 * @since 4.8.0
 */
@SuppressWarnings("Duplicates")
public class DbSchedulerEventScheduler implements EventScheduler {

    private static final Logger logger = getLogger(DbSchedulerEventScheduler.class);
    private static final TaskDescriptor<DbSchedulerHumanReadableEventData> humanReadableTaskDescriptor =
            TaskDescriptor.of(TASK_NAME, DbSchedulerHumanReadableEventData.class);
    private static final TaskDescriptor<DbSchedulerBinaryEventData> binaryTaskDescriptor =
            TaskDescriptor.of(TASK_NAME, DbSchedulerBinaryEventData.class);

    private final Scheduler scheduler;
    private final StoredEventConverter converter;
    private final ScheduledEventPublisher publisher;
    private final boolean useBinaryPojo;
    private final boolean startScheduler;
    private final boolean stopScheduler;
    private final AtomicBoolean isShutdown = new AtomicBoolean(false);

    /**
     * Instantiate a {@code DbSchedulerEventScheduler} based on the fields contained in the {@link Builder}.
     * <p>
     * Will assert that the {@link Scheduler}, {@link Converter}, {@link EventSink} and {@link UnitOfWorkFactory} are
     * not {@code null}, and will throw an {@link AxonConfigurationException} if any of them is {@code null}.
     *
     * @param builder the {@link Builder} used to instantiate a {@code DbSchedulerEventScheduler} instance
     */
    protected DbSchedulerEventScheduler(Builder builder) {
        builder.validate();
        this.scheduler = Objects.requireNonNull(builder.scheduler);
        this.converter = new StoredEventConverter(Objects.requireNonNull(builder.converter));
        this.publisher = new ScheduledEventPublisher(Objects.requireNonNull(builder.eventSink),
                                                     Objects.requireNonNull(builder.unitOfWorkFactory),
                                                     builder.messageTypeResolver);
        this.useBinaryPojo = builder.useBinaryPojo;
        this.startScheduler = builder.startScheduler;
        this.stopScheduler = builder.stopScheduler;
        EntitlementManager.INSTANCE.registerAddon(LegacySupportAxoniqAddon.class);
    }

    /**
     * Instantiate a Builder to be able to create a {@code DbSchedulerEventScheduler}.
     * <p>
     * The {@code useBinaryPojo}, {@code startScheduler} and {@code stopScheduler} settings are defaulted to
     * {@code true}, and the {@link MessageTypeResolver} to an {@link AnnotationMessageTypeResolver}, as in the
     * configuration. The {@link Scheduler}, {@link Converter}, {@link EventSink} and {@link UnitOfWorkFactory} are
     * <b>hard requirements</b> and as such should be provided.
     *
     * @return a Builder to be able to create a {@code DbSchedulerEventScheduler}
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * {@inheritDoc}
     *
     * @deprecated scheduling new events through an {@code EventScheduler} is supported only to keep Axon Framework 4
     *             code running while migrating. Schedule with a scheduler of choice that publishes through the
     *             {@link org.axonframework.messaging.eventhandling.gateway.EventGateway} instead
     */
    @Override
    @Deprecated(since = "5.5.0")
    public ScheduleToken schedule(Instant triggerDateTime, Object event) {
        Objects.requireNonNull(triggerDateTime, "The trigger date time may not be null.");
        Objects.requireNonNull(event, "The event may not be null.");
        String identifier = IdentifierFactory.getInstance().generateIdentifier();
        DbSchedulerScheduleToken taskInstanceId = new DbSchedulerScheduleToken(identifier);
        try {
            TaskInstance<?> taskInstance = useBinaryPojo
                    ? binaryTaskDescriptor.instance(identifier)
                                          .data(DbSchedulerBinaryEventData.serialized(event, converter))
                                          .build()
                    : humanReadableTaskDescriptor.instance(identifier)
                                                 .data(DbSchedulerHumanReadableEventData.serialized(event, converter))
                                                 .build();
            scheduler.schedule(taskInstance, triggerDateTime);
        } catch (Exception e) {
            throw new SchedulingException("An error occurred while scheduling an event.", e);
        }
        logger.debug("Task with id: [{}] was successfully created.", identifier);
        return taskInstanceId;
    }

    /**
     * {@inheritDoc}
     *
     * @deprecated scheduling new events through an {@code EventScheduler} is supported only to keep Axon Framework 4
     *             code running while migrating. Schedule with a scheduler of choice that publishes through the
     *             {@link org.axonframework.messaging.eventhandling.gateway.EventGateway} instead
     */
    @Override
    @Deprecated(since = "5.5.0")
    public ScheduleToken schedule(Duration triggerDuration, Object event) {
        Objects.requireNonNull(triggerDuration, "The trigger duration may not be null.");
        return schedule(ClockUtils.instant().plus(triggerDuration), event);
    }

    /**
     * {@inheritDoc}
     * <p>
     * As in Axon Framework 4, cancelling an event that has already fired, or was cancelled before, fails with the
     * {@link com.github.kagkarlsson.scheduler.exceptions.TaskInstanceNotFoundException} of db-scheduler.
     */
    @Override
    public void cancelSchedule(ScheduleToken scheduleToken) {
        if (!(scheduleToken instanceof DbSchedulerScheduleToken dbSchedulerScheduleToken)) {
            throw new IllegalArgumentException("The given ScheduleToken was not provided by this scheduler.");
        }
        scheduler.cancel(dbSchedulerScheduleToken);
    }

    /**
     * Gives the {@link Task} firing events stored as {@link DbSchedulerBinaryEventData}, the data of a scheduler built
     * with {@link Builder#useBinaryPojo(boolean) useBinaryPojo} set to {@code true}, the default. Add it to the tasks
     * the {@link Scheduler} is created with.
     *
     * @param eventSchedulerSupplier a {@link Supplier} of the {@link DbSchedulerEventScheduler}, preferably one using
     *                               dependency injection, or a {@link DbSchedulerEventSchedulerSupplier} where that is
     *                               not available
     * @return a {@link Task} firing scheduled events
     */
    public static Task<DbSchedulerBinaryEventData> binaryTask(
            Supplier<DbSchedulerEventScheduler> eventSchedulerSupplier
    ) {
        return new Tasks.OneTimeTaskBuilder<>(TASK_NAME, DbSchedulerBinaryEventData.class)
                .execute((taskInstance, context) -> supplied(eventSchedulerSupplier).fire(taskInstance.getData()));
    }

    /**
     * Gives the {@link Task} firing events stored as {@link DbSchedulerHumanReadableEventData}, the data of a scheduler
     * built with {@link Builder#useBinaryPojo(boolean) useBinaryPojo} set to {@code false}. Add it to the tasks the
     * {@link Scheduler} is created with.
     *
     * @param eventSchedulerSupplier a {@link Supplier} of the {@link DbSchedulerEventScheduler}, preferably one using
     *                               dependency injection, or a {@link DbSchedulerEventSchedulerSupplier} where that is
     *                               not available
     * @return a {@link Task} firing scheduled events
     */
    public static Task<DbSchedulerHumanReadableEventData> humanReadableTask(
            Supplier<DbSchedulerEventScheduler> eventSchedulerSupplier
    ) {
        return new Tasks.OneTimeTaskBuilder<>(TASK_NAME, DbSchedulerHumanReadableEventData.class)
                .execute((taskInstance, context) -> supplied(eventSchedulerSupplier).fire(taskInstance.getData()));
    }

    private static DbSchedulerEventScheduler supplied(
            Supplier<DbSchedulerEventScheduler> eventSchedulerSupplier
    ) {
        DbSchedulerEventScheduler eventScheduler = eventSchedulerSupplier.get();
        if (eventScheduler == null) {
            throw new EventSchedulerNotSuppliedException();
        }
        return eventScheduler;
    }

    private void fire(DbSchedulerBinaryEventData data) {
        publisher.publish(data.payload(converter), data.metadata(converter));
    }

    private void fire(DbSchedulerHumanReadableEventData data) {
        publisher.publish(data.payload(converter), data.metadata(converter));
    }

    /**
     * Starts the {@link Scheduler}, unless the {@code startScheduler} setting is {@code false}, or the scheduler is
     * already started or shutting down.
     */
    public void start() {
        if (!startScheduler) {
            return;
        }
        SchedulerState state = scheduler.getSchedulerState();
        if (state.isShuttingDown()) {
            logger.warn("Scheduler is shutting down - will not attempt to start");
            return;
        }
        if (state.isStarted()) {
            logger.info("Scheduler already started - will not attempt to start again");
            return;
        }
        logger.info("Triggering scheduler start");
        scheduler.start();
    }

    /**
     * {@inheritDoc}
     * <p>
     * Stops the {@link Scheduler} once, unless the {@code stopScheduler} setting is {@code false}.
     */
    @Override
    public void shutdown() {
        if (isShutdown.compareAndSet(false, true) && stopScheduler) {
            scheduler.stop();
        }
    }

    /**
     * Builder class to instantiate a {@link DbSchedulerEventScheduler}.
     * <p>
     * The {@code useBinaryPojo}, {@code startScheduler} and {@code stopScheduler} settings are defaulted to
     * {@code true}, and the {@link MessageTypeResolver} to an {@link AnnotationMessageTypeResolver}, as in the
     * configuration. The {@link Scheduler}, {@link Converter}, {@link EventSink} and {@link UnitOfWorkFactory} are
     * <b>hard requirements</b> and as such should be provided.
     */
    public static class Builder {

        private @Nullable Scheduler scheduler;
        private @Nullable Converter converter;
        private @Nullable EventSink eventSink;
        private @Nullable UnitOfWorkFactory unitOfWorkFactory;
        private MessageTypeResolver messageTypeResolver = new AnnotationMessageTypeResolver();
        private boolean useBinaryPojo = true;
        private boolean startScheduler = true;
        private boolean stopScheduler = true;

        /**
         * Sets the {@link Scheduler} used for scheduling and triggering events. It has to know
         * {@link #binaryTask(Supplier)} or {@link #humanReadableTask(Supplier)}, matching the {@code useBinaryPojo}
         * setting: {@link #binaryTask(Supplier)} when it is {@code true}, {@link #humanReadableTask(Supplier)}
         * otherwise.
         *
         * @param scheduler a {@link Scheduler} used for scheduling and triggering events
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder scheduler(Scheduler scheduler) {
            assertNonNull(scheduler, "Scheduler may not be null");
            this.scheduler = scheduler;
            return this;
        }

        /**
         * Sets the {@link Converter} used to convert the payload and metadata of an event to and from their stored form
         * in the task data. To keep reading events scheduled by Axon Framework 4, it has to match the serializer the
         * Axon Framework 4 event scheduler used, such as a {@link org.axonframework.conversion.jackson.JacksonConverter}
         * for a {@code JacksonSerializer}. For a scheduler that Axon Framework 4's Spring Boot auto-configuration
         * built, that is the counterpart of the event serializer, the
         * {@link org.axonframework.messaging.eventhandling.conversion.EventConverter}.
         *
         * @param converter the {@link Converter} used to convert the event's payload and metadata
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder converter(Converter converter) {
            assertNonNull(converter, "Converter may not be null");
            this.converter = converter;
            return this;
        }

        /**
         * Sets the {@link EventSink} used to publish events on to, once the schedule has been met. Pass the
         * {@code EventSink} of the application's configuration, which is its event store when it has one, so that a
         * fired event is stored and handled like any other published event.
         *
         * @param eventSink the {@link EventSink} used to publish events on to, once the schedule has been met
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder eventSink(EventSink eventSink) {
            assertNonNull(eventSink, "EventSink may not be null");
            this.eventSink = eventSink;
            return this;
        }

        /**
         * Sets the {@link UnitOfWorkFactory} creating the unit of work a fired event is published in. Pass the factory
         * of the application's configuration, so that a fired event is published in the same kind of unit of work as
         * other messages: transactional if the factory is, and with a
         * {@link org.axonframework.messaging.core.unitofwork.ProcessingContext} that resolves components.
         *
         * @param unitOfWorkFactory the factory creating the unit of work a fired event is published in
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder unitOfWorkFactory(UnitOfWorkFactory unitOfWorkFactory) {
            assertNonNull(unitOfWorkFactory, "UnitOfWorkFactory may not be null");
            this.unitOfWorkFactory = unitOfWorkFactory;
            return this;
        }

        /**
         * Sets the {@link MessageTypeResolver} resolving the type of a fired event from its payload, as the stored
         * event holds no type. Pass the resolver of the application's configuration, so that a fired event gets the
         * same type as when it is published through the
         * {@link org.axonframework.messaging.eventhandling.gateway.EventGateway}. Defaults to an
         * {@link AnnotationMessageTypeResolver}, the configuration's default, which takes the name of an
         * {@link org.axonframework.messaging.eventhandling.annotation.Event @Event} payload class and the class name
         * otherwise.
         *
         * @param messageTypeResolver the {@link MessageTypeResolver} resolving the type of a fired event
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder messageTypeResolver(MessageTypeResolver messageTypeResolver) {
            assertNonNull(messageTypeResolver, "MessageTypeResolver may not be null");
            this.messageTypeResolver = messageTypeResolver;
            return this;
        }

        /**
         * Sets whether to store events as {@link DbSchedulerBinaryEventData}, optimized for size, or as
         * {@link DbSchedulerHumanReadableEventData}, optimized for readability. Defaults to {@code true}, the binary
         * form.
         *
         * @param useBinaryPojo a {@code boolean} to determine whether to use the binary form
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder useBinaryPojo(boolean useBinaryPojo) {
            this.useBinaryPojo = useBinaryPojo;
            return this;
        }

        /**
         * Sets whether {@link DbSchedulerEventScheduler#start()} starts the {@link Scheduler}, or leaves starting it to
         * the application. Defaults to {@code true}.
         *
         * @param startScheduler a {@code boolean} to determine whether to start the scheduler
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder startScheduler(boolean startScheduler) {
            this.startScheduler = startScheduler;
            return this;
        }

        /**
         * Sets whether {@link DbSchedulerEventScheduler#shutdown()} stops the {@link Scheduler}, or leaves stopping it
         * to the application. Defaults to {@code true}.
         *
         * @param stopScheduler a {@code boolean} to determine whether to stop the scheduler
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder stopScheduler(boolean stopScheduler) {
            this.stopScheduler = stopScheduler;
            return this;
        }

        /**
         * Initializes a {@link DbSchedulerEventScheduler} as specified through this Builder.
         *
         * @return a {@link DbSchedulerEventScheduler} as specified through this Builder
         */
        public DbSchedulerEventScheduler build() {
            return new DbSchedulerEventScheduler(this);
        }

        /**
         * Validates whether the fields contained in this Builder are set accordingly.
         *
         * @throws AxonConfigurationException if one field is asserted to be incorrect according to the Builder's
         *                                    specifications
         */
        protected void validate() throws AxonConfigurationException {
            assertNonNull(scheduler, "The Scheduler is a hard requirement and should be provided.");
            assertNonNull(converter, "The Converter is a hard requirement and should be provided.");
            assertNonNull(eventSink, "The EventSink is a hard requirement and should be provided.");
            assertNonNull(unitOfWorkFactory, "The UnitOfWorkFactory is a hard requirement and should be provided.");
        }
    }
}
