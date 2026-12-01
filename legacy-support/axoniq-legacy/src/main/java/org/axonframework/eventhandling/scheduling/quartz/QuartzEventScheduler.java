/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.quartz;

import io.axoniq.framework.legacy.LegacySupportAxoniqAddon;
import io.axoniq.license.entitlement.EntitlementManager;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.ClockUtils;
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
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.jspecify.annotations.Nullable;
import org.quartz.JobBuilder;
import org.quartz.JobDataMap;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.Trigger;
import org.quartz.TriggerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Date;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.axonframework.common.BuilderUtils.assertNonNull;
import static org.quartz.JobKey.jobKey;

/**
 * An {@link EventScheduler} implementation that delegates scheduling and triggering to a Quartz {@link Scheduler}.
 * <p>
 * Each event is stored as a Quartz job of the {@link FireEventJob} class, named {@code event-} followed by the
 * identifier of the scheduled event, in the {@code AxonFramework-Events} group unless
 * {@link #setGroupIdentifier(String) set} otherwise. The configured {@link EventJobDataBinder} writes the event into the
 * job's {@link JobDataMap}. The default, {@link DirectEventJobDataBinder}, keeps the layout of Axon Framework 4.13, so
 * that events scheduled by Axon Framework 4 fire here, and events scheduled here fire on Axon Framework 4 nodes sharing
 * the Quartz store. It converts the payload and metadata with the configured {@link Converter}, which has to match the
 * serializer the Axon Framework 4 event scheduler used.
 * <p>
 * A fired event is a new {@link EventMessage}, with a new identifier and the firing time as timestamp, carrying the
 * stored payload and metadata. Its type is resolved from the payload through the configured
 * {@link MessageTypeResolver}, and it is published on the configured {@link EventSink} in a unit of work from the
 * configured {@link UnitOfWorkFactory}. As in Axon Framework 4, a failure is logged and not retried: Quartz deletes the
 * job, so a payload class that cannot be loaded loses the event.
 * <p>
 * The {@link FireEventJob} finds the components it needs in the {@link Scheduler}'s context, where this scheduler puts
 * them when it is created. Create it before starting the Quartz {@code Scheduler}. Register it as the
 * {@link EventScheduler} component of the configuration, which then calls {@link #shutdown()} when the application
 * stops:
 * <pre>{@code
 * MessagingConfigurer.create().componentRegistry(registry -> registry.registerComponent(
 *         EventScheduler.class,
 *         config -> QuartzEventScheduler.builder()
 *                                       .scheduler(quartzScheduler)
 *                                       .converter(new JacksonConverter())
 *                                       .eventSink(config.getComponent(EventSink.class))
 *                                       .unitOfWorkFactory(config.getComponent(UnitOfWorkFactory.class))
 *                                       .messageTypeResolver(config.getComponent(MessageTypeResolver.class))
 *                                       .build()
 * ));
 * }</pre>
 *
 * @author Allard Buijze
 * @author Jakob Hatzl
 * @since 0.7
 */
public class QuartzEventScheduler implements EventScheduler {

    private static final Logger logger = LoggerFactory.getLogger(QuartzEventScheduler.class);

    private static final String JOB_NAME_PREFIX = "event-";
    private static final String DEFAULT_GROUP_NAME = "AxonFramework-Events";

    private final Scheduler scheduler;
    private final EventJobDataBinder jobDataBinder;
    private final MessageTypeResolver messageTypeResolver;
    private final AtomicBoolean isShutdown = new AtomicBoolean(false);

    private volatile String groupIdentifier = DEFAULT_GROUP_NAME;

    /**
     * Instantiate a {@code QuartzEventScheduler} based on the fields contained in the {@link Builder}.
     * <p>
     * Will assert that the {@link Scheduler}, {@link EventSink} and {@link UnitOfWorkFactory} are not {@code null},
     * as is the {@link Converter} when no {@link EventJobDataBinder} is set, and will throw an
     * {@link AxonConfigurationException} if any of them is {@code null}. The components the {@link FireEventJob}
     * needs are put in the Scheduler's context. If this fails, this too results in an
     * {@code AxonConfigurationException}.
     *
     * @param builder the {@link Builder} used to instantiate a {@code QuartzEventScheduler} instance
     */
    protected QuartzEventScheduler(Builder builder) {
        builder.validate();
        this.scheduler = Objects.requireNonNull(builder.scheduler);
        this.jobDataBinder = builder.jobDataBinder != null
                ? builder.jobDataBinder
                : new DirectEventJobDataBinder(Objects.requireNonNull(builder.converter));
        this.messageTypeResolver = builder.messageTypeResolver;
        ScheduledEventPublisher publisher = new ScheduledEventPublisher(Objects.requireNonNull(builder.eventSink),
                                                                        Objects.requireNonNull(
                                                                                builder.unitOfWorkFactory
                                                                        ),
                                                                        messageTypeResolver);
        try {
            scheduler.getContext().put(FireEventJob.JOB_DATA_BINDER, jobDataBinder);
            scheduler.getContext().put(FireEventJob.EVENT_PUBLISHER, publisher);
        } catch (SchedulerException e) {
            throw new AxonConfigurationException("Unable to initialize QuartzEventScheduler", e);
        }
        EntitlementManager.INSTANCE.registerAddon(LegacySupportAxoniqAddon.class);
    }

    /**
     * Instantiate a Builder to be able to create a {@code QuartzEventScheduler}.
     * <p>
     * The {@link EventJobDataBinder} is defaulted to a {@link DirectEventJobDataBinder} on the configured
     * {@link Converter}, and the {@link MessageTypeResolver} to an {@link AnnotationMessageTypeResolver}, as in the
     * configuration. The {@link Scheduler}, {@link EventSink} and {@link UnitOfWorkFactory} are <b>hard
     * requirements</b> and as such should be provided. The {@link Converter} is a hard requirement too, unless an
     * {@link EventJobDataBinder} is set.
     *
     * @return a Builder to be able to create a {@code QuartzEventScheduler}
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
        EventMessage eventMessage = event instanceof EventMessage message
                ? message
                : new GenericEventMessage(messageTypeResolver.resolveOrThrow(event), event);
        String jobIdentifier = JOB_NAME_PREFIX + eventMessage.identifier();
        String group = groupIdentifier;
        try {
            JobDetail jobDetail = buildJobDetail(eventMessage, new JobKey(jobIdentifier, group));
            scheduler.scheduleJob(jobDetail, buildTrigger(triggerDateTime, jobDetail.getKey()));
        } catch (SchedulerException e) {
            throw new SchedulingException("An error occurred while scheduling an event.", e);
        }
        return new QuartzScheduleToken(jobIdentifier, group);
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
     * Builds the Quartz {@link JobDetail} of the job that fires the given {@code event}.
     *
     * @param event  the scheduled event
     * @param jobKey the key of the job
     * @return the {@link JobDetail} of the job
     */
    protected JobDetail buildJobDetail(EventMessage event, JobKey jobKey) {
        JobDataMap jobData = jobDataBinder.toJobData(event);
        return JobBuilder.newJob(FireEventJob.class)
                         .withDescription(StoredEventConverter.typeNameOf(event.payload()))
                         .withIdentity(jobKey)
                         .usingJobData(jobData)
                         .build();
    }

    /**
     * Builds the Quartz {@link Trigger} that fires the job of the given {@code jobKey} at the given
     * {@code triggerDateTime}.
     *
     * @param triggerDateTime the moment the job fires
     * @param jobKey          the key of the job
     * @return the {@link Trigger} firing the job
     */
    protected Trigger buildTrigger(Instant triggerDateTime, JobKey jobKey) {
        return TriggerBuilder.newTrigger()
                             .forJob(jobKey)
                             .startAt(Date.from(triggerDateTime))
                             .build();
    }

    @Override
    public void cancelSchedule(ScheduleToken scheduleToken) {
        if (!(scheduleToken instanceof QuartzScheduleToken reference)) {
            throw new IllegalArgumentException("The given ScheduleToken was not provided by this scheduler.");
        }
        try {
            if (!scheduler.deleteJob(jobKey(reference.getJobIdentifier(), reference.getGroupIdentifier()))) {
                logger.warn("The job belonging to this token could not be deleted.");
            }
        } catch (SchedulerException e) {
            throw new SchedulingException("An error occurred while cancelling a timer for a saga", e);
        }
    }

    /**
     * Sets the group identifier to use when scheduling jobs with Quartz. Defaults to {@code AxonFramework-Events}.
     *
     * @param groupIdentifier the group identifier to use when scheduling jobs with Quartz
     */
    public void setGroupIdentifier(String groupIdentifier) {
        this.groupIdentifier = Objects.requireNonNull(groupIdentifier, "The group identifier may not be null.");
    }

    /**
     * {@inheritDoc}
     * <p>
     * Shuts down the {@link Scheduler} once, waiting for running jobs to complete, as in Axon Framework 4. Every
     * further call has no effect, as not every {@code Scheduler} implementation allows a repeated shutdown.
     */
    @Override
    public void shutdown() {
        if (!isShutdown.compareAndSet(false, true)) {
            return;
        }
        try {
            scheduler.shutdown(true);
        } catch (SchedulerException e) {
            throw new SchedulingException("An error occurred while trying to shutdown the event scheduler", e);
        }
    }

    /**
     * Binds a scheduled event to a {@link JobDataMap} in the layout of Axon Framework 4.13's default binder.
     * <p>
     * The {@code JobDataMap} holds the event's identifier, its timestamp as an ISO-8601 string, the stored payload as
     * {@code byte[]} with the payload's class name and a {@code null} revision, and the stored metadata as
     * {@code byte[]}. The payload and metadata are converted with the given {@link Converter}, in the form in which
     * the matching Axon Framework 4 serializer stored them. The stored identifier and timestamp are not read back, as
     * a fired event is a new event.
     */
    public static class DirectEventJobDataBinder implements EventJobDataBinder {

        /**
         * The key of the event's identifier in the {@link JobDataMap}.
         */
        public static final String MESSAGE_ID = "axon-message-id";
        /**
         * The key of the event's timestamp in the {@link JobDataMap}.
         */
        public static final String MESSAGE_TIMESTAMP = "axon-message-timestamp";
        /**
         * The key of the event's stored payload in the {@link JobDataMap}.
         */
        public static final String SERIALIZED_MESSAGE_PAYLOAD = "axon-serialized-message-payload";
        /**
         * The key of the type name of the event's payload in the {@link JobDataMap}.
         */
        public static final String MESSAGE_TYPE = "axon-message-type";
        /**
         * The key of the revision of the event's payload type in the {@link JobDataMap}.
         */
        public static final String MESSAGE_REVISION = "axon-message-revision";
        /**
         * The key of the event's stored metadata in the {@link JobDataMap}.
         */
        public static final String MESSAGE_METADATA = "axon-metadata";

        private final StoredEventConverter converter;

        /**
         * Creates a {@code DirectEventJobDataBinder} converting the payload and metadata with the given
         * {@code converter}.
         *
         * @param converter the converter matching the serializer the Axon Framework 4 event scheduler used
         */
        public DirectEventJobDataBinder(Converter converter) {
            this.converter = new StoredEventConverter(converter);
        }

        @Override
        public JobDataMap toJobData(EventMessage event) {
            JobDataMap jobData = new JobDataMap();
            jobData.put(MESSAGE_ID, event.identifier());
            jobData.put(MESSAGE_TIMESTAMP, event.timestamp().toString());
            Object payload = event.payload();
            jobData.put(SERIALIZED_MESSAGE_PAYLOAD, (Object) converter.payloadToStored(payload, byte[].class));
            jobData.put(MESSAGE_TYPE, StoredEventConverter.typeNameOf(payload));
            jobData.put(MESSAGE_REVISION, (String) null);
            jobData.put(MESSAGE_METADATA, (Object) converter.toStored(event.metadata(), byte[].class));
            return jobData;
        }

        @Override
        public ScheduledEvent fromJobData(JobDataMap jobData) {
            Object payload = converter.payload((String) jobData.get(MESSAGE_TYPE),
                                               (String) jobData.get(MESSAGE_REVISION),
                                               jobData.get(SERIALIZED_MESSAGE_PAYLOAD));
            return new ScheduledEvent(payload, converter.metadata(jobData.get(MESSAGE_METADATA)));
        }
    }

    /**
     * Builder class to instantiate a {@link QuartzEventScheduler}.
     * <p>
     * The {@link EventJobDataBinder} is defaulted to a {@link DirectEventJobDataBinder} on the configured
     * {@link Converter}, and the {@link MessageTypeResolver} to an {@link AnnotationMessageTypeResolver}, as in the
     * configuration. The {@link Scheduler}, {@link EventSink} and {@link UnitOfWorkFactory} are <b>hard
     * requirements</b> and as such should be provided. The {@link Converter} is a hard requirement too, unless an
     * {@link EventJobDataBinder} is set.
     */
    public static class Builder {

        private @Nullable Scheduler scheduler;
        private @Nullable Converter converter;
        private @Nullable EventSink eventSink;
        private @Nullable UnitOfWorkFactory unitOfWorkFactory;
        private MessageTypeResolver messageTypeResolver = new AnnotationMessageTypeResolver();
        private @Nullable EventJobDataBinder jobDataBinder;

        /**
         * Sets the {@link Scheduler} used for scheduling and triggering purposes of the events.
         *
         * @param scheduler a {@link Scheduler} used for scheduling and triggering purposes of the events
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder scheduler(Scheduler scheduler) {
            assertNonNull(scheduler, "Scheduler may not be null");
            this.scheduler = scheduler;
            return this;
        }

        /**
         * Sets the {@link Converter} the default {@link DirectEventJobDataBinder} converts the payload and metadata of
         * an event with. To keep reading events scheduled by Axon Framework 4, it has to match the serializer the Axon
         * Framework 4 event scheduler used. Axon Framework 4's {@code QuartzEventScheduler} defaulted to an
         * {@code XStreamSerializer}, whose counterpart is the
         * {@link org.axonframework.conversion.xstream.XStreamConverter}. Not used, and thus not required, when an
         * {@link #jobDataBinder(EventJobDataBinder) EventJobDataBinder} is set.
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
         * Sets the {@link EventJobDataBinder} writing events into the {@link JobDataMap} of their jobs, and reading
         * them back. Defaults to a {@link DirectEventJobDataBinder} on the configured {@link Converter}. Set it to the
         * Axon Framework 5 version of a binder an Axon Framework 4 application used, to keep firing the events stored
         * in its layout. A {@link Converter} is not needed then.
         *
         * @param jobDataBinder the {@link EventJobDataBinder} binding events to the data of their jobs
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder jobDataBinder(EventJobDataBinder jobDataBinder) {
            assertNonNull(jobDataBinder, "EventJobDataBinder may not be null");
            this.jobDataBinder = jobDataBinder;
            return this;
        }

        /**
         * Initializes a {@link QuartzEventScheduler} as specified through this Builder.
         *
         * @return a {@link QuartzEventScheduler} as specified through this Builder
         */
        public QuartzEventScheduler build() {
            return new QuartzEventScheduler(this);
        }

        /**
         * Validates whether the fields contained in this Builder are set accordingly.
         *
         * @throws AxonConfigurationException if one field is asserted to be incorrect according to the Builder's
         *                                    specifications
         */
        protected void validate() throws AxonConfigurationException {
            assertNonNull(scheduler, "The Scheduler is a hard requirement and should be provided.");
            if (jobDataBinder == null) {
                assertNonNull(converter,
                              "The Converter is a hard requirement when no EventJobDataBinder is provided.");
            }
            assertNonNull(eventSink, "The EventSink is a hard requirement and should be provided.");
            assertNonNull(unitOfWorkFactory, "The UnitOfWorkFactory is a hard requirement and should be provided.");
        }
    }
}
