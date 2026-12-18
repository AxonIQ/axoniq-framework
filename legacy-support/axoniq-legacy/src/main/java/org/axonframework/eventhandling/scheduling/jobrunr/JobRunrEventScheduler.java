/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.jobrunr;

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
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.annotation.AnnotationMessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventSink;
import org.jobrunr.jobs.JobId;
import org.jobrunr.scheduling.JobBuilder;
import org.jobrunr.scheduling.JobScheduler;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.axonframework.common.BuilderUtils.assertNonNull;
import static org.axonframework.deadline.jobrunr.LabelUtils.getLabel;

/**
 * An {@link EventScheduler} implementation that delegates scheduling and triggering to a JobRunr {@link JobScheduler}.
 * <p>
 * JobRunr stores each event as a call of one of the public {@code publish} methods of this class, with the stored
 * payload, its class name and, for a scheduled {@link EventMessage}, the stored metadata as {@code String} arguments.
 * The class name, the methods and their parameters are those of Axon Framework 4.13, so that events scheduled by Axon
 * Framework 4 fire here, and events scheduled here fire on Axon Framework 4 nodes sharing the JobRunr storage. The
 * payload and metadata are converted with the configured {@link Converter}, which has to match the serializer the Axon
 * Framework 4 event scheduler used. JobRunr's {@link org.jobrunr.server.JobActivator} has to provide this scheduler
 * when a job runs.
 * <p>
 * A fired event is a new {@link EventMessage}, with a new identifier and the firing time as timestamp, carrying the
 * stored payload and metadata. Its type is resolved from the payload through the configured
 * {@link MessageTypeResolver}, and it is published on the configured {@link EventSink} in a unit of work from the
 * configured {@link UnitOfWorkFactory}. A payload class that cannot be loaded, or a failing publication, fails the job,
 * which JobRunr's {@link org.jobrunr.jobs.filters.RetryFilter} then retries.
 * <p>
 * Register it as the {@link EventScheduler} component of the configuration, which then calls {@link #shutdown()} when
 * the application stops:
 * <pre>{@code
 * MessagingConfigurer.create().componentRegistry(registry -> registry.registerComponent(
 *         EventScheduler.class,
 *         config -> JobRunrEventScheduler.builder()
 *                                        .jobScheduler(jobScheduler)
 *                                        .converter(new JacksonConverter())
 *                                        .eventSink(config.getComponent(EventSink.class))
 *                                        .unitOfWorkFactory(config.getComponent(UnitOfWorkFactory.class))
 *                                        .messageTypeResolver(config.getComponent(MessageTypeResolver.class))
 *                                        .build()
 * ));
 * }</pre>
 *
 * @author Gerard Klijs
 * @author Jakob Hatzl
 * @since 4.7.0
 */
public class JobRunrEventScheduler implements EventScheduler {

    private static final Logger logger = LoggerFactory.getLogger(JobRunrEventScheduler.class);

    private final JobScheduler jobScheduler;
    private final String jobName;
    private final StoredEventConverter converter;
    private final ScheduledEventPublisher publisher;
    private final AtomicBoolean isShutdown = new AtomicBoolean(false);

    /**
     * Instantiate a {@code JobRunrEventScheduler} based on the fields contained in the {@link Builder}.
     * <p>
     * Will assert that the {@link JobScheduler}, {@link Converter}, {@link EventSink} and {@link UnitOfWorkFactory} are
     * not {@code null}, and will throw an {@link AxonConfigurationException} if any of them is {@code null}.
     *
     * @param builder the {@link Builder} used to instantiate a {@code JobRunrEventScheduler} instance
     */
    protected JobRunrEventScheduler(Builder builder) {
        builder.validate();
        this.jobScheduler = Objects.requireNonNull(builder.jobScheduler);
        this.jobName = builder.jobName;
        this.converter = new StoredEventConverter(Objects.requireNonNull(builder.converter));
        this.publisher = new ScheduledEventPublisher(Objects.requireNonNull(builder.eventSink),
                                                     Objects.requireNonNull(builder.unitOfWorkFactory),
                                                     builder.messageTypeResolver);
        EntitlementManager.INSTANCE.registerAddon(LegacySupportAxoniqAddon.class);
    }

    /**
     * Instantiate a Builder to be able to create a {@code JobRunrEventScheduler}.
     * <p>
     * The job name is defaulted to {@code AxonScheduledEvent}, and the {@link MessageTypeResolver} to an
     * {@link AnnotationMessageTypeResolver}, as in the configuration. The {@link JobScheduler}, {@link Converter},
     * {@link EventSink} and {@link UnitOfWorkFactory} are <b>hard requirements</b> and as such should be provided.
     *
     * @return a Builder to be able to create a {@code JobRunrEventScheduler}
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
        UUID jobIdentifier = UUID.randomUUID();
        try {
            JobBuilder job = JobBuilder.aJob()
                                       .withId(jobIdentifier)
                                       .withName(jobName)
                                       .withLabels(getLabel(jobName))
                                       .scheduleAt(triggerDateTime);
            if (event instanceof EventMessage eventMessage) {
                addDetailsFromEvent(job, eventMessage);
            } else {
                addDetailsFromObject(job, event);
            }
            JobId id = jobScheduler.create(job);
            logger.debug("Job with id: [{}] was successfully created.", id);
        } catch (Exception e) {
            throw new SchedulingException("An error occurred while scheduling an event.", e);
        }
        return new JobRunrScheduleToken(jobIdentifier);
    }

    private void addDetailsFromObject(JobBuilder job, Object event) {
        String serializedPayload = Objects.requireNonNull(converter.payloadToStored(event, String.class));
        String payloadClass = StoredEventConverter.typeNameOf(event);
        job.withDetails(() -> publish(serializedPayload, payloadClass));
    }

    private void addDetailsFromEvent(JobBuilder job, EventMessage eventMessage) {
        Object payload = eventMessage.payload();
        String serializedPayload = Objects.requireNonNull(converter.payloadToStored(payload, String.class));
        String payloadClass = StoredEventConverter.typeNameOf(payload);
        String serializedMetadata = Objects.requireNonNull(converter.toStored(eventMessage.metadata(), String.class));
        job.withDetails(() -> publish(serializedPayload, payloadClass, serializedMetadata));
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

    @Override
    public void cancelSchedule(ScheduleToken scheduleToken) {
        if (!(scheduleToken instanceof JobRunrScheduleToken reference)) {
            throw new IllegalArgumentException("The given ScheduleToken was not provided by this scheduler.");
        }
        jobScheduler.delete(reference.getJobIdentifier(), "Deleted via Axon EventScheduler API");
    }

    /**
     * {@inheritDoc}
     * <p>
     * Shuts down the {@link JobScheduler} once, as in Axon Framework 4, which shuts down JobRunr as a whole. Every
     * further call has no effect.
     */
    @Override
    public void shutdown() {
        if (isShutdown.compareAndSet(false, true)) {
            jobScheduler.shutdown();
        }
    }

    /**
     * Publishes a scheduled event without metadata. Invoked by JobRunr when the job of an event scheduled as a plain
     * payload fires; this method and its parameters are stored with the job, so they keep the signature of Axon
     * Framework 4.
     *
     * @param serializedPayload the stored payload of the event
     * @param payloadClass      the type name of the payload
     */
    public void publish(String serializedPayload, String payloadClass) {
        logger.debug("Invoked by JobRunr to publish a scheduled event without metadata.");
        publishStored(serializedPayload, payloadClass, null, null);
    }

    /**
     * Publishes a scheduled event with metadata. Invoked by JobRunr when the job of an event scheduled as an
     * {@link EventMessage} fires; this method and its parameters are stored with the job, so they keep the signature
     * of Axon Framework 4.
     *
     * @param serializedPayload  the stored payload of the event
     * @param payloadClass       the type name of the payload
     * @param serializedMetadata the stored metadata of the event
     */
    public void publish(String serializedPayload, String payloadClass, String serializedMetadata) {
        logger.debug("Invoked by JobRunr to publish a scheduled event with metadata.");
        publishStored(serializedPayload, payloadClass, null, serializedMetadata);
    }

    /**
     * Publishes a scheduled event without metadata, whose payload Axon Framework 4 stored with a revision. Invoked by
     * JobRunr when such a job fires; this method and its parameters are stored with the job, so they keep the
     * signature of Axon Framework 4. The revision is not used to read the payload, as in Axon Framework 4.
     *
     * @param serializedPayload the stored payload of the event
     * @param payloadClass      the type name of the payload
     * @param revision          the revision of the payload type
     */
    public void publishWithRevision(String serializedPayload, String payloadClass, String revision) {
        logger.debug("Invoked by JobRunr to publish a scheduled event without metadata.");
        publishStored(serializedPayload, payloadClass, revision, null);
    }

    /**
     * Publishes a scheduled event with metadata, whose payload Axon Framework 4 stored with a revision. Invoked by
     * JobRunr when such a job fires; this method and its parameters are stored with the job, so they keep the
     * signature of Axon Framework 4. The revision is not used to read the payload, as in Axon Framework 4.
     *
     * @param serializedPayload  the stored payload of the event
     * @param payloadClass       the type name of the payload
     * @param revision           the revision of the payload type
     * @param serializedMetadata the stored metadata of the event
     */
    public void publishWithRevision(String serializedPayload,
                                    String payloadClass,
                                    String revision,
                                    String serializedMetadata) {
        logger.debug("Invoked by JobRunr to publish a scheduled event with metadata.");
        publishStored(serializedPayload, payloadClass, revision, serializedMetadata);
    }

    private void publishStored(String serializedPayload,
                               String payloadClass,
                               @Nullable String revision,
                               @Nullable String serializedMetadata) {
        Object payload = converter.payload(payloadClass, revision, serializedPayload);
        Metadata metadata = serializedMetadata == null
                ? Metadata.emptyInstance()
                : converter.metadata(serializedMetadata);
        publisher.publish(payload, metadata);
    }

    /**
     * Builder class to instantiate a {@link JobRunrEventScheduler}.
     * <p>
     * The job name is defaulted to {@code AxonScheduledEvent}, and the {@link MessageTypeResolver} to an
     * {@link AnnotationMessageTypeResolver}, as in the configuration. The {@link JobScheduler}, {@link Converter},
     * {@link EventSink} and {@link UnitOfWorkFactory} are <b>hard requirements</b> and as such should be provided.
     */
    public static class Builder {

        private @Nullable JobScheduler jobScheduler;
        private String jobName = "AxonScheduledEvent";
        private @Nullable Converter converter;
        private @Nullable EventSink eventSink;
        private @Nullable UnitOfWorkFactory unitOfWorkFactory;
        private MessageTypeResolver messageTypeResolver = new AnnotationMessageTypeResolver();

        /**
         * Sets the {@link JobScheduler} used for scheduling and triggering purposes of the events.
         *
         * @param jobScheduler a {@link JobScheduler} used for scheduling and triggering purposes of the events
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder jobScheduler(JobScheduler jobScheduler) {
            assertNonNull(jobScheduler, "JobScheduler may not be null");
            this.jobScheduler = jobScheduler;
            return this;
        }

        /**
         * Sets the name of the jobs, and of the label they get. Defaults to {@code AxonScheduledEvent}.
         *
         * @param jobName the name of the jobs firing the events
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder jobName(String jobName) {
            assertNonNull(jobName, "JobName may not be null");
            this.jobName = jobName;
            return this;
        }

        /**
         * Sets the {@link Converter} used to convert the payload and metadata of an event to and from their stored form
         * in the job. To keep reading events scheduled by Axon Framework 4, it has to match the serializer the Axon
         * Framework 4 event scheduler used, such as a {@link org.axonframework.conversion.jackson.JacksonConverter}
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
         * Initializes a {@link JobRunrEventScheduler} as specified through this Builder.
         *
         * @return a {@link JobRunrEventScheduler} as specified through this Builder
         */
        public JobRunrEventScheduler build() {
            return new JobRunrEventScheduler(this);
        }

        /**
         * Validates whether the fields contained in this Builder are set accordingly.
         *
         * @throws AxonConfigurationException if one field is asserted to be incorrect according to the Builder's
         *                                    specifications
         */
        protected void validate() throws AxonConfigurationException {
            assertNonNull(jobScheduler, "The JobScheduler is a hard requirement and should be provided.");
            assertNonNull(converter, "The Converter is a hard requirement and should be provided.");
            assertNonNull(eventSink, "The EventSink is a hard requirement and should be provided.");
            assertNonNull(unitOfWorkFactory, "The UnitOfWorkFactory is a hard requirement and should be provided.");
        }
    }
}
