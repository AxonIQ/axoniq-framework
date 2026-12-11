/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.quartz;

import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.jspecify.annotations.Nullable;
import org.quartz.JobDataMap;

import java.util.Objects;

/**
 * Binds a scheduled event to the {@link JobDataMap} of the Quartz job that fires it, and back.
 * <p>
 * Every node sharing a Quartz store fires a job with the binder it is configured with, so nodes of Axon Framework 4
 * and Axon Framework 5 fire each other's jobs only when their binders read and write the same layout. The default,
 * {@link QuartzEventScheduler.DirectEventJobDataBinder}, writes the layout of Axon Framework 4's default binder. An
 * application with a binder of its own for Axon Framework 4 implements this interface with the same layout, and sets
 * it with {@link QuartzEventScheduler.Builder#jobDataBinder(EventJobDataBinder)}.
 * <p>
 * The stored layout holds no message type, so this binder reads back only the payload and metadata of the event. The
 * {@link FireEventJob} publishes them as a new event, whose type it resolves from the payload.
 */
public interface EventJobDataBinder {

    /**
     * Writes the given scheduled {@code event} into a new {@link JobDataMap}.
     *
     * @param event the scheduled event, which wraps the scheduled payload if no {@link EventMessage} was scheduled
     * @return the {@link JobDataMap} holding the given event
     */
    JobDataMap toJobData(EventMessage event);

    /**
     * Reads the payload and metadata of a scheduled event back from the given {@code jobData}.
     *
     * @param jobData the {@link JobDataMap} of the job firing the event
     * @return the payload and metadata of the scheduled event
     */
    ScheduledEvent fromJobData(JobDataMap jobData);

    /**
     * The payload and metadata of a scheduled event, as stored in a Quartz job.
     *
     * @param payload  the payload of the scheduled event, {@code null} if none was stored
     * @param metadata the metadata of the scheduled event
     */
    record ScheduledEvent(@Nullable Object payload, Metadata metadata) {

        /**
         * Creates the payload and metadata of a scheduled event.
         *
         * @param payload  the payload of the scheduled event, {@code null} if none was stored
         * @param metadata the metadata of the scheduled event
         */
        public ScheduledEvent {
            Objects.requireNonNull(metadata, "The metadata may not be null.");
        }
    }
}
