/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.quartz;

import org.axonframework.eventhandling.scheduling.ScheduledEventPublisher;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.quartz.Job;
import org.quartz.JobDataMap;
import org.quartz.JobDetail;
import org.quartz.JobExecutionContext;
import org.quartz.JobExecutionException;
import org.quartz.SchedulerContext;
import org.quartz.SchedulerException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Quartz {@link Job} that publishes a scheduled event when it fires. Quartz stores the jobs of the
 * {@link QuartzEventScheduler} under this class's name, which is therefore the one of Axon Framework 4.
 * <p>
 * The job reads the payload and metadata of the event from its {@link JobDataMap} through the scheduler's
 * {@link EventJobDataBinder}, and publishes them as a new event through the scheduler's publisher. Both are taken from
 * the {@link SchedulerContext}, where the {@link QuartzEventScheduler} puts them when it is created.
 * <p>
 * A failure is logged and fails the job without refiring it, as in Axon Framework 4. Quartz then deletes the job, so
 * the event is lost.
 *
 * @author Allard Buijze
 * @author Jakob Hatzl
 * @since 0.7
 */
public class FireEventJob implements Job {

    private static final Logger logger = LoggerFactory.getLogger(FireEventJob.class);

    /**
     * The key used to locate the {@link EventJobDataBinder} in the {@link SchedulerContext}.
     */
    public static final String JOB_DATA_BINDER = EventJobDataBinder.class.getName();

    /**
     * The key used to locate the publisher of fired events in the {@link SchedulerContext}.
     */
    public static final String EVENT_PUBLISHER = ScheduledEventPublisher.class.getName();

    @Override
    public void execute(JobExecutionContext context) throws JobExecutionException {
        logger.debug("Starting job to publish a scheduled event");
        JobDetail jobDetail = context.getJobDetail();

        SchedulerContext schedulerContext;
        try {
            schedulerContext = context.getScheduler().getContext();
        } catch (SchedulerException e) {
            logger.error("Exception occurred while publishing scheduled event [{}]", jobDetail.getDescription(), e);
            throw new JobExecutionException(e);
        }
        EventJobDataBinder jobDataBinder = (EventJobDataBinder) schedulerContext.get(JOB_DATA_BINDER);
        ScheduledEventPublisher publisher = (ScheduledEventPublisher) schedulerContext.get(EVENT_PUBLISHER);
        if (jobDataBinder == null || publisher == null) {
            throw new JobExecutionException(
                    "Event job [" + jobDetail.getKey() + "] fired before a QuartzEventScheduler was created for its "
                            + "scheduler, so the event cannot be published. Create the QuartzEventScheduler before "
                            + "starting the scheduler."
            );
        }

        try {
            EventJobDataBinder.ScheduledEvent event = jobDataBinder.fromJobData(jobDetail.getJobDataMap());
            EventMessage published = publisher.publish(event.payload(), event.metadata());
            if (logger.isInfoEnabled()) {
                logger.info("Job successfully executed. Scheduled Event [{}] has been published.", published.type());
            }
        } catch (Exception e) {
            logger.error("Exception occurred while publishing scheduled event [{}]", jobDetail.getDescription(), e);
            throw new JobExecutionException(e);
        }
    }
}
