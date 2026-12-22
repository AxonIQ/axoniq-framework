package probe887;

import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.jobrunr.JobRunrEventScheduler;
import org.axonframework.eventhandling.scheduling.quartz.FireEventJob;
import org.axonframework.eventhandling.scheduling.quartz.QuartzEventScheduler;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.jobrunr.jobs.filters.RetryFilter;
import org.jobrunr.jobs.states.StateName;
import org.jobrunr.scheduling.JobScheduler;
import org.jobrunr.storage.StorageProvider;
import org.junit.jupiter.api.*;
import org.quartz.JobBuilder;
import org.quartz.JobDataMap;
import org.quartz.Scheduler;
import org.quartz.TriggerBuilder;
import org.quartz.impl.matchers.GroupMatcher;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;

import java.util.UUID;

/**
 * Page, step 4: wait "until no pending events are left". A due event that can't be published, because its payload class
 * is gone. Spring Boot, default wiring.
 */
class FailedEventProbeTest {

    private static final String GONE = "com.example.RemovedEvent";

    @Test
    void jobRunr() throws Exception {
        // One retry instead of 10, so that the run takes seconds instead of hours.
        try (ConfigurableApplicationContext context = SpringApplication.run(
                RollbackProbeTest.App.class, "--axon.axonserver.enabled=false", "--db-scheduler.enabled=false",
                "--jobrunr.job-scheduler.enabled=true", "--jobrunr.background-job-server.enabled=true",
                "--jobrunr.background-job-server.poll-interval-in-seconds=5",
                "--jobrunr.jobs.default-number-of-retries=1", "--spring.main.web-application-type=none",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1")) {
            // The job Axon Framework 4 stored for a scheduled event.
            context.getBean(JobScheduler.class)
                   .<JobRunrEventScheduler>enqueue(scheduler -> scheduler.publish("{}", GONE));
            Thread.sleep(25_000);
            StorageProvider storage = context.getBean(StorageProvider.class);
            long pending = storage.countJobs(StateName.SCHEDULED) + storage.countJobs(StateName.ENQUEUED)
                    + storage.countJobs(StateName.PROCESSING);
            System.out.println("PROBE failed event, JobRunr: pending=" + pending + ", FAILED="
                                       + storage.countJobs(StateName.FAILED) + ", SUCCEEDED="
                                       + storage.countJobs(StateName.SUCCEEDED) + " (default number of retries: "
                                       + RetryFilter.DEFAULT_NBR_OF_RETRIES + ")");
        }
    }

    @Test
    void quartz() throws Exception {
        try (ConfigurableApplicationContext context = SpringApplication.run(
                RollbackProbeTest.QuartzApp.class, "--axon.axonserver.enabled=false", "--db-scheduler.enabled=false",
                "--jobrunr.job-scheduler.enabled=false", "--spring.main.web-application-type=none",
                "--spring.quartz.job-store-type=jdbc", "--spring.quartz.jdbc.initialize-schema=always",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1")) {
            JobDataMap data = new QuartzEventScheduler.DirectEventJobDataBinder(new JacksonConverter()).toJobData(
                    new GenericEventMessage(new MessageType(Order.PaymentDue.class), new Order.PaymentDue("order-1")));
            data.put(QuartzEventScheduler.DirectEventJobDataBinder.MESSAGE_TYPE, GONE);
            Scheduler quartz = context.getBean(Scheduler.class);
            quartz.scheduleJob(JobBuilder.newJob(FireEventJob.class).withIdentity("event-1", "AxonFramework-Events")
                                         .usingJobData(data).build(),
                               TriggerBuilder.newTrigger().startNow().build());
            Thread.sleep(2500);
            System.out.println("PROBE failed event, Quartz: jobs left="
                                       + quartz.getJobKeys(GroupMatcher.anyGroup()).size());
        }
    }
}
