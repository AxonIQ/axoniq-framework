package probe887;

import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.quartz.FireEventJob;
import org.axonframework.eventhandling.scheduling.quartz.QuartzEventScheduler;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.junit.jupiter.api.*;
import org.quartz.JobBuilder;
import org.quartz.Scheduler;
import org.quartz.TriggerBuilder;
import org.quartz.impl.matchers.GroupMatcher;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;

import java.util.UUID;

/**
 * Page, step 1: "Add the axoniq-legacy dependency", with the EventScheduler bean for Quartz described later as something
 * you define "to use one of them". Spring Boot, JDBC job store, axoniq-legacy present, no QuartzEventScheduler bean.
 */
class QuartzWithoutBeanProbeTest {

    @EnableAutoConfiguration
    static class App {
    }

    @Test
    void aDueJobOfAxonFramework4() throws Exception {
        try (ConfigurableApplicationContext context = SpringApplication.run(
                App.class, "--axon.axonserver.enabled=false", "--db-scheduler.enabled=false",
                "--jobrunr.job-scheduler.enabled=false", "--spring.main.web-application-type=none",
                "--spring.quartz.job-store-type=jdbc", "--spring.quartz.jdbc.initialize-schema=always",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1")) {
            Scheduler quartz = context.getBean(Scheduler.class);
            quartz.scheduleJob(
                    JobBuilder.newJob(FireEventJob.class).withIdentity("event-1", "AxonFramework-Events").usingJobData(
                            new QuartzEventScheduler.DirectEventJobDataBinder(new JacksonConverter()).toJobData(
                                    new GenericEventMessage(new MessageType(Order.PaymentDue.class),
                                                            new Order.PaymentDue("order-1")))).build(),
                    TriggerBuilder.newTrigger().startNow().build());
            Thread.sleep(2500);
            System.out.println("PROBE Quartz with axoniq-legacy but no QuartzEventScheduler bean -> jobs left="
                                       + quartz.getJobKeys(GroupMatcher.anyGroup()).size() + " (event not published)");
        }
    }
}
