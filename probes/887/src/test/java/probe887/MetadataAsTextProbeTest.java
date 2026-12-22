package probe887;

import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.jobrunr.JobRunrEventScheduler;
import org.axonframework.eventhandling.scheduling.quartz.FireEventJob;
import org.axonframework.eventhandling.scheduling.quartz.QuartzEventScheduler;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.jobrunr.scheduling.JobScheduler;
import org.junit.jupiter.api.*;
import org.quartz.JobBuilder;
import org.quartz.JobDataMap;
import org.quartz.Scheduler;
import org.quartz.TriggerBuilder;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Page, Axon Server section: "Metadata arrives as text." The same metadata of an Axon Framework 4 event, stored by
 * JobRunr and by Quartz. Spring Boot, default wiring, and what a handler sees.
 */
class MetadataAsTextProbeTest {

    private static final String METADATA = "{\"attempt\":3,\"vip\":true,\"tags\":[\"a\",\"b\"]}";
    static final List<String> SEEN = new CopyOnWriteArrayList<>();

    static class Handler {

        @EventHandler
        public void on(Order.PaymentDue event, Metadata metadata) {
            metadata.forEach((key, value) -> SEEN.add(
                    key + "=" + value + " (" + ((Object) value).getClass().getSimpleName() + ")"));
        }
    }

    static class JobRunrApp extends RollbackProbeTest.App {

        @Bean
        Handler metadataHandler() {
            return new Handler();
        }

        @Bean
        TokenStore tokenStore() {
            return new InMemoryTokenStore();
        }
    }

    static class QuartzApp extends RollbackProbeTest.QuartzApp {

        @Bean
        Handler metadataHandler() {
            return new Handler();
        }

        @Bean
        TokenStore tokenStore() {
            return new InMemoryTokenStore();
        }
    }

    @Test
    void jobRunr() throws Exception {
        run("JobRunr", JobRunrApp.class, context -> context.getBean(JobScheduler.class).<JobRunrEventScheduler>enqueue(
                    scheduler -> scheduler.publish("{\"orderId\":\"order-1\"}", "probe887.Order$PaymentDue", METADATA)),
            "--jobrunr.job-scheduler.enabled=true", "--jobrunr.background-job-server.enabled=true",
            "--jobrunr.background-job-server.poll-interval-in-seconds=5");
    }

    @Test
    void quartz() throws Exception {
        run("Quartz", QuartzApp.class, context -> {
            JobDataMap data = new QuartzEventScheduler.DirectEventJobDataBinder(new JacksonConverter()).toJobData(
                    new GenericEventMessage(new MessageType(Order.PaymentDue.class), new Order.PaymentDue("order-1")));
            data.put(QuartzEventScheduler.DirectEventJobDataBinder.MESSAGE_METADATA,
                     (Object) METADATA.getBytes(StandardCharsets.UTF_8));
            context.getBean(Scheduler.class).scheduleJob(
                    JobBuilder.newJob(FireEventJob.class).usingJobData(data).build(),
                    TriggerBuilder.newTrigger().startNow().build());
        }, "--jobrunr.job-scheduler.enabled=false");
    }

    private interface Schedule {

        void in(ConfigurableApplicationContext context) throws Exception;
    }

    private void run(String label, Class<?> app, Schedule schedule, String... arguments) throws Exception {
        SEEN.clear();
        List<String> all = new ArrayList<>(List.of(arguments));
        all.addAll(List.of("--axon.axonserver.enabled=false", "--db-scheduler.enabled=false",
                           "--spring.main.web-application-type=none",
                           "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1"));
        try (ConfigurableApplicationContext context = SpringApplication.run(app, all.toArray(String[]::new))) {
            schedule.in(context);
            for (int i = 0; i < 60 && SEEN.size() < 3; i++) {
                Thread.sleep(250);
            }
            System.out.println("PROBE metadata, " + label + ": stored " + METADATA + ", handler gets " + SEEN);
        }
    }
}
