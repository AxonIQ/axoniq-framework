package probe887;

import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.quartz.QuartzEventScheduler;
import org.axonframework.messaging.commandhandling.annotation.CommandHandler;
import org.axonframework.messaging.commandhandling.gateway.CommandGateway;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.junit.jupiter.api.*;
import org.quartz.Scheduler;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * Page: "Scheduling takes effect immediately ... If the handler that schedules an event fails and rolls back, the event
 * stays scheduled." Plain Spring Boot applications with one DataSource. The handler schedules an event and then fails.
 */
class RollbackProbeTest {

    record ScheduleAndFail(boolean fail) {
    }

    record PaymentDue(String orderId) {
    }

    static class Handler {

        @CommandHandler
        public void handle(ScheduleAndFail command, EventScheduler eventScheduler) {
            eventScheduler.schedule(Duration.ofDays(1), new PaymentDue("order-1"));
            if (command.fail()) {
                throw new IllegalStateException("handler fails after scheduling");
            }
        }
    }

    @EnableAutoConfiguration
    static class App {

        @Bean
        Handler handler() {
            return new Handler();
        }
    }

    /** The page's Quartz sample. */
    static class QuartzApp extends App {

        @Bean
        public EventScheduler eventScheduler(Scheduler scheduler, Configuration configuration,
                                             EventConverter eventConverter) {
            return QuartzEventScheduler.builder()
                                       .scheduler(scheduler)
                                       .converter(eventConverter)
                                       .eventSink(configuration.getComponent(EventSink.class))
                                       .unitOfWorkFactory(configuration.getComponent(UnitOfWorkFactory.class))
                                       .messageTypeResolver(configuration.getComponent(MessageTypeResolver.class))
                                       .build();
        }
    }

    @Test
    void dbScheduler() {
        run(App.class, "scheduled_tasks where task_name='AxonScheduledEvent'",
            "--db-scheduler.enabled=true", "--jobrunr.job-scheduler.enabled=false",
            "--spring.sql.init.mode=always", "--spring.sql.init.schema-locations=classpath:db-scheduler.sql");
    }

    @Test
    void jobRunr() {
        run(App.class, "jobrunr_jobs where state='SCHEDULED'",
            "--db-scheduler.enabled=false", "--jobrunr.job-scheduler.enabled=true");
    }

    @Test
    void quartzWithTheJdbcJobStore() {
        run(QuartzApp.class, "QRTZ_JOB_DETAILS",
            "--db-scheduler.enabled=false", "--jobrunr.job-scheduler.enabled=false",
            "--spring.quartz.job-store-type=jdbc", "--spring.quartz.jdbc.initialize-schema=always");
    }

    private void run(Class<?> app, String table, String... arguments) {
        List<String> all = new ArrayList<>(List.of(arguments));
        all.add("--axon.axonserver.enabled=false");
        all.add("--spring.main.web-application-type=none");
        all.add("--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (ConfigurableApplicationContext context = SpringApplication.run(app, all.toArray(String[]::new))) {
            JdbcTemplate jdbc = context.getBean(JdbcTemplate.class);
            CommandGateway commands = context.getBean(CommandGateway.class);
            String scheduler = context.getBean(EventScheduler.class).getClass().getSimpleName();
            String failed = Probe.outcome(() -> commands.sendAndWait(new ScheduleAndFail(true)));
            Integer afterRollback = jdbc.queryForObject("select count(*) from " + table, Integer.class);
            String succeeded = Probe.outcome(() -> commands.sendAndWait(new ScheduleAndFail(false)));
            Integer afterCommit = jdbc.queryForObject("select count(*) from " + table, Integer.class);
            System.out.println("PROBE rollback " + scheduler + ": failing handler [" + failed + "] leaves "
                                       + afterRollback + " scheduled; succeeding handler [" + succeeded + "] leaves "
                                       + afterCommit);
        }
    }
}
