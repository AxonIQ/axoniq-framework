package probe887;

import com.github.kagkarlsson.scheduler.Scheduler;
import io.axoniq.framework.axonserver.connector.api.AxonServerConnectionManager;
import org.axonframework.axonserver.connector.event.axon.AxonServerEventScheduler;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.dbscheduler.DbSchedulerEventScheduler;
import org.axonframework.eventhandling.scheduling.dbscheduler.DbSchedulerScheduleToken;
import org.axonframework.eventhandling.scheduling.java.SimpleScheduleToken;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;

import java.util.Arrays;

/**
 * Page, db-scheduler section: with the Axon Server event scheduler picked, "define a DbSchedulerEventScheduler bean".
 * No Axon Server runs here: the probe only looks at the beans and at the scheduler handlers get.
 */
class TwoSchedulersProbeTest {

    @EnableAutoConfiguration
    static class App {
    }

    static class DbSchedulerBean {

        @Bean
        DbSchedulerEventScheduler dbSchedulerEventScheduler(Scheduler scheduler, Configuration configuration,
                                                            EventConverter converter) {
            return DbSchedulerEventScheduler.builder().scheduler(scheduler).converter(converter)
                    .eventSink(configuration.getComponent(EventSink.class))
                    .unitOfWorkFactory(configuration.getComponent(UnitOfWorkFactory.class))
                    .messageTypeResolver(configuration.getComponent(MessageTypeResolver.class))
                    .startScheduler(false).stopScheduler(false).build();
        }
    }

    static class AxonServerBean {

        @Bean
        AxonServerEventScheduler axonServerEventScheduler(Configuration configuration, EventConverter converter) {
            return AxonServerEventScheduler.builder().converter(converter)
                    .connectionManager(configuration.getComponent(AxonServerConnectionManager.class)).build();
        }
    }

    static class PrimaryAxonServerBean {

        @Bean
        @Primary
        AxonServerEventScheduler axonServerEventScheduler(Configuration configuration, EventConverter converter) {
            return new AxonServerBean().axonServerEventScheduler(configuration, converter);
        }
    }

    private final ApplicationContextRunner runner = new ApplicationContextRunner().withPropertyValues(
            "axon.axonserver.servers=localhost:1", "jobrunr.job-scheduler.enabled=false",
            "db-scheduler.enabled=true", "spring.sql.init.mode=always",
            "spring.sql.init.schema-locations=classpath:db-scheduler.sql", "spring.lifecycle.timeout-per-shutdown-phase=1s",
            "spring.datasource.url=jdbc:h2:mem:${random.uuid};DB_CLOSE_DELAY=-1", "spring.quartz.auto-startup=false");

    @Test
    void beans() {
        show("nothing defined", App.class);
        show("DbSchedulerEventScheduler bean defined", App.class, DbSchedulerBean.class);
        show("both beans defined", App.class, DbSchedulerBean.class, AxonServerBean.class);
        show("both, Axon Server @Primary", App.class, DbSchedulerBean.class, PrimaryAxonServerBean.class);
    }

    private static DbSchedulerScheduleToken dbSchedulerToken(Scheduler scheduler) {
        String id = java.util.UUID.randomUUID().toString();
        scheduler.schedule(DbSchedulerEventScheduler.binaryTask(() -> null).instance(id),
                           java.time.Instant.now().plusSeconds(3600));
        return new DbSchedulerScheduleToken(id);
    }

    private void show(String label, Class<?>... classes) {
        runner.withUserConfiguration(classes).run(context -> {
            if (context.getStartupFailure() != null) {
                System.out.println("PROBE beans " + label + " -> startup: "
                                           + context.getStartupFailure().getMessage().lines().findFirst().orElse(""));
                return;
            }
            System.out.println("PROBE beans " + label + " -> "
                                       + Arrays.toString(context.getBeanNamesForType(EventScheduler.class)));
            System.out.println("PROBE beans " + label + " handler parameter -> " + Probe.outcome(() ->
                    System.out.println("PROBE beans " + label + " component = " + context.getBean(Configuration.class)
                            .getComponent(EventScheduler.class).getClass().getSimpleName())));
            System.out.println("PROBE beans " + label + " cancel with an Axon Server token -> " + Probe.outcome(() ->
                    context.getBean(Configuration.class).getComponent(EventScheduler.class)
                           .cancelSchedule(new SimpleScheduleToken("token"))));
            // A handler parameter of this type resolves to the same component.
            System.out.println("PROBE beans " + label + " cancel with a db-scheduler token: EventScheduler -> "
                                       + Probe.outcome(() -> context.getBean(Configuration.class)
                    .getComponent(EventScheduler.class).cancelSchedule(dbSchedulerToken(context.getBean(Scheduler.class))))
                                       + "; DbSchedulerEventScheduler -> "
                                       + Probe.outcome(() -> context.getBean(Configuration.class)
                    .getComponent(DbSchedulerEventScheduler.class)
                    .cancelSchedule(dbSchedulerToken(context.getBean(Scheduler.class)))));
        });
    }
}
