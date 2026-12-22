package probe887;

import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.java.SimpleEventScheduler;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventBus;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.junit.jupiter.api.*;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;

/**
 * Under which name does an event scheduler fire an event? Spring Boot, default wiring, with and without a custom
 * MessageTypeResolver bean. MessageTypeResolverProbeTest covers the Axon Server event scheduler.
 */
class SchedulerEventNameProbeTest {

    static class SimpleApp extends RollbackProbeTest.App {

        @Bean
        EventScheduler eventScheduler(Configuration configuration) {
            return SimpleEventScheduler.builder()
                                       .scheduledExecutorService(Executors.newSingleThreadScheduledExecutor())
                                       .eventSink(configuration.getComponent(EventSink.class))
                                       .unitOfWorkFactory(configuration.getComponent(UnitOfWorkFactory.class))
                                       .messageTypeResolver(configuration.getComponent(MessageTypeResolver.class))
                                       .build();
        }
    }

    @Test
    void simple() throws Exception {
        run(SimpleApp.class, "--db-scheduler.enabled=false", "--jobrunr.job-scheduler.enabled=false");
    }

    @Test
    void quartz() throws Exception {
        run(RollbackProbeTest.QuartzApp.class, "--db-scheduler.enabled=false",
            "--jobrunr.job-scheduler.enabled=false");
    }

    @Test
    void jobRunr() throws Exception {
        run(RollbackProbeTest.App.class, "--db-scheduler.enabled=false", "--jobrunr.job-scheduler.enabled=true",
            "--jobrunr.background-job-server.enabled=true",
            "--jobrunr.background-job-server.poll-interval-in-seconds=5");
    }

    @Test
    void dbScheduler() throws Exception {
        run(RollbackProbeTest.App.class, "--db-scheduler.enabled=true", "--jobrunr.job-scheduler.enabled=false",
            "--db-scheduler.polling-interval=1s", "--spring.sql.init.mode=always",
            "--spring.sql.init.schema-locations=classpath:db-scheduler.sql");
    }

    private void run(Class<?> app, String... arguments) throws Exception {
        run("default resolver", arguments, app);
        run("custom resolver", arguments, app, MessageTypeResolverProbeTest.CustomResolver.class);
    }

    private void run(String label, String[] arguments, Class<?>... classes) throws Exception {
        List<String> all = new ArrayList<>(List.of(arguments));
        all.addAll(List.of("--axon.axonserver.enabled=false", "--spring.main.web-application-type=none",
                           "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1"));
        Map<String, String> names = java.util.Collections.synchronizedMap(new TreeMap<>());
        try (ConfigurableApplicationContext context = new SpringApplication(classes).run(all.toArray(String[]::new))) {
            context.getBean(Configuration.class).getComponent(EventBus.class).subscribe((events, processing) -> {
                events.forEach(event -> names.put(id(event.payload()), event.type().name()));
                return CompletableFuture.completedFuture(null);
            });
            EventScheduler scheduler = context.getBean(EventScheduler.class);
            Duration soon = Duration.ofMillis(300);
            scheduler.schedule(soon, new PaymentReminder("top-level"));
            scheduler.schedule(soon, new PaymentDueNamed("top-level @Event"));
            scheduler.schedule(soon, new Order.PaymentDue("nested"));
            scheduler.schedule(soon, new GenericEventMessage(new MessageType("explicit", "Name", "1.0.0"),
                                                             new PaymentReminder("EventMessage of type explicit.Name")));
            for (int i = 0; i < 60 && names.size() < 4; i++) {
                Thread.sleep(250);
            }
            System.out.println("PROBE fired name [" + scheduler.getClass().getSimpleName() + ", " + label + "] " + names);
        }
    }

    private static String id(Object payload) {
        return payload instanceof PaymentReminder reminder ? reminder.getOrderId()
                : payload instanceof PaymentDueNamed named ? named.orderId() : ((Order.PaymentDue) payload).orderId();
    }
}
