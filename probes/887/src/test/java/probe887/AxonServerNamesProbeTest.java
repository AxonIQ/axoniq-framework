package probe887;

import io.axoniq.framework.axonserver.connector.api.AxonServerConnectionManager;
import io.axoniq.framework.axonserver.connector.event.AggregateBasedAxonServerEventStorageEngine;
import io.axoniq.framework.messaging.transformation.events.EventTransformation;
import io.axoniq.framework.messaging.transformation.events.EventTransformerChain;
import io.axoniq.framework.testcontainer.AxonServerContainer;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.axonframework.messaging.eventhandling.gateway.EventGateway;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.modelling.saga.SagaEventHandler;
import org.axonframework.modelling.saga.StartSaga;
import org.axonframework.modelling.saga.repository.SagaStore;
import org.axonframework.modelling.saga.repository.inmemory.InMemorySagaStore;
import org.axonframework.spring.stereotype.Saga;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Page, Axon Server section: which handlers get an event that Axon Server fired, with and without the advised remedies.
 * Spring Boot application, default wiring; the scheduler is the auto-configured one.
 */
public class AxonServerNamesProbeTest {

    static final Set<String> SEEN = ConcurrentHashMap.newKeySet();
    private AxonServerContainer server;

    static class Handler {

        @EventHandler
        public void on(PaymentDueNamed event) {
            SEEN.add("handler " + event.orderId());
        }

        @EventHandler
        public void on(Order.PaymentDue event) {
            SEEN.add("handler " + event.orderId());
        }

        @EventHandler
        public void on(Order.PaymentDueRenamed event) {
            SEEN.add("handler " + event.orderId());
        }

        // The remedy the review proposes: a second method that subscribes to the name Axon Server fires the event under.
        @EventHandler(eventName = "probe887.PaymentDueNamed")
        public void onFired(PaymentDueNamed event) {
            SEEN.add("eventName " + event.orderId());
        }

        @EventHandler(eventName = "probe887.Order$PaymentDue")
        public void onFired(Order.PaymentDue event) {
            SEEN.add("eventName " + event.orderId());
        }
    }

    @Saga
    public static class ReminderSaga {

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(PaymentDueNamed event) {
            SEEN.add("saga " + event.orderId());
        }

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(Order.PaymentDue event) {
            SEEN.add("saga " + event.orderId());
        }

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(Order.PaymentDueRenamed event) {
            SEEN.add("saga " + event.orderId());
        }
    }

    @EnableAutoConfiguration
    @Import(ReminderSaga.class)
    static class App {

        @Bean
        Handler handler() {
            return new Handler();
        }

        @Bean
        TokenStore tokenStore() {
            return new InMemoryTokenStore();
        }

        @Bean
        SagaStore<Object> sagaStore() {
            return new InMemorySagaStore();
        }
    }

    static class AggregateBased {

        @Bean
        EventStorageEngine eventStorageEngine(AxonServerConnectionManager connections, EventConverter converter) {
            return new AggregateBasedAxonServerEventStorageEngine(connections.getConnection(), converter);
        }
    }

    /** The page's advice: give the fired events their Axon Framework 5 name. */
    static class Transformation {

        @Bean
        EventTransformerChain eventTransformerChain() {
            return EventTransformerChain.builder()
                    .register(EventTransformation.rename(new MessageType("probe887.PaymentDueNamed", "0.0.0"),
                                                         new MessageType("billing.PaymentDue", "0.0.1")))
                    .register(EventTransformation.rename(new MessageType("probe887.Order$PaymentDue", "0.0.0"),
                                                         new MessageType("probe887.PaymentDue", "0.0.1")))
                    .build();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"aggregate", "dcb"})
    void whoGetsTheFiredEvent(String kind) throws Exception {
        // An unlicensed Axon Server has the default context only, so each kind of context gets its own server.
        server = new AxonServerContainer(System.getProperty("axonserver.image", "axoniq/axonserver:2026.1.7"))
                .withAxonServerHostname("localhost").withAxonServerName("axonserver")
                .withDevMode(true).withDcbContext(kind.equals("dcb"));
        server.start();
        try {
            run(kind, false);
            run(kind, true);
        } finally {
            server.stop();
        }
    }

    private void run(String kind, boolean transformation) throws Exception {
        SEEN.clear();
        List<Class<?>> classes = new java.util.ArrayList<>(List.of(App.class));
        if (kind.equals("aggregate")) {
            classes.add(AggregateBased.class);
        }
        if (transformation) {
            classes.add(Transformation.class);
        }
        SpringApplication application = new SpringApplication(classes.toArray(Class[]::new));
        try (ConfigurableApplicationContext context = application.run(
                "--axon.axonserver.servers=" + server.getHost() + ":" + server.getGrpcPort(),
                "--spring.autoconfigure.exclude=com.github.kagkarlsson.scheduler.boot.autoconfigure."
                        + "DbSchedulerAutoConfiguration",
                "--db-scheduler.enabled=false", "--jobrunr.job-scheduler.enabled=false",
                "--spring.main.allow-bean-definition-overriding=true",
                "--spring.main.web-application-type=none")) {
            EventScheduler scheduler = context.getBean(EventScheduler.class);
            Thread.sleep(3000);
            Duration soon = Duration.ofSeconds(1);
            ScheduleToken token = scheduler.schedule(soon, new PaymentDueNamed("top-level-@Event/fired"));
            scheduler.schedule(soon, new Order.PaymentDue("nested/fired"));
            scheduler.schedule(soon, new Order.PaymentDueRenamed("nested-@Event-class-name/fired"));
            EventGateway gateway = context.getBean(EventGateway.class);
            gateway.publish(null, new PaymentDueNamed("top-level-@Event/published"),
                            new Order.PaymentDue("nested/published"),
                            new Order.PaymentDueRenamed("nested-@Event-class-name/published"));
            Thread.sleep(6000);
            String label = "PROBE names [" + kind + ", " + scheduler.getClass().getSimpleName()
                    + (transformation ? ", transformation" : "") + "] ";
            for (String event : List.of("top-level-@Event", "nested", "nested-@Event-class-name")) {
                for (String how : List.of("fired", "published")) {
                    System.out.println(label + event + "/" + how + ": handler="
                                               + SEEN.contains("handler " + event + "/" + how) + " eventNameHandler="
                                               + SEEN.contains("eventName " + event + "/" + how) + " saga="
                                               + SEEN.contains("saga " + event + "/" + how));
                }
            }
            System.out.println(label + "cancel after firing -> " + Probe.outcome(() -> scheduler.cancelSchedule(token)));
        }
    }
}
