package probe887;

import io.axoniq.framework.testcontainer.AxonServerContainer;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.annotation.AnnotationMessageTypeResolver;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.gateway.EventGateway;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.modelling.saga.SagaEventHandler;
import org.axonframework.modelling.saga.StartSaga;
import org.axonframework.modelling.saga.metamodel.AnnotationSagaMetaModelFactory;
import org.axonframework.modelling.saga.repository.SagaStore;
import org.axonframework.modelling.saga.repository.inmemory.InMemorySagaStore;
import org.axonframework.spring.stereotype.Saga;
import org.junit.jupiter.api.*;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Do event handlers and sagas subscribe under the name the configured MessageTypeResolver gives a payload class? Spring
 * Boot with Axon Server, default wiring; the custom resolver is a plain bean. With -Psaga-resolver-fix, a patched
 * AnnotationSagaMetaModelFactory that uses the configured resolver replaces the one of axoniq-legacy.
 */
public class MessageTypeResolverProbeTest {

    static final Set<String> HANDLER = ConcurrentHashMap.newKeySet();
    static final Set<String> SAGA = ConcurrentHashMap.newKeySet();
    static final Map<String, String> NAMES = new ConcurrentHashMap<>();

    /** Puts every payload class in one fixed namespace. */
    static class FixedNamespaceResolver implements MessageTypeResolver {

        @Override
        public Optional<MessageType> resolve(Class<?> payloadType) {
            return Optional.of(new MessageType("custom", payloadType.getSimpleName(), "1.0.0"));
        }
    }

    static class Handler {

        @EventHandler
        public void on(PaymentReminder event, EventMessage message) {
            handled(event.getOrderId(), message);
        }

        @EventHandler
        public void on(PaymentDueNamed event, EventMessage message) {
            handled(event.orderId(), message);
        }

        @EventHandler
        public void on(Order.PaymentDue event, EventMessage message) {
            handled(event.orderId(), message);
        }

        private static void handled(String id, EventMessage message) {
            HANDLER.add(id);
            NAMES.put(id, message.type().name());
        }
    }

    /** Only records the name of events the handlers above don't subscribe to: the Java class name. */
    static class ClassNameListener {

        @EventHandler(eventName = "probe887.PaymentReminder")
        public void reminder(PaymentReminder event, EventMessage message) {
            NAMES.put(event.getOrderId(), message.type().name());
        }

        @EventHandler(eventName = "probe887.PaymentDueNamed")
        public void named(PaymentDueNamed event, EventMessage message) {
            NAMES.put(event.orderId(), message.type().name());
        }

        @EventHandler(eventName = "probe887.Order$PaymentDue")
        public void nested(Order.PaymentDue event, EventMessage message) {
            NAMES.put(event.orderId(), message.type().name());
        }
    }

    @Saga
    public static class ReminderSaga {

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(PaymentReminder event) {
            SAGA.add(event.getOrderId());
        }

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(PaymentDueNamed event) {
            SAGA.add(event.orderId());
        }

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(Order.PaymentDue event) {
            SAGA.add(event.orderId());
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
        ClassNameListener classNameListener() {
            return new ClassNameListener();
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

    static class CustomResolver {

        @Bean
        MessageTypeResolver messageTypeResolver() {
            return new FixedNamespaceResolver();
        }
    }

    @Test
    void withoutACustomResolver() throws Exception {
        run("default resolver", new AnnotationMessageTypeResolver(), App.class);
    }

    @Test
    void withACustomResolver() throws Exception {
        run("custom resolver", new FixedNamespaceResolver(), App.class, CustomResolver.class);
    }

    private void run(String label, MessageTypeResolver configured, Class<?>... classes) throws Exception {
        String saga = patchSagaMetaModel(configured);
        try (AxonServerContainer server = new AxonServerContainer(
                System.getProperty("axonserver.image", "axoniq/axonserver:2026.1.7"))
                .withAxonServerHostname("localhost").withAxonServerName("axonserver")
                .withDevMode(true).withDcbContext(true)) {
            server.start();
            try (ConfigurableApplicationContext context = new SpringApplication(classes).run(
                    "--axon.axonserver.servers=" + server.getHost() + ":" + server.getGrpcPort(),
                    "--db-scheduler.enabled=false", "--jobrunr.job-scheduler.enabled=false",
                    "--spring.autoconfigure.exclude=com.github.kagkarlsson.scheduler.boot.autoconfigure."
                            + "DbSchedulerAutoConfiguration",
                    "--spring.main.web-application-type=none")) {
                Thread.sleep(3000);
                context.getBean(EventGateway.class).publish(null, events(label, "published"));
                EventScheduler scheduler = context.getBean(EventScheduler.class);
                events(label, "fired by Axon Server").forEach(e -> scheduler.schedule(Duration.ofSeconds(1), e));
                Thread.sleep(6000);
                for (String how : List.of("published", "fired by Axon Server")) {
                    for (String kind : List.of("top-level", "top-level @Event", "nested")) {
                        String id = label + "/" + how + "/" + kind;
                        System.out.println("PROBE resolver [" + label + ", " + saga + "] " + how + ", " + kind
                                                   + ": name=" + NAMES.get(id) + " handler=" + HANDLER.contains(id)
                                                   + " saga=" + SAGA.contains(id));
                    }
                }
            }
        }
    }

    private static List<Object> events(String label, String how) {
        String id = label + "/" + how + "/";
        return List.of(new PaymentReminder(id + "top-level"), new PaymentDueNamed(id + "top-level @Event"),
                       new Order.PaymentDue(id + "nested"));
    }

    /** Hands the configured resolver to the patched class, if it is on the class path. */
    private static String patchSagaMetaModel(MessageTypeResolver configured) throws Exception {
        try {
            AnnotationSagaMetaModelFactory.class.getField("configuredResolver").set(null, configured);
            return Boolean.getBoolean("probe.payloadTypeFor") ? "sagas patched: resolver and payloadTypeFor"
                    : "sagas patched: resolver only";
        } catch (NoSuchFieldException e) {
            return "sagas as released";
        }
    }
}
