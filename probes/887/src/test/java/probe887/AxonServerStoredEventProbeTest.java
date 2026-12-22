package probe887;

import com.thoughtworks.xstream.XStream;
import io.axoniq.framework.testcontainer.AxonServerContainer;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.conversion.xstream.XStreamConverter;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.jobrunr.JobRunrEventScheduler;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.conversion.DelegatingEventConverter;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.axonframework.messaging.eventhandling.gateway.EventGateway;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.jobrunr.scheduling.JobScheduler;
import org.junit.jupiter.api.*;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * What ends up in the event store, on Spring Boot with Axon Server.
 * <ul>
 * <li>Page, behavior section: a fired event "gets a new identifier".</li>
 * <li>Page, XStream: "configure the XStreamConverter until the Axon Framework 4 events have drained". Once as the event
 * converter, once only on an EventScheduler bean.</li>
 * </ul>
 */
class AxonServerStoredEventProbeTest {

    static final List<String> STORED = new CopyOnWriteArrayList<>();
    static final Map<String, String> IDENTIFIERS = new ConcurrentHashMap<>();

    static class Handler {

        @EventHandler
        public void on(PaymentReminder event, EventMessage message) {
            IDENTIFIERS.put(event.getOrderId(), message.identifier());
        }
    }

    /** Keeps the raw payload of each event that is read from the store. */
    static class RecordingConverter extends DelegatingEventConverter {

        RecordingConverter(org.axonframework.conversion.Converter converter) {
            super(converter);
        }

        @Override
        public <T> T convert(Object input, java.lang.reflect.Type targetType) {
            if (input instanceof byte[] bytes) {
                STORED.add(new String(bytes, StandardCharsets.UTF_8));
            }
            return super.convert(input, targetType);
        }
    }

    @EnableAutoConfiguration
    static class App {

        @Bean
        Handler handler() {
            return new Handler();
        }

        @Bean
        TokenStore tokenStore() {
            return new InMemoryTokenStore();
        }
    }

    static class JacksonEventConverter {

        @Bean
        EventConverter eventConverter() {
            return new RecordingConverter(new org.axonframework.conversion.jackson.JacksonConverter());
        }
    }

    static class XStreamEventConverter {

        @Bean
        EventConverter eventConverter() {
            return new RecordingConverter(xStream());
        }
    }

    /** The remedy the review proposes: XStream for the event scheduler only. */
    static class XStreamSchedulerOnly extends JacksonEventConverter {

        @Bean
        JobRunrEventScheduler eventScheduler(JobScheduler jobScheduler, Configuration configuration) {
            return JobRunrEventScheduler.builder().jobScheduler(jobScheduler).converter(xStream())
                                        .eventSink(configuration.getComponent(EventSink.class))
                                        .unitOfWorkFactory(configuration.getComponent(UnitOfWorkFactory.class))
                                        .messageTypeResolver(configuration.getComponent(MessageTypeResolver.class))
                                        .build();
        }
    }

    static XStreamConverter xStream() {
        XStream xStream = new XStream();
        xStream.allowTypesByWildcard(new String[]{"probe887.**"});
        return new XStreamConverter(xStream);
    }

    private AxonServerContainer server;

    @BeforeEach
    void start() {
        server = new AxonServerContainer(System.getProperty("axonserver.image", "axoniq/axonserver:2026.1.7"))
                .withAxonServerHostname("localhost").withAxonServerName("axonserver").withDevMode(true)
                .withDcbContext(true);
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop();
    }

    @Test
    void identifierOfAFiredEvent() throws Exception {
        try (ConfigurableApplicationContext context = run(JacksonEventConverter.class)) {
            String id = UUID.randomUUID().toString();
            EventMessage scheduled = new GenericEventMessage(new MessageType(PaymentReminder.class),
                                                             new PaymentReminder(id));
            EventScheduler scheduler = context.getBean(EventScheduler.class);
            scheduler.schedule(Duration.ofSeconds(1), scheduled);
            await(id);
            System.out.println("PROBE identifier, " + scheduler.getClass().getSimpleName() + ": same identifier = "
                                       + scheduled.identifier().equals(IDENTIFIERS.get(id)));
        }
    }

    @Test
    void xStreamAsEventConverter() throws Exception {
        newEvent("XStream as event converter", XStreamEventConverter.class);
    }

    @Test
    void xStreamOnTheEventSchedulerOnly() throws Exception {
        try (ConfigurableApplicationContext context = run(XStreamSchedulerOnly.class)) {
            String id = UUID.randomUUID().toString();
            // The job Axon Framework 4 stored with its XStreamSerializer.
            context.getBean(JobRunrEventScheduler.class).publish(
                    xStream().convert(new PaymentReminder(id), String.class), "probe887.PaymentReminder");
            await(id);
            System.out.println("PROBE xstream [XStream on the EventScheduler bean only] event scheduled by Axon "
                                       + "Framework 4 is stored as " + stored(id));
        }
        newEvent("XStream on the EventScheduler bean only", XStreamSchedulerOnly.class);
    }

    private void newEvent(String label, Class<?> configuration) throws Exception {
        try (ConfigurableApplicationContext context = run(configuration)) {
            String id = UUID.randomUUID().toString();
            context.getBean(EventGateway.class).publish(null, new PaymentReminder(id));
            await(id);
            System.out.println("PROBE xstream [" + label + "] new event is stored as "
                                       + stored(id));
        }
    }

    private static String stored(String id) {
        return STORED.stream().filter(payload -> payload.contains(id)).findFirst().orElse("(not read from the store)");
    }

    private static void await(String id) throws InterruptedException {
        for (int i = 0; i < 80 && !IDENTIFIERS.containsKey(id); i++) {
            Thread.sleep(250);
        }
        Assertions.assertTrue(IDENTIFIERS.containsKey(id), "event arrived");
    }

    private ConfigurableApplicationContext run(Class<?> configuration) throws Exception {
        boolean jobRunr = configuration == XStreamSchedulerOnly.class;
        ConfigurableApplicationContext context = new SpringApplication(App.class, configuration).run(
                "--axon.axonserver.servers=" + server.getHost() + ":" + server.getGrpcPort(),
                "--db-scheduler.enabled=false", "--jobrunr.job-scheduler.enabled=" + jobRunr,
                "--spring.main.web-application-type=none",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        Thread.sleep(3000);
        return context;
    }
}
