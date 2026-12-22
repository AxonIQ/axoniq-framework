package probe887;

import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.jobrunr.JobRunrScheduleToken;
import org.axonframework.messaging.eventhandling.gateway.EventGateway;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.modelling.saga.SagaEventHandler;
import org.axonframework.modelling.saga.StartSaga;
import org.axonframework.modelling.saga.repository.SagaStore;
import org.axonframework.modelling.saga.repository.inmemory.InMemorySagaStore;
import org.axonframework.spring.stereotype.Saga;
import org.junit.jupiter.api.*;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * What the JobRunr cancel exception does to a saga. Spring Boot, JobRunr event scheduler, default saga processor. The
 * token belongs to a job JobRunr has removed, as it does with an event that fired more than 108 hours ago.
 */
public class SagaCancelProbeTest {

    static final List<String> LOG = new CopyOnWriteArrayList<>();

    public record OrderPaid(String orderId, String oldJobId) {
    }

    @Saga
    public static class PaymentSaga {

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(OrderPaid event, EventScheduler eventScheduler) {
            LOG.add("invoked " + event.orderId());
            if (event.oldJobId() != null) {
                eventScheduler.cancelSchedule(new JobRunrScheduleToken(UUID.fromString(event.oldJobId())));
            }
            LOG.add("done " + event.orderId());
        }
    }

    @EnableAutoConfiguration
    @Import(PaymentSaga.class)
    static class App {

        @Bean
        SagaStore<Object> sagaStore() {
            return new InMemorySagaStore();
        }

        @Bean
        TokenStore tokenStore() {
            return new InMemoryTokenStore();
        }
    }

    @Test
    void sagaCancelsAnEventThatFiredLongAgo() throws Exception {
        try (ConfigurableApplicationContext context = SpringApplication.run(
                App.class, "--axon.axonserver.enabled=false", "--db-scheduler.enabled=false",
                "--spring.main.web-application-type=none",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1")) {
            Thread.sleep(2000);
            EventGateway gateway = context.getBean(EventGateway.class);
            gateway.publish(null, new OrderPaid("order-0", null));
            Thread.sleep(1000);
            gateway.publish(null, new OrderPaid("order-1", UUID.randomUUID().toString()));
            gateway.publish(null, new OrderPaid("order-2", null));
            Thread.sleep(12000);
            System.out.println("PROBE saga cancel, 12 s after the events: order-0 done=" + LOG.contains("done order-0")
                                       + ", order-1 attempts=" + LOG.stream().filter("invoked order-1"::equals).count()
                                       + " done=" + LOG.contains("done order-1")
                                       + ", order-2 (another order) done=" + LOG.contains("done order-2"));
        }
    }
}
