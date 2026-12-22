package probe887;

import io.axoniq.framework.testcontainer.AxonServerContainer;
import org.axonframework.deadline.DeadlineManager;
import org.axonframework.deadline.annotation.DeadlineHandler;
import org.axonframework.messaging.commandhandling.annotation.CommandHandler;
import org.axonframework.messaging.commandhandling.gateway.CommandDispatcher;
import org.axonframework.messaging.commandhandling.gateway.CommandGateway;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.correlation.CorrelationDataProvider;
import org.axonframework.messaging.core.correlation.SimpleCorrelationDataProvider;
import org.axonframework.messaging.eventhandling.gateway.EventAppender;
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
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * multi-tenancy.adoc: "A deadline that a running saga schedules therefore fires without a tenant, and its handler fails
 * as soon as it sends a command". Run with -Pmultitenancy. The only tenant is Axon Server's default context.
 */
public class MultiTenantDeadlineProbeTest {

    static final List<String> LOG = new CopyOnWriteArrayList<>();

    public record PlaceOrder(String orderId) {
    }

    public record OrderPlaced(String orderId) {
    }

    public record CancelOrder(String orderId) {
    }

    @Saga
    public static class OrderSaga {

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(OrderPlaced event, DeadlineManager deadlineManager) {
            LOG.add("saga started");
            deadlineManager.schedule(Duration.ofMillis(500), "paymentDue", event.orderId());
        }

        @DeadlineHandler(deadlineName = "paymentDue")
        public void onPaymentDue(String orderId, CommandDispatcher commandDispatcher) {
            LOG.add("deadline handler invoked");
            commandDispatcher.send(new CancelOrder(orderId), Object.class);
            LOG.add("deadline handler completed");
        }
    }

    public static class Handler {

        @CommandHandler
        public void on(PlaceOrder command, EventAppender appender) {
            appender.append(new OrderPlaced(command.orderId()));
        }

        @CommandHandler
        public void on(CancelOrder command) {
            LOG.add("CancelOrder handled");
        }
    }

    @EnableAutoConfiguration
    @Import(OrderSaga.class)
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

    static class Correlation {

        @Bean
        CorrelationDataProvider tenantCorrelation() {
            return new SimpleCorrelationDataProvider("tenantId");
        }
    }

    @Test
    void sagaDeadlineSendsACommand() throws Exception {
        try (AxonServerContainer server = new AxonServerContainer("axoniq/axonserver:2026.1.7")
                .withAxonServerHostname("localhost").withAxonServerName("axonserver")
                .withDevMode(true).withDcbContext(true)) {
            server.start();
            run(server, "without a provider", App.class);
            run(server, "with SimpleCorrelationDataProvider(tenantId)", App.class, Correlation.class);
        }
    }

    private void run(AxonServerContainer server, String label, Class<?>... classes) throws Exception {
        LOG.clear();
        try (ConfigurableApplicationContext context = new SpringApplication(classes).run(
                "--axon.axonserver.servers=" + server.getHost() + ":" + server.getGrpcPort(),
                "--axoniq.multitenancy.tenants=default", "--db-scheduler.enabled=false",
                "--jobrunr.background-job-server.enabled=true",
                "--jobrunr.background-job-server.poll-interval-in-seconds=5",
                "--spring.main.web-application-type=none",
                "--spring.datasource.url=jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1")) {
            Thread.sleep(3000);
            String placed = Probe.outcome(() -> context.getBean(CommandGateway.class).send(
                    new PlaceOrder(UUID.randomUUID().toString()), Metadata.with("tenantId", "default"), null)
                    .getResultMessage().orTimeout(10, java.util.concurrent.TimeUnit.SECONDS).join());
            Thread.sleep(14000);
            System.out.println("PROBE tenant deadline " + label + ": PlaceOrder [" + placed + "] " + LOG + ", JobRunr jobs "
                    + context.getBean(JdbcTemplate.class).queryForList(
                            "select state, count(*) c from jobrunr_jobs group by state"));
        }
    }
}
