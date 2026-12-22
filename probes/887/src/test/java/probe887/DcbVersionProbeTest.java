package probe887;

import io.axoniq.framework.axonserver.connector.api.AxonServerConfiguration;
import io.axoniq.framework.axonserver.connector.api.AxonServerConnectionManager;
import io.axoniq.framework.testcontainer.AxonServerContainer;
import org.axonframework.axonserver.connector.event.axon.AxonServerEventScheduler;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.java.SimpleScheduleToken;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.UUID;

/** Page: "For a DCB context you need Axon Server 2026.1.3 or later, because older versions reject every ... call". */
class DcbVersionProbeTest {

    @ParameterizedTest
    @ValueSource(strings = {"docker.axoniq.io/axoniq/axonserver:2026.1.2", "docker.axoniq.io/axoniq/axonserver:2026.1.3"})
    void eventSchedulingOnADcbContext(String image) {
        try (AxonServerContainer server = new AxonServerContainer(image)
                .withAxonServerHostname("localhost").withAxonServerName("axonserver")
                .withDevMode(true).withDcbContext(true)) {
            server.start();
            AxonServerConnectionManager connections = AxonServerConnectionManager.builder().axonServerConfiguration(
                    AxonServerConfiguration.builder().servers(server.getHost() + ":" + server.getGrpcPort())
                                           .build()).build();
            AxonServerEventScheduler scheduler = AxonServerEventScheduler.builder().connectionManager(connections)
                    .converter(new JacksonConverter()).build();
            scheduler.start();
            String version = image.substring(image.lastIndexOf(':') + 1);
            System.out.println("PROBE DCB " + version + " schedule -> " + Probe.outcome(
                    () -> scheduler.schedule(Duration.ofHours(1), new Order.PaymentDue("order-1"))));
            System.out.println("PROBE DCB " + version + " cancel unknown token -> " + Probe.outcome(
                    () -> scheduler.cancelSchedule(new SimpleScheduleToken(UUID.randomUUID().toString()))));
            connections.shutdown();
        }
    }
}
