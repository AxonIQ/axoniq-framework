package probe887;

import io.axoniq.framework.axonserver.connector.configuration.AxonServerConfigurationEnhancer;
import org.axonframework.common.configuration.ComponentRegistry;

final class Probe {

    static void withoutAxonServer(ComponentRegistry registry) {
        registry.disableEnhancer(AxonServerConfigurationEnhancer.class);
    }

    static String outcome(Runnable call) {
        try {
            call.run();
            return "no error";
        } catch (Throwable e) {
            return e.getClass().getSimpleName() + ": " + String.valueOf(e.getMessage()).lines().findFirst().orElse("");
        }
    }
}
