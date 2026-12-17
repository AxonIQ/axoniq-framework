package probe794;

import org.axonframework.messaging.core.annotation.Namespace;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.SmartLifecycle;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Probe for PR 794: what happens to the persistent stream executor threads when a Spring Boot app closes normally, and
 * when it fails during startup after Axon has started (here: a SmartLifecycle bean that throws on start at the phase
 * Spring Boot uses to start the embedded web server, so a "port already in use" behaves the same way).
 * <p>
 * Args: "close" or "fail". Prints PROBE lines and exits main; the caller measures whether the JVM exits.
 */
@SpringBootApplication
public class ProbeApp {

    static final java.util.concurrent.atomic.AtomicInteger HANDLED = new java.util.concurrent.atomic.AtomicInteger();

    public static void main(String[] args) throws Exception {
        String mode = args[0];
        SpringApplication app = new SpringApplication(ProbeApp.class);
        app.setAdditionalProfiles(mode);
        if (mode.equals("busy")) {
            ConfigurableApplicationContext context = app.run();
            org.axonframework.messaging.eventhandling.gateway.EventGateway gateway =
                    context.getBean(org.axonframework.messaging.eventhandling.gateway.EventGateway.class);
            List<String> events = java.util.stream.IntStream.range(0, 500).mapToObj(i -> "busy-" + i).toList();
            gateway.publish(events).orTimeout(30, java.util.concurrent.TimeUnit.SECONDS).join();
            Thread.sleep(300);
            System.out.println("PROBE closing while busy, handled so far=" + HANDLED.get());
            context.close();
            System.out.println("PROBE closed, handled=" + HANDLED.get());
        } else if (mode.equals("drain")) {
            ConfigurableApplicationContext context = app.run();
            Thread.sleep(8000);
            System.out.println("PROBE drain run handled=" + HANDLED.get());
            context.close();
        } else if (mode.equals("close")) {
            ConfigurableApplicationContext context = app.run();
            Thread.sleep(3000);
            report("after start");
            context.close();
        } else {
            try {
                app.run();
                System.out.println("PROBE run did not fail");
            } catch (Exception e) {
                System.out.println("PROBE run failed: " + e.getClass().getSimpleName());
            }
        }
        Thread.sleep(3000);
        report("3s after close/failure");
        System.out.println("PROBE main returns");
    }

    static void report(String when) {
        List<Thread> streamThreads = Thread.getAllStackTraces().keySet().stream()
                                           .filter(t -> t.getName().startsWith("PersistentStream["))
                                           .toList();
        System.out.println("PROBE " + when + ": live PersistentStream threads=" + streamThreads.size()
                                   + " nonDaemon=" + streamThreads.stream().filter(t -> !t.isDaemon()).count()
                                   + " names=" + streamThreads.stream().map(Thread::getName).sorted().toList());
        List<String> otherNonDaemon = Thread.getAllStackTraces().keySet().stream()
                                            .filter(t -> !t.isDaemon() && t.isAlive())
                                            .filter(t -> !t.getName().startsWith("PersistentStream["))
                                            .map(Thread::getName).sorted().toList();
        System.out.println("PROBE " + when + ": other non-daemon threads=" + otherNonDaemon);
    }

    @Bean
    SmartLifecycle publishAfterAxonStarted(org.axonframework.messaging.eventhandling.gateway.EventGateway gateway) {
        return new SmartLifecycle() {
            private boolean running;

            @Override
            public void start() {
                gateway.publish(List.of("event-1", "event-2", "event-3")).orTimeout(10, java.util.concurrent.TimeUnit.SECONDS).join();
                try {
                    Thread.sleep(2000);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                running = true;
                report("after publish, before the failing start");
            }

            @Override
            public void stop() {
                running = false;
            }

            @Override
            public boolean isRunning() {
                return running;
            }

            @Override
            public int getPhase() {
                // after Axon's inbound event connectors (event processors) started
                return (Integer.MAX_VALUE >> 1) + 100;
            }
        };
    }

    @Bean
    @Profile("fail")
    SmartLifecycle failingStart() {
        return new SmartLifecycle() {
            @Override
            public void start() {
                throw new IllegalStateException("simulated startup failure, like a web server port already in use");
            }

            @Override
            public void stop() {
            }

            @Override
            public boolean isRunning() {
                return false;
            }

            @Override
            public int getPhase() {
                // Spring Boot's WebServerStartStopLifecycle phase
                return SmartLifecycle.DEFAULT_PHASE - 2048;
            }
        };
    }

    @Component
    @Namespace("probe-processor")
    static class ProbeHandler {

        @EventHandler
        void on(String event) {
            if (event.startsWith("busy-")) {
                HANDLED.incrementAndGet();
                System.out.println("PROBE-ID " + event);
                try {
                    Thread.sleep(5);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return;
            }
            System.out.println("PROBE handled " + event + " on " + Thread.currentThread().getName());
        }
    }
}
