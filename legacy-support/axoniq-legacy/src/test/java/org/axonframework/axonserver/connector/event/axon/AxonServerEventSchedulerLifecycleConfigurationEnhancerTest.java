/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.axonserver.connector.event.axon;

import io.axoniq.framework.axonserver.connector.configuration.AxonServerConfigurationEnhancer;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.ComponentRegistry;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.junit.jupiter.api.*;

import java.io.IOException;
import java.time.Instant;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.*;

/**
 * Test class validating that the {@link AxonServerEventSchedulerLifecycleConfigurationEnhancer} starts and stops
 * dispatching of the {@link AxonServerEventScheduler Axon Server event schedulers} of a configuration with the
 * application.
 *
 * @author Jakob Hatzl
 */
class AxonServerEventSchedulerLifecycleConfigurationEnhancerTest {

    private static final Instant TRIGGER = Instant.parse("2030-01-01T10:15:30Z");

    private static AxonServerStandIn axonServer;

    private AxonServerEventScheduler eventScheduler;

    @BeforeAll
    static void startServer() throws IOException {
        axonServer = AxonServerStandIn.start();
    }

    @AfterAll
    static void stopServer() throws InterruptedException {
        axonServer.close();
    }

    @BeforeEach
    void setUp() {
        axonServer.recorder().reset();
        eventScheduler = AxonServerEventScheduler.builder()
                                                 .connectionManager(axonServer.connectionManager())
                                                 .converter(new JacksonConverter())
                                                 .build();
    }

    @Test
    void theSchedulerDispatchesOnceTheApplicationStarted() {
        // given
        AxonConfiguration configuration = start(registry -> {
        });

        // when
        eventScheduler.schedule(TRIGGER, "text");

        // then
        assertThat(axonServer.recorder().scheduled).hasSize(1);
        configuration.shutdown();
    }

    @Test
    void theSchedulerStopsDispatchingWhenTheApplicationShutsDown() {
        // given
        AxonConfiguration configuration = start(registry -> {
        });

        // when
        configuration.shutdown();

        // then
        assertThatThrownBy(() -> eventScheduler.schedule(TRIGGER, "text"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(axonServer.recorder().scheduled).isEmpty();
    }

    @Test
    void anApplicationDisablingTheEnhancerStartsItsSchedulerItself() {
        // given
        AxonConfiguration configuration = start(
                registry -> registry.disableEnhancer(AxonServerEventSchedulerLifecycleConfigurationEnhancer.class)
        );

        // when / then
        assertThatThrownBy(() -> eventScheduler.schedule(TRIGGER, "text"))
                .isInstanceOf(IllegalArgumentException.class);
        configuration.shutdown();
    }

    private AxonConfiguration start(Consumer<ComponentRegistry> registryCustomization) {
        return MessagingConfigurer.create()
                                  .componentRegistry(registry -> {
                                      registry.registerComponent(EventScheduler.class, config -> eventScheduler)
                                              // The connection manager talks to the stand-in; the connector's
                                              // own would not.
                                              .disableEnhancer(AxonServerConfigurationEnhancer.class);
                                      registryCustomization.accept(registry);
                                  })
                                  .start();
    }
}
