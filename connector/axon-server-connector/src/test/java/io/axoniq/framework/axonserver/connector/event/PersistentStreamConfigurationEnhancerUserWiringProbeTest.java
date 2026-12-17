/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.axonserver.connector.event;

import io.axoniq.framework.axonserver.connector.api.AxonServerConfiguration;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.ComponentRegistry;
import org.axonframework.messaging.core.SubscribableEventSource;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.eventhandling.SimpleEventHandlingComponent;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorModule;
import org.junit.jupiter.api.*;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Probe for PR 794: runs the {@link PersistentStreamConfigurationEnhancer} the way a plain configurer app would, through
 * {@link ComponentRegistry#registerEnhancer}, instead of calling {@code enhance} directly as the PR's tests do.
 *
 * @author Mateusz Nowak
 */
class PersistentStreamConfigurationEnhancerUserWiringProbeTest {

    private final AxonServerConfiguration serverConfig = new AxonServerConfiguration();
    private final List<ScheduledExecutorService> pools = new CopyOnWriteArrayList<>();

    private PersistentStreamConfigurationEnhancer enhancer() {
        return new PersistentStreamConfigurationEnhancer(
                () -> serverConfig,
                (threadCount, name) -> Executors.newSingleThreadScheduledExecutor(),
                (name, properties, schedulerFactory, batchSize, configuration) -> {
                    pools.add(schedulerFactory.apply(name));
                    return handler -> () -> true;
                }
        );
    }

    @AfterEach
    void tearDown() {
        pools.forEach(ScheduledExecutorService::shutdownNow);
    }

    @Test
    void configuredStreamPoolIsShutDownWithTheConfiguration() {
        // given
        serverConfig.getPersistentStreams().put("myStream", new AxonServerConfiguration.PersistentStreamSettings());
        AxonConfiguration config = MessagingConfigurer.create()
                                                      .componentRegistry(ComponentRegistry::disableEnhancerScanning)
                                                      .componentRegistry(r -> r.registerEnhancer(enhancer()))
                                                      .build();
        config.start();
        config.getComponent(SubscribableEventSource.class, "myStream");

        // when
        config.shutdown();

        // then
        System.out.println("PROBE-794 configured: pools=" + pools.size()
                                   + " shutdown=" + pools.stream().map(ScheduledExecutorService::isShutdown).toList());
        assertThat(pools).hasSize(1).allSatisfy(pool -> assertThat(pool.isShutdown()).isTrue());
    }

    @Test
    void autoStreamPoolOfSubscribingProcessorModuleIsShutDownWithTheConfiguration() {
        // given
        serverConfig.setAutoPersistentStreamsEnabled(true);
        AxonConfiguration config = MessagingConfigurer.create()
                .componentRegistry(ComponentRegistry::disableEnhancerScanning)
                .componentRegistry(r -> r.registerEnhancer(enhancer()))
                .eventProcessing(ep -> ep.subscribing(sp -> sp.processor(
                        EventProcessorModule.subscribing("projection")
                                            .eventHandlingComponents(c -> c.declarative(
                                                    "component", cfg -> SimpleEventHandlingComponent.create("component")
                                            ))
                                            .notCustomized()
                )))
                .build();
        config.start();

        // when
        config.shutdown();

        // then
        System.out.println("PROBE-794 auto: pools=" + pools.size()
                                   + " shutdown=" + pools.stream().map(ScheduledExecutorService::isShutdown).toList());
        assertThat(pools).hasSize(1).allSatisfy(pool -> assertThat(pool.isShutdown()).isTrue());
    }
}
