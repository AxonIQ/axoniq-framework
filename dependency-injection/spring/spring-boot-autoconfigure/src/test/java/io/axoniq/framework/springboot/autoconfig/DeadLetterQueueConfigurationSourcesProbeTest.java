/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.springboot.autoconfig;

import io.axoniq.framework.messaging.deadletter.Decisions;
import io.axoniq.framework.messaging.deadletter.EnqueuePolicy;
import io.axoniq.framework.messaging.deadletter.InMemorySequencedDeadLetterQueue;
import io.axoniq.framework.messaging.eventhandling.deadletter.DeadLetterQueueConfiguration;
import io.axoniq.framework.messaging.eventhandling.deadletter.SequencedDeadLetterQueueFactory;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.conversion.Converter;
import org.axonframework.extension.spring.config.EventProcessorDefinition;
import org.axonframework.messaging.core.annotation.Namespace;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.axonframework.messaging.eventhandling.processing.subscribing.SubscribingEventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.subscribing.SubscribingEventProcessorModule;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.EnableMBeanExport;
import org.springframework.jmx.support.RegistrationPolicy;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

/**
 * Probes which dead letter queue settings survive when an application uses the property together with a bean of its own.
 */
class DeadLetterQueueConfigurationSourcesProbeTest {

    private static final EnqueuePolicy<EventMessage> MY_POLICY = (letter, cause) -> Decisions.doNotEnqueue();
    /** The names of the queues that the factory bean of the application created: JPA, JDBC or MongoDB in a real one. */
    private static final List<String> QUEUES_OF_THE_FACTORY_BEAN = new CopyOnWriteArrayList<>();

    @BeforeEach
    void setUp() {
        QUEUES_OF_THE_FACTORY_BEAN.clear();
    }

    private static ApplicationContextRunner app(Class<?> beans) {
        return new ApplicationContextRunner()
                .withUserConfiguration(Application.class, beans)
                .withPropertyValues("axon.axonserver.enabled=false",
                                    "axon.postgresql.enabled=false",
                                    "axon.workflow.enabled=false",
                                    "axon.eventhandling.processors.stream-processor.mode=subscribing",
                                    "axon.eventhandling.processors.stream-processor.dlq.enabled=true",
                                    "axon.eventhandling.processors.pooled-processor.dlq.enabled=true");
    }

    private static List<String> queuesOf(String processor) {
        return QUEUES_OF_THE_FACTORY_BEAN.stream().filter(name -> name.contains(processor)).toList();
    }

    /** The EventProcessorDefinition recipe of the docs on a subscribing processor. Red: the queue is in memory. */
    @Test
    void definitionBeanOfASubscribingProcessorKeepsTheFactoryBean() {
        app(DefinitionsOfTheDocs.class).run(context -> assertThat(queuesOf("stream-processor")).hasSize(1));
    }

    /** The same recipe on a pooled streaming processor. Red on main too. */
    @Test
    void definitionBeanOfAPooledProcessorKeepsTheFactoryBean() {
        app(DefinitionsOfTheDocs.class).run(context -> assertThat(queuesOf("pooled-processor")).hasSize(1));
    }

    /** What works today: the recipe passes the factory bean. Green. */
    @Test
    void definitionBeanThatPassesTheFactoryBean() {
        app(DefinitionWithFactory.class).run(context -> assertThat(queuesOf("stream-processor")).hasSize(1));
    }

    /** The property on top of a policy from a customization bean. Red: the policy is gone. */
    @Test
    void propertyKeepsTheEnqueuePolicyOfACustomizationBean() {
        app(CustomizationWithPolicy.class).run(context -> assertThat(
                context.getBean(AxonConfiguration.class)
                       .getModuleConfiguration("EventProcessor[stream-processor]").orElseThrow()
                       .getComponent(SubscribingEventProcessorConfiguration.class)
                       .extension(DeadLetterQueueConfiguration.class)
                       .enqueuePolicy()).isSameAs(MY_POLICY));
    }

    static class DefinitionsOfTheDocs {

        @Bean
        EventProcessorDefinition streamProcessor() {
            return EventProcessorDefinition.subscribing("stream-processor")
                                           .assigningHandlers(d -> d.beanName().startsWith("stream"))
                                           .customized(config -> config.extend(
                                                   DeadLetterQueueConfiguration.class,
                                                   () -> new DeadLetterQueueConfiguration().enabled()));
        }

        @Bean
        EventProcessorDefinition pooledProcessor() {
            return EventProcessorDefinition.pooledStreaming("pooled-processor")
                                           .assigningHandlers(d -> d.beanName().startsWith("pooled"))
                                           .customized(config -> config.extend(
                                                   DeadLetterQueueConfiguration.class,
                                                   () -> new DeadLetterQueueConfiguration().enabled()));
        }
    }

    static class DefinitionWithFactory {

        @Bean
        EventProcessorDefinition streamProcessor(SequencedDeadLetterQueueFactory factory) {
            return EventProcessorDefinition.subscribing("stream-processor")
                                           .assigningHandlers(d -> d.beanName().startsWith("stream"))
                                           .customized(config -> config.extend(
                                                   DeadLetterQueueConfiguration.class,
                                                   () -> new DeadLetterQueueConfiguration().enabled().factory(factory)));
        }
    }

    static class CustomizationWithPolicy {

        @Bean
        SubscribingEventProcessorModule.Customization customization() {
            return (axonConfig, config) -> config.extend(
                    DeadLetterQueueConfiguration.class,
                    () -> new DeadLetterQueueConfiguration().enqueuePolicy(MY_POLICY)
            );
        }
    }

    @EnableAutoConfiguration
    @EnableMBeanExport(registration = RegistrationPolicy.IGNORE_EXISTING)
    static class Application {

        @Bean
        SequencedDeadLetterQueueFactory factoryBean() {
            return (name, config) -> {
                QUEUES_OF_THE_FACTORY_BEAN.add(name);
                return InMemorySequencedDeadLetterQueue.defaultQueue();
            };
        }

        @Bean(name = "eventConverter")
        EventConverter eventConverter() {
            return mock(EventConverter.class);
        }

        @Bean
        Converter genericConverter() {
            return mock(Converter.class);
        }

        @Bean
        StreamHandler streamHandler() {
            return new StreamHandler();
        }

        @Bean
        PooledHandler pooledHandler() {
            return new PooledHandler();
        }
    }

    @Namespace("stream-processor")
    static class StreamHandler {

        @EventHandler
        void on(String event) {
            // intentionally blank
        }
    }

    @Namespace("pooled-processor")
    static class PooledHandler {

        @EventHandler
        void on(Integer event) {
            // intentionally blank
        }
    }
}
