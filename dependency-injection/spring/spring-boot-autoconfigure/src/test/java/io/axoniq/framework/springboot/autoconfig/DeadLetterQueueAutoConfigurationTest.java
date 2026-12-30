/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.springboot.autoconfig;

import io.axoniq.framework.messaging.deadletter.InMemorySequencedDeadLetterQueue;
import io.axoniq.framework.messaging.deadletter.SequencedDeadLetterProcessor;
import io.axoniq.framework.messaging.eventhandling.deadletter.DeadLetterQueueConfiguration;
import io.axoniq.framework.messaging.eventhandling.deadletter.SequencedDeadLetterQueueFactory;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.conversion.Converter;
import org.axonframework.messaging.core.annotation.Namespace;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorModule;
import org.axonframework.messaging.eventhandling.processing.subscribing.SubscribingEventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.subscribing.SubscribingEventProcessorModule;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.EnableMBeanExport;
import org.springframework.jmx.support.RegistrationPolicy;
import org.springframework.test.context.ContextConfiguration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

/**
 * Test class validating the {@link DeadLetterQueueAutoConfiguration}.
 *
 * @author Steven van Beelen
 */
class DeadLetterQueueAutoConfigurationTest {

    private SequencedDeadLetterQueueFactory factory;
    private ApplicationContextRunner testContext;

    @BeforeEach
    void setUp() {
        factory = (name, config) -> InMemorySequencedDeadLetterQueue.defaultQueue();
        testContext = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DeadLetterQueueAutoConfiguration.class))
                .withBean(SequencedDeadLetterQueueFactory.class, () -> factory);
    }

    @Nested
    class PooledStreamingProcessors {

        @Test
        void enablesTheDeadLetterQueueForProcessorsWithTheDlqPropertyEnabled() {
            testContext.withPropertyValues("axon.eventhandling.processors.pooled.dlq.enabled=true")
                       .run(context -> {
                           // given
                           PooledStreamingEventProcessorModule.Customization customization =
                                   context.getBean(PooledStreamingEventProcessorModule.Customization.class);
                           EventProcessorConfiguration base = new EventProcessorConfiguration("pooled", null);

                           // when
                           PooledStreamingEventProcessorConfiguration result =
                                   customization.apply(null, new PooledStreamingEventProcessorConfiguration(base));

                           // then
                           DeadLetterQueueConfiguration extension =
                                   result.extension(DeadLetterQueueConfiguration.class);
                           assertThat(extension).isNotNull();
                           assertThat(extension.isEnabled()).isTrue();
                           assertThat(extension.factory()).isSameAs(factory);
                       });
        }

        @Test
        void leavesProcessorsWithoutTheDlqPropertyUntouched() {
            testContext.run(context -> {
                // given
                PooledStreamingEventProcessorModule.Customization customization =
                        context.getBean(PooledStreamingEventProcessorModule.Customization.class);
                EventProcessorConfiguration base = new EventProcessorConfiguration("pooled", null);

                // when
                PooledStreamingEventProcessorConfiguration result =
                        customization.apply(null, new PooledStreamingEventProcessorConfiguration(base));

                // then
                assertThat(result.extension(DeadLetterQueueConfiguration.class)).isNull();
            });
        }
    }

    @Nested
    class SubscribingProcessors {

        @Test
        void enablesTheDeadLetterQueueForProcessorsWithTheDlqPropertyEnabled() {
            testContext.withPropertyValues("axon.eventhandling.processors.sub.dlq.enabled=true")
                       .run(context -> {
                           // given
                           SubscribingEventProcessorModule.Customization customization =
                                   context.getBean(SubscribingEventProcessorModule.Customization.class);
                           EventProcessorConfiguration base = new EventProcessorConfiguration("sub", null);

                           // when
                           SubscribingEventProcessorConfiguration result =
                                   customization.apply(null, new SubscribingEventProcessorConfiguration(base));

                           // then
                           DeadLetterQueueConfiguration extension =
                                   result.extension(DeadLetterQueueConfiguration.class);
                           assertThat(extension).isNotNull();
                           assertThat(extension.isEnabled()).isTrue();
                           assertThat(extension.factory()).isSameAs(factory);
                       });
        }

        @Test
        void leavesProcessorsWithoutTheDlqPropertyUntouched() {
            testContext.run(context -> {
                // given
                SubscribingEventProcessorModule.Customization customization =
                        context.getBean(SubscribingEventProcessorModule.Customization.class);
                EventProcessorConfiguration base = new EventProcessorConfiguration("sub", null);

                // when
                SubscribingEventProcessorConfiguration result =
                        customization.apply(null, new SubscribingEventProcessorConfiguration(base));

                // then
                assertThat(result.extension(DeadLetterQueueConfiguration.class)).isNull();
            });
        }
    }

    @Nested
    class ProcessorWiring {

        private static final String SUBSCRIBING_COMPONENT = "EventHandlingComponent[sub-processor][subscribingHandler]";
        private static final String POOLED_COMPONENT = "EventHandlingComponent[pooled-processor][pooledHandler]";

        private ApplicationContextRunner wiredContext() {
            return new ApplicationContextRunner()
                    .withUserConfiguration(WiringContext.class)
                    .withBean(SequencedDeadLetterQueueFactory.class,
                              () -> (name, config) -> InMemorySequencedDeadLetterQueue.defaultQueue())
                    .withPropertyValues("axon.axonserver.enabled=false",
                                        "axon.postgresql.enabled=false",
                                        "axon.workflow.enabled=false",
                                        "axon.eventhandling.processors.sub-processor.mode=subscribing");
        }

        private boolean hasDeadLetterProcessor(AxonConfiguration axonConfig, String processor, String component) {
            return axonConfig.getModuleConfiguration("EventProcessor[" + processor + "]")
                             .flatMap(m -> m.getOptionalComponent(SequencedDeadLetterProcessor.class, component))
                             .isPresent();
        }

        @Test
        void exposesSequencedDeadLetterProcessorForEachProcessorWithTheDlqPropertyEnabled() {
            wiredContext().withPropertyValues(
                    "axon.eventhandling.processors.sub-processor.dlq.enabled=true",
                    "axon.eventhandling.processors.pooled-processor.dlq.enabled=true"
            ).run(context -> {
                // given
                AxonConfiguration axonConfig = context.getBean(AxonConfiguration.class);

                // when / then
                assertThat(hasDeadLetterProcessor(axonConfig, "sub-processor", SUBSCRIBING_COMPONENT)).isTrue();
                assertThat(hasDeadLetterProcessor(axonConfig, "pooled-processor", POOLED_COMPONENT)).isTrue();
            });
        }

        @Test
        void exposesSequencedDeadLetterProcessorOnlyForSubscribingProcessorWhenOnlyItHasTheDlqPropertyEnabled() {
            wiredContext().withPropertyValues(
                    "axon.eventhandling.processors.sub-processor.dlq.enabled=true"
            ).run(context -> {
                // given
                AxonConfiguration axonConfig = context.getBean(AxonConfiguration.class);

                // when / then
                assertThat(hasDeadLetterProcessor(axonConfig, "sub-processor", SUBSCRIBING_COMPONENT)).isTrue();
                assertThat(hasDeadLetterProcessor(axonConfig, "pooled-processor", POOLED_COMPONENT)).isFalse();
            });
        }

        @Test
        void exposesSequencedDeadLetterProcessorOnlyForPooledProcessorWhenOnlyItHasTheDlqPropertyEnabled() {
            wiredContext().withPropertyValues(
                    "axon.eventhandling.processors.pooled-processor.dlq.enabled=true"
            ).run(context -> {
                // given
                AxonConfiguration axonConfig = context.getBean(AxonConfiguration.class);

                // when / then
                assertThat(hasDeadLetterProcessor(axonConfig, "pooled-processor", POOLED_COMPONENT)).isTrue();
                assertThat(hasDeadLetterProcessor(axonConfig, "sub-processor", SUBSCRIBING_COMPONENT)).isFalse();
            });
        }
    }

    @ContextConfiguration
    @EnableAutoConfiguration
    @EnableMBeanExport(registration = RegistrationPolicy.IGNORE_EXISTING)
    static class WiringContext {

        @Bean(name = "eventConverter")
        EventConverter eventConverter() {
            return mock(EventConverter.class);
        }

        @Bean
        Converter genericConverter() {
            return mock(Converter.class);
        }

        @Bean
        SubscribingHandler subscribingHandler() {
            return new SubscribingHandler();
        }

        @Bean
        PooledHandler pooledHandler() {
            return new PooledHandler();
        }
    }

    @Namespace("sub-processor")
    static class SubscribingHandler {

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
