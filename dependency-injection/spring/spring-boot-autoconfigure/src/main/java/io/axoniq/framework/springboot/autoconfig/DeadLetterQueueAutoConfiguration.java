/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.springboot.autoconfig;

import io.axoniq.framework.messaging.eventhandling.deadletter.DeadLetterQueueConfiguration;
import io.axoniq.framework.messaging.eventhandling.deadletter.SequencedDeadLetterQueueFactory;
import io.axoniq.framework.springboot.DeadLetterQueueProcessorProperties;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorModule;
import org.axonframework.messaging.eventhandling.processing.subscribing.SubscribingEventProcessorModule;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Spring Boot autoconfiguration that provides a {@link PooledStreamingEventProcessorModule.Customization} and a
 * {@link SubscribingEventProcessorModule.Customization} for Dead Letter Queue support.
 * <p>
 * This configuration is implementation-agnostic — it reads per-processor DLQ settings from
 * {@link DeadLetterQueueProcessorProperties} and configures the {@link DeadLetterQueueConfiguration} extension. The
 * actual queue backend (JPA, JDBC, etc.) is provided by a separate autoconfiguration that registers a
 * {@link SequencedDeadLetterQueueFactory} bean.
 *
 * @author Mateusz Nowak
 * @see JpaDeadLetterQueueAutoConfiguration
 * @see JdbcDeadLetterQueueAutoConfiguration
 * @since 5.1.0
 */
@AutoConfiguration(
        afterName = {
                "io.axoniq.framework.springboot.autoconfig.JpaDeadLetterQueueAutoConfiguration",
                "io.axoniq.framework.springboot.autoconfig.JdbcDeadLetterQueueAutoConfiguration",
                "io.axoniq.framework.springboot.autoconfig.MongoDeadLetterQueueAutoConfiguration"
        },
        beforeName = "org.axonframework.extension.springboot.autoconfig.EventProcessingAutoConfiguration"
)
@ConditionalOnBean(SequencedDeadLetterQueueFactory.class)
@EnableConfigurationProperties(DeadLetterQueueProcessorProperties.class)
public class DeadLetterQueueAutoConfiguration {

    /**
     * Creates a {@link PooledStreamingEventProcessorModule.Customization} that enables the Dead Letter Queue extension
     * on each processor where {@code axon.eventhandling.processors.<name>.dlq.enabled=true}.
     *
     * @param properties the DLQ processor properties
     * @param factory    the {@link SequencedDeadLetterQueueFactory} to use for queue creation
     * @return a customization that applies DLQ extension settings per processor
     */
    @Bean
    PooledStreamingEventProcessorModule.Customization dlqCustomization(
            DeadLetterQueueProcessorProperties properties,
            SequencedDeadLetterQueueFactory factory
    ) {
        return (axonConfig, processorConfig) -> {
            var dlqProps = properties.forProcessor(processorConfig.processorName());
            if (dlqProps.getDlq().isEnabled()) {
                return processorConfig.extend(
                        DeadLetterQueueConfiguration.class,
                        () -> new DeadLetterQueueConfiguration().enabled()
                                                                .factory(factory)
                                                                .cacheMaxSize(dlqProps.getDlq().getCache().getSize())
                );
            }
            return processorConfig;
        };
    }

    /**
     * Creates a {@link SubscribingEventProcessorModule.Customization} that enables the Dead Letter Queue extension on
     * each subscribing processor where {@code axon.eventhandling.processors.<name>.dlq.enabled=true}.
     * <p>
     * Subscribing processors do not claim segments, so the cache size property is not applied.
     *
     * @param properties the DLQ processor properties
     * @param factory    the {@link SequencedDeadLetterQueueFactory} to use for queue creation
     * @return a customization that applies DLQ extension settings per subscribing processor
     */
    @Bean
    SubscribingEventProcessorModule.Customization subscribingDlqCustomization(
            DeadLetterQueueProcessorProperties properties,
            SequencedDeadLetterQueueFactory factory
    ) {
        return (axonConfig, processorConfig) -> {
            if (properties.forProcessor(processorConfig.processorName()).getDlq().isEnabled()) {
                return processorConfig.extend(
                        DeadLetterQueueConfiguration.class,
                        () -> new DeadLetterQueueConfiguration().enabled()
                                                                .factory(factory)
                );
            }
            return processorConfig;
        };
    }
}
