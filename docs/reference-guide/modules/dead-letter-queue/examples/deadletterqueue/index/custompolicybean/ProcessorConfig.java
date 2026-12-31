/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package deadletterqueue.index.custompolicybean;

import deadletterqueue.index.CustomEnqueuePolicy;

// tag::event-processor-definition-policy[]
import io.axoniq.framework.messaging.eventhandling.deadletter.DeadLetterQueueConfiguration;
import io.axoniq.framework.messaging.eventhandling.deadletter.SequencedDeadLetterQueueFactory;
import org.axonframework.extension.spring.config.EventProcessorDefinition;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ProcessorConfig {

    @Bean
    EventProcessorDefinition myProcessor(SequencedDeadLetterQueueFactory factory) {
        return EventProcessorDefinition.pooledStreaming("my-processor")
                .assigningHandlers(descriptor ->
                        descriptor.beanName().startsWith("my"))
                .customized(config -> config
                        .extend(DeadLetterQueueConfiguration.class,
                                () -> new DeadLetterQueueConfiguration()
                                        .enabled()
                                        .factory(factory)
                                        .enqueuePolicy(new CustomEnqueuePolicy())));
    }
}
// end::event-processor-definition-policy[]
