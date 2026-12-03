/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.mongo.configuration;

import io.axoniq.framework.mongo.MongoTemplate;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.mongo.util.MongoMocks;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Probe: an application that registers an {@link InMemoryTokenStore} on purpose, for example in a test setup, while a
 * {@link MongoTemplate} is available, keeps that token store. The enhancer tells the framework default apart from an
 * explicit registration by its exact class, so an explicit {@code new InMemoryTokenStore()} cannot be told apart.
 */
class MongoConfigurationEnhancerInMemoryTokenStoreTest {

    @Test
    void explicitlyRegisteredInMemoryTokenStoreIsKept() {
        // given
        MongoTemplate mongoTemplate = mock(MongoTemplate.class);
        when(mongoTemplate.trackingTokensCollection()).thenReturn(MongoMocks.collection());
        InMemoryTokenStore explicit = new InMemoryTokenStore();
        MessagingConfigurer configurer = MessagingConfigurer.create().componentRegistry(cr -> cr
                .registerComponent(MongoTemplate.class, c -> mongoTemplate)
                .registerComponent(MongoTransactionalExecutorProvider.class,
                                   c -> new MongoTransactionalExecutorProvider(MongoMocks.client()))
                .registerComponent(TokenStore.class, c -> explicit)
        );

        // when
        AxonConfiguration configuration = configurer.build();

        // then
        assertThat(configuration.getComponent(TokenStore.class)).isSameAs(explicit);
    }
}
