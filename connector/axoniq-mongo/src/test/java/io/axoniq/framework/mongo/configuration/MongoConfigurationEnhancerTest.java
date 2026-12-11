/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.mongo.configuration;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.IndexOptions;
import io.axoniq.framework.messaging.eventhandling.deadletter.SequencedDeadLetterQueueFactory;
import io.axoniq.framework.mongo.MongoTemplate;
import io.axoniq.framework.mongo.deadletter.MongoSequencedDeadLetterQueueConfiguration;
import io.axoniq.framework.mongo.deadletter.MongoSequencedDeadLetterQueueFactory;
import io.axoniq.framework.mongo.token.MongoTokenStore;
import io.axoniq.framework.mongo.token.MongoTokenStoreConfiguration;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.mongo.util.MongoMocks;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.eventhandling.AsyncInMemoryStreamableEventSource;
import org.axonframework.messaging.eventhandling.SimpleEventHandlingComponent;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorModule;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorModule;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.*;

import java.util.function.UnaryOperator;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Test class validating the {@link MongoConfigurationEnhancer}.
 *
 * @author Steven van Beelen
 */
class MongoConfigurationEnhancerTest {

    private MongoClient mongoClient;
    private MongoCollection<Document> trackingTokensCollection;
    private MongoTemplate mongoTemplate;
    private MongoTransactionalExecutorProvider provider;

    @BeforeEach
    void setUp() {
        mongoClient = MongoMocks.client();
        trackingTokensCollection = MongoMocks.collection();
        mongoTemplate = mock(MongoTemplate.class);
        when(mongoTemplate.trackingTokensCollection()).thenReturn(trackingTokensCollection);
        when(mongoTemplate.deadLetterCollection()).thenReturn(MongoMocks.collection());
        provider = new MongoTransactionalExecutorProvider(mongoClient);
    }

    @Test
    void orderIsMinValuePlusThirty() {
        // given / when / then
        assertThat(new MongoConfigurationEnhancer().order()).isEqualTo(Integer.MIN_VALUE + 30);
    }

    @Nested
    class WithMongoTemplate {

        @Test
        void registersMongoTokenStore() {
            // given
            MessagingConfigurer configurer = MessagingConfigurer.create().componentRegistry(
                    cr -> cr.registerComponent(MongoTemplate.class, c -> mongoTemplate)
                            .registerComponent(MongoTransactionalExecutorProvider.class, c -> provider)
            );

            // when
            AxonConfiguration configuration = configurer.build();

            // then
            assertThat(configuration.getComponent(TokenStore.class)).isInstanceOf(MongoTokenStore.class);
        }

        @Test
        void registersDefaultMongoTokenStoreConfiguration() {
            // given
            MessagingConfigurer configurer = MessagingConfigurer.create().componentRegistry(
                    cr -> cr.registerComponent(MongoTemplate.class, c -> mongoTemplate)
                            .registerComponent(MongoTransactionalExecutorProvider.class, c -> provider)
            );

            // when
            AxonConfiguration configuration = configurer.build();

            // then
            assertThat(configuration.getComponent(MongoTokenStoreConfiguration.class))
                    .isEqualTo(MongoTokenStoreConfiguration.DEFAULT);
        }

        @Test
        void constructsMongoTokenStoreWithExplicitlyRegisteredConfiguration() {
            // given
            MessagingConfigurer configurer = MessagingConfigurer.create().componentRegistry(
                    cr -> cr.registerComponent(MongoTemplate.class, c -> mongoTemplate)
                            .registerComponent(MongoTransactionalExecutorProvider.class, c -> provider)
                            .registerComponent(MongoTokenStoreConfiguration.class,
                                               c -> MongoTokenStoreConfiguration.DEFAULT.ensureIndexes(false))
            );

            // when
            AxonConfiguration configuration = configurer.build();
            configuration.getComponent(TokenStore.class);

            // then
            assertThat(configuration.getComponent(MongoTokenStoreConfiguration.class).ensureIndexes()).isFalse();
            verify(trackingTokensCollection, never()).createIndex(any(ClientSession.class),
                                                                  any(Bson.class),
                                                                  any(IndexOptions.class));
        }

        @Test
        void registersMongoDeadLetterQueueFactory() {
            // given
            MessagingConfigurer configurer = MessagingConfigurer.create().componentRegistry(
                    cr -> cr.registerComponent(MongoTemplate.class, c -> mongoTemplate)
                            .registerComponent(MongoTransactionalExecutorProvider.class, c -> provider)
            );

            // when
            AxonConfiguration configuration = configurer.build();

            // then
            assertThat(configuration.getComponent(SequencedDeadLetterQueueFactory.class))
                    .isInstanceOf(MongoSequencedDeadLetterQueueFactory.class);
        }

        @Test
        void registersTheDefaultDeadLetterQueueConfiguration() {
            // given
            MessagingConfigurer configurer = MessagingConfigurer.create().componentRegistry(
                    cr -> cr.registerComponent(MongoTemplate.class, c -> mongoTemplate)
                            .registerComponent(MongoTransactionalExecutorProvider.class, c -> provider)
            );

            // when
            AxonConfiguration configuration = configurer.build();

            // then
            assertThat(configuration.getComponent(MongoSequencedDeadLetterQueueConfiguration.class))
                    .isSameAs(MongoSequencedDeadLetterQueueConfiguration.DEFAULT);
        }

        @Test
        void keepsAnExplicitlyRegisteredDeadLetterQueueConfiguration() {
            // given
            MongoSequencedDeadLetterQueueConfiguration explicit =
                    MongoSequencedDeadLetterQueueConfiguration.DEFAULT.maxSequences(7);
            MessagingConfigurer configurer = MessagingConfigurer.create().componentRegistry(
                    cr -> cr.registerComponent(MongoTemplate.class, c -> mongoTemplate)
                            .registerComponent(MongoTransactionalExecutorProvider.class, c -> provider)
                            .registerComponent(MongoSequencedDeadLetterQueueConfiguration.class, c -> explicit)
            );

            // when
            AxonConfiguration configuration = configurer.build();
            configuration.getComponent(SequencedDeadLetterQueueFactory.class);

            // then
            assertThat(configuration.getComponent(MongoSequencedDeadLetterQueueConfiguration.class))
                    .isSameAs(explicit);
        }

        @Test
        void doesNotReplaceExplicitlyRegisteredTokenStore() {
            // given
            TokenStore explicitTokenStore = new InMemoryTokenStore() {
            };
            MessagingConfigurer configurer = MessagingConfigurer.create().componentRegistry(cr -> cr
                    .registerComponent(MongoTemplate.class, c -> mongoTemplate)
                    .registerComponent(MongoTransactionalExecutorProvider.class, c -> provider)
                    .registerComponent(TokenStore.class, c -> explicitTokenStore)
            );

            // when
            AxonConfiguration configuration = configurer.build();

            // then
            assertThat(configuration.getComponent(TokenStore.class)).isSameAs(explicitTokenStore);
        }

        @Test
        void doesNotReplaceAnExplicitlyRegisteredInMemoryTokenStore() {
            // given
            TokenStore explicitTokenStore = new InMemoryTokenStore();
            MessagingConfigurer configurer = MessagingConfigurer.create().componentRegistry(cr -> cr
                    .registerComponent(MongoTemplate.class, c -> mongoTemplate)
                    .registerComponent(MongoTransactionalExecutorProvider.class, c -> provider)
                    .registerComponent(TokenStore.class, c -> explicitTokenStore)
            );

            // when
            AxonConfiguration configuration = configurer.build();

            // then
            assertThat(configuration.getComponent(TokenStore.class)).isSameAs(explicitTokenStore);
        }

        @Test
        void doesNotReplaceANamedInMemoryTokenStore() {
            // given
            TokenStore replayTokenStore = new InMemoryTokenStore();
            MessagingConfigurer configurer = MessagingConfigurer.create().componentRegistry(cr -> cr
                    .registerComponent(MongoTemplate.class, c -> mongoTemplate)
                    .registerComponent(MongoTransactionalExecutorProvider.class, c -> provider)
                    .registerComponent(TokenStore.class, "replayTokenStore", c -> replayTokenStore)
            );

            // when
            AxonConfiguration configuration = configurer.build();

            // then
            assertThat(configuration.getComponent(TokenStore.class, "replayTokenStore")).isSameAs(replayTokenStore);
        }
    }

    @Nested
    class PerProcessorTokenStore {

        @Test
        void aProcessorWithoutItsOwnTokenStoreUsesTheMongoTokenStore() {
            // given
            MessagingConfigurer configurer = mongoConfigurer().eventProcessing(ep -> ep.pooledStreaming(
                    ps -> ps.processor(pooledProcessor("projection", c -> c))
            ));

            // when
            AxonConfiguration configuration = configurer.build();

            // then
            assertThat(processorTokenStore(configuration, "projection")).isInstanceOf(MongoTokenStore.class);
        }

        @Test
        void keepsTheInMemoryTokenStoreOneProcessorIsCustomizedWith() {
            // given
            TokenStore replayTokenStore = new InMemoryTokenStore();
            MessagingConfigurer configurer = mongoConfigurer().eventProcessing(ep -> ep.pooledStreaming(
                    ps -> ps.processor(pooledProcessor("replay", c -> c.tokenStore(replayTokenStore)))
            ));

            // when
            AxonConfiguration configuration = configurer.build();

            // then
            // the processor itself is built from its configuration and keeps the in-memory store...
            assertThat(configuration.getModuleConfiguration("EventProcessor[replay]")
                                    .map(m -> m.getComponent(PooledStreamingEventProcessorConfiguration.class))
                                    .orElseThrow()
                                    .tokenStore()).isSameAs(replayTokenStore);
            // ...so the TokenStore[replay] component, which the Axon Server EventProcessorControlService reads,
            // must be the same store
            assertThat(processorTokenStore(configuration, "replay")).isSameAs(replayTokenStore);
        }

        private MessagingConfigurer mongoConfigurer() {
            return MessagingConfigurer.create().componentRegistry(
                    cr -> cr.registerComponent(MongoTemplate.class, c -> mongoTemplate)
                            .registerComponent(MongoTransactionalExecutorProvider.class, c -> provider)
            );
        }

        private static PooledStreamingEventProcessorModule pooledProcessor(
                String name,
                UnaryOperator<PooledStreamingEventProcessorConfiguration> customization
        ) {
            SimpleEventHandlingComponent component = SimpleEventHandlingComponent.create("component");
            component.subscribe(new QualifiedName(String.class), (event, context) -> MessageStream.empty());
            return EventProcessorModule.pooledStreaming(name)
                                       .eventHandlingComponents(c -> c.declarative("component", cfg -> component))
                                       .customized((cfg, c) -> customization.apply(
                                               c.eventSource(new AsyncInMemoryStreamableEventSource())
                                       ));
        }

        private static TokenStore processorTokenStore(Configuration configuration, String processorName) {
            return configuration.getModuleConfiguration("EventProcessor[" + processorName + "]")
                                .flatMap(m -> m.getOptionalComponent(TokenStore.class,
                                                                     "TokenStore[" + processorName + "]"))
                                .orElseThrow();
        }
    }

    @Nested
    class WithoutMongoTemplate {

        @Test
        void aMongoClientAloneDoesNotActivateTheEnhancer() {
            // given
            MessagingConfigurer configurer = MessagingConfigurer.create().componentRegistry(
                    cr -> cr.registerComponent(MongoClient.class, c -> mongoClient)
                            .registerComponent(MongoTransactionalExecutorProvider.class, c -> provider)
            );

            // when
            AxonConfiguration configuration = configurer.build();

            // then
            assertThat(configuration.getComponent(TokenStore.class)).isInstanceOf(InMemoryTokenStore.class);
            assertThat(configuration.getOptionalComponent(MongoTemplate.class)).isEmpty();
        }

        @Test
        void keepsDefaultTokenStoreAndRegistersNoDeadLetterQueueFactory() {
            // given
            MessagingConfigurer configurer = MessagingConfigurer.create();

            // when
            AxonConfiguration configuration = configurer.build();

            // then
            assertThat(configuration.getComponent(TokenStore.class)).isInstanceOf(InMemoryTokenStore.class);
            assertThat(configuration.getOptionalComponent(SequencedDeadLetterQueueFactory.class)).isEmpty();
        }
    }
}
