/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.springboot.autoconfig;

import io.axoniq.framework.messaging.eventhandling.deadletter.SequencedDeadLetterQueueFactory;
import io.axoniq.framework.mongo.MongoTemplate;
import io.axoniq.framework.mongo.deadletter.MongoSequencedDeadLetterQueueConfiguration;
import io.axoniq.framework.mongo.deadletter.MongoSequencedDeadLetterQueueFactory;
import io.axoniq.framework.mongo.token.MongoTokenStore;
import io.axoniq.framework.mongo.token.MongoTokenStoreConfiguration;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.springboot.mongo.MockMongoDatabaseFactory;
import io.axoniq.framework.springboot.mongo.SpringMongoTemplate;
import io.axoniq.framework.springboot.mongo.SpringMongoTransactionManager;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.extension.springboot.autoconfig.ConverterAutoConfiguration;
import org.axonframework.extension.springboot.autoconfig.Jackson2ConverterAutoConfiguration;
import org.axonframework.extension.springboot.autoconfig.Jackson2MapperAutoConfiguration;
import org.axonframework.messaging.core.unitofwork.transaction.NoTransactionManager;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.data.jpa.JpaRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.EnableMBeanExport;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.jmx.support.RegistrationPolicy;
import org.springframework.test.context.ContextConfiguration;

import java.time.Duration;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.*;

/**
 * Test class validating the {@link MongoAxonAutoConfiguration} and the {@link MongoTransactionAutoConfiguration}
 * without a MongoDB instance. The components that the
 * {@link io.axoniq.framework.mongo.configuration.MongoConfigurationEnhancer} builds from them are validated by the
 * {@link MongoSpringBootAutoConfigurationIT}. The {@code TokenStoreSelection} tests run against a complete Spring Boot
 * auto-configuration to validate which {@link TokenStore} the Axon configuration ends up with.
 *
 * @author Steven van Beelen
 */
class MongoAutoConfigurationTest {

    private static final String DEFAULT_DATABASE = "default-axoniq-db";

    private ApplicationContextRunner testContext;

    @BeforeEach
    void setUp() {
        testContext = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class,
                                                         Jackson2MapperAutoConfiguration.class,
                                                         Jackson2ConverterAutoConfiguration.class,
                                                         ConverterAutoConfiguration.class,
                                                         MongoAutoConfiguration.class,
                                                         MongoDeadLetterQueueAutoConfiguration.class))
                .withPropertyValues("axon.axonserver.enabled=false",
                                    "axon.converter.general=jackson2",
                                    "axon.converter.messages=jackson2",
                                    "axon.converter.events=jackson2");
    }

    private ApplicationContextRunner withDatabaseFactory() {
        return testContext.withBean(MongoDatabaseFactory.class,
                                    () -> MockMongoDatabaseFactory.create(DEFAULT_DATABASE));
    }

    @Nested
    class WithMongoDatabaseFactory {

        @Test
        void registersTheSpringMongoTemplate() {
            withDatabaseFactory().run(context -> {
                assertThat(context).hasSingleBean(MongoTemplate.class);
                assertThat(context.getBean(MongoTemplate.class)).isInstanceOf(SpringMongoTemplate.class);
            });
        }

        @Test
        void registersTheTransactionComponentsInTheSameWayAsAxonFramework4() {
            withDatabaseFactory().run(context -> {
                assertThat(context).hasSingleBean(MongoTransactionalExecutorProvider.class);
                assertThat(context).hasSingleBean(MongoTransactionManager.class);
                assertThat(context).hasSingleBean(TransactionManager.class);
                assertThat(context.getBean(TransactionManager.class)).isInstanceOf(SpringMongoTransactionManager.class);
            });
        }

        @Test
        void userDeclaredMongoTransactionManagerIsWrappedByTheAxonTransactionManager() {
            MongoTransactionManager custom = new MongoTransactionManager(
                    MockMongoDatabaseFactory.create(DEFAULT_DATABASE)
            );
            withDatabaseFactory().withBean(MongoTransactionManager.class, () -> custom).run(context -> {
                assertThat(context).hasSingleBean(MongoTransactionManager.class);
                assertThat(context.getBean(MongoTransactionManager.class)).isSameAs(custom);
                assertThat(context.getBean(TransactionManager.class)).isInstanceOf(SpringMongoTransactionManager.class);
            });
        }

        @Test
        void userDeclaredTransactionManagerWins() {
            TransactionManager custom = NoTransactionManager.instance();
            withDatabaseFactory().withBean(TransactionManager.class, () -> custom).run(context -> {
                assertThat(context).hasSingleBean(TransactionManager.class);
                assertThat(context.getBean(TransactionManager.class)).isSameAs(custom);
            });
        }

        @Test
        void usesDefaultDatabaseOfTheFactoryWhenNoDatabaseNameIsConfigured() {
            withDatabaseFactory().run(context -> {
                MongoTemplate template = context.getBean(MongoTemplate.class);

                assertThat(template.trackingTokensCollection().getNamespace().getDatabaseName())
                        .isEqualTo(DEFAULT_DATABASE);
                assertThat(template.trackingTokensCollection().getNamespace().getCollectionName())
                        .isEqualTo("trackingtokens");
                assertThat(template.deadLetterCollection().getNamespace().getCollectionName())
                        .isEqualTo("deadletters");
            });
        }

        @Test
        void honoursConfiguredDatabaseName() {
            withDatabaseFactory().withPropertyValues("axon.mongo.database-name=custom-axoniq-db").run(context -> {
                MongoTemplate template = context.getBean(MongoTemplate.class);

                assertThat(template.trackingTokensCollection().getNamespace().getDatabaseName())
                        .isEqualTo("custom-axoniq-db");
                assertThat(template.deadLetterCollection().getNamespace().getDatabaseName())
                        .isEqualTo("custom-axoniq-db");
            });
        }

        @Test
        void userDeclaredMongoTemplateWins() {
            MongoDatabaseFactory factory = MockMongoDatabaseFactory.create(DEFAULT_DATABASE);
            testContext.withBean(MongoDatabaseFactory.class, () -> factory)
                       .withBean("customTemplate", MongoTemplate.class,
                                 () -> SpringMongoTemplate.builder()
                                                          .factory(factory)
                                                          .trackingTokensCollectionName("my-tokens")
                                                          .deadLetterCollectionName("my-letters")
                                                          .build())
                       .run(context -> {
                           assertThat(context).hasSingleBean(MongoTemplate.class);
                           assertThat(context).hasBean("customTemplate");
                           assertThat(context.getBean(MongoTemplate.class).trackingTokensCollection().getNamespace()
                                             .getCollectionName()).isEqualTo("my-tokens");
                       });
        }
    }

    @Nested
    class TokenStoreConfiguration {

        @Test
        void defaultsToTheDefaultConfigurationOfTheStore() {
            withDatabaseFactory().run(context -> assertThat(context.getBean(MongoTokenStoreConfiguration.class))
                    .isEqualTo(MongoTokenStoreConfiguration.DEFAULT));
        }

        @Test
        void bindsTheTokenStoreProperties() {
            withDatabaseFactory().withPropertyValues("axon.mongo.token-store.node-id=node-1",
                                                     "axon.mongo.token-store.ensure-indexes=false")
                                 .run(context -> {
                                     MongoTokenStoreConfiguration result =
                                             context.getBean(MongoTokenStoreConfiguration.class);

                                     assertThat(result.nodeId()).isEqualTo("node-1");
                                     assertThat(result.ensureIndexes()).isFalse();
                                 });
        }

        @Test
        void claimTimeoutComesFromTheSharedTokenStoreProperty() {
            withDatabaseFactory().withPropertyValues("axon.eventhandling.tokenstore.claim-timeout=42s")
                                 .run(context -> assertThat(
                                         context.getBean(MongoTokenStoreConfiguration.class).claimTimeout()
                                 ).isEqualTo(Duration.ofSeconds(42)));
        }

        @Test
        void userDeclaredConfigurationWins() {
            MongoTokenStoreConfiguration custom = MongoTokenStoreConfiguration.DEFAULT.nodeId("declared");
            withDatabaseFactory().withBean(MongoTokenStoreConfiguration.class, () -> custom)
                                 .withPropertyValues("axon.mongo.token-store.node-id=from-properties")
                                 .run(context -> assertThat(context.getBean(MongoTokenStoreConfiguration.class))
                                         .isSameAs(custom));
        }
    }

    @Nested
    class TokenStoreSelection {

        private ApplicationContextRunner selectionContext;

        @BeforeEach
        void setUp() {
            selectionContext = new ApplicationContextRunner()
                    .withUserConfiguration(SelectionTestContext.class)
                    .withBean(MongoDatabaseFactory.class, () -> MockMongoDatabaseFactory.create("db"))
                    .withPropertyValues("axon.axonserver.enabled=false",
                                        "axon.postgresql.enabled=false",
                                        "axon.workflow.enabled=false",
                                        "axon.mongo.token-store.ensure-indexes=false");
        }

        @Test
        void usesTheMongoTokenStoreByDefault() {
            selectionContext.run(context -> assertThat(
                    context.getBean(AxonConfiguration.class).getComponent(TokenStore.class)
            ).isInstanceOf(MongoTokenStore.class));
        }

        @Test
        void keepsAnInMemoryTokenStoreBeanTheUserDeclared() {
            selectionContext.withUserConfiguration(InMemoryTokenStoreContext.class)
                            .run(context -> assertThat(
                                    context.getBean(AxonConfiguration.class).getComponent(TokenStore.class)
                            ).isInstanceOf(InMemoryTokenStore.class));
        }

        @Test
        void ignoresTheAxonFramework4PropertyThatDisabledTheMongoTokenStore() {
            selectionContext.withPropertyValues("axon.mongo.token-store.enabled=false")
                            .run(context -> assertThat(
                                    context.getBean(AxonConfiguration.class).getComponent(TokenStore.class)
                            ).isInstanceOf(MongoTokenStore.class));
        }

        @Test
        void yieldsToTheJdbcTokenStoreWhenADataSourceIsPresent() {
            selectionContext.withBean(DataSource.class, () -> mock(DataSource.class))
                            .run(context -> assertThat(
                                    context.getBean(AxonConfiguration.class)
                                           .getComponent(TokenStore.class)
                                           .getClass()
                                           .getSimpleName()
                            ).isEqualTo("JdbcTokenStore"));
        }
    }

    @Nested
    class DeadLetterQueueConfiguration {

        @Test
        void defaultsToTheDefaultConfigurationOfTheQueue() {
            withDatabaseFactory().run(context -> assertThat(
                    context.getBean(MongoSequencedDeadLetterQueueConfiguration.class)
            ).isEqualTo(MongoSequencedDeadLetterQueueConfiguration.DEFAULT));
        }

        @Test
        void bindsTheDeadLetterQueueProperties() {
            withDatabaseFactory().withPropertyValues("axon.mongo.dead-letter-queue.max-sequences=5",
                                                     "axon.mongo.dead-letter-queue.claim-duration=2m",
                                                     "axon.mongo.dead-letter-queue.allow-disk-use=false")
                                 .run(context -> {
                                     MongoSequencedDeadLetterQueueConfiguration result =
                                             context.getBean(MongoSequencedDeadLetterQueueConfiguration.class);

                                     assertThat(result.maxSequences()).isEqualTo(5);
                                     assertThat(result.claimDuration()).isEqualTo(Duration.ofMinutes(2));
                                     assertThat(result.allowDiskUse()).isFalse();
                                 });
        }

        @Test
        void userDeclaredConfigurationWins() {
            MongoSequencedDeadLetterQueueConfiguration custom =
                    MongoSequencedDeadLetterQueueConfiguration.DEFAULT.maxSequences(3);
            withDatabaseFactory().withBean(MongoSequencedDeadLetterQueueConfiguration.class, () -> custom)
                                 .withPropertyValues("axon.mongo.dead-letter-queue.max-sequences=5")
                                 .run(context -> assertThat(
                                         context.getBean(MongoSequencedDeadLetterQueueConfiguration.class)
                                 ).isSameAs(custom));
        }

        @Test
        void isNotRegisteredWhenTheDeadLetterQueueIsNotOnTheClasspath() {
            withDatabaseFactory().withClassLoader(new FilteredClassLoader(SequencedDeadLetterQueueFactory.class))
                                 .run(context -> assertThat(context)
                                         .doesNotHaveBean(MongoSequencedDeadLetterQueueConfiguration.class));
        }
    }

    @Nested
    class DeadLetterQueueFactory {

        @Test
        void registersTheMongoFactoryAsABeanAsTheDeadLetterQueueSupportOnlyActsOnAFactoryBean() {
            withDatabaseFactory().run(context -> {
                assertThat(context).hasSingleBean(SequencedDeadLetterQueueFactory.class);
                assertThat(context.getBean(SequencedDeadLetterQueueFactory.class))
                        .isInstanceOf(MongoSequencedDeadLetterQueueFactory.class);
            });
        }

        @Test
        void userDeclaredFactoryWins() {
            SequencedDeadLetterQueueFactory custom = (processingGroup, configuration) -> {
                throw new UnsupportedOperationException();
            };
            withDatabaseFactory().withBean(SequencedDeadLetterQueueFactory.class, () -> custom).run(context -> {
                assertThat(context).hasSingleBean(SequencedDeadLetterQueueFactory.class);
                assertThat(context.getBean(SequencedDeadLetterQueueFactory.class)).isSameAs(custom);
            });
        }

        @Test
        void isNotRegisteredWithoutAMongoDatabaseFactory() {
            testContext.run(context -> assertThat(context).doesNotHaveBean(SequencedDeadLetterQueueFactory.class));
        }
    }

    @Nested
    class WithoutMongoDatabaseFactory {

        @Test
        void registersNothing() {
            testContext.run(context -> {
                assertThat(context).doesNotHaveBean(MongoTemplate.class);
                assertThat(context).doesNotHaveBean(MongoTokenStoreConfiguration.class);
                assertThat(context).doesNotHaveBean(MongoSequencedDeadLetterQueueConfiguration.class);
                assertThat(context).doesNotHaveBean(MongoTransactionalExecutorProvider.class);
            });
        }

        @Test
        void backsOffWhenMongoTokenStoreClassIsAbsent() {
            withDatabaseFactory().withClassLoader(new FilteredClassLoader(MongoTokenStore.class))
                                 .run(context -> assertThat(context).doesNotHaveBean(MongoTemplate.class));
        }
    }

    @ContextConfiguration
    @EnableAutoConfiguration(exclude = {
            JpaRepositoriesAutoConfiguration.class,
            HibernateJpaAutoConfiguration.class,
            DataSourceAutoConfiguration.class
    })
    @EnableMBeanExport(registration = RegistrationPolicy.IGNORE_EXISTING)
    private static class SelectionTestContext {

    }

    private static class InMemoryTokenStoreContext {

        @Bean
        public TokenStore tokenStore() {
            return new InMemoryTokenStore();
        }
    }
}
