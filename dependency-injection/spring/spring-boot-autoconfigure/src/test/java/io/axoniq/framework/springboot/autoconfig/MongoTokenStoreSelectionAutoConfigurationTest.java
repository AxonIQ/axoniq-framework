/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.springboot.autoconfig;

import io.axoniq.framework.mongo.token.MongoTokenStore;
import io.axoniq.framework.springboot.mongo.MockMongoDatabaseFactory;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.data.jpa.JpaRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.EnableMBeanExport;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.jmx.support.RegistrationPolicy;
import org.springframework.test.context.ContextConfiguration;

import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Test class validating which {@link TokenStore} the Axon configuration uses in a Spring Boot application that has a
 * {@link MongoDatabaseFactory}.
 *
 * @author Mateusz Nowak
 */
class MongoTokenStoreSelectionAutoConfigurationTest {

    private ApplicationContextRunner testContext;

    @BeforeEach
    void setUp() {
        testContext = new ApplicationContextRunner()
                .withUserConfiguration(TestContext.class)
                .withBean(MongoDatabaseFactory.class, () -> MockMongoDatabaseFactory.create("db"))
                .withPropertyValues("axon.axonserver.enabled=false",
                                    "axon.postgresql.enabled=false",
                                    "axon.workflow.enabled=false",
                                    "axon.mongo.token-store.ensure-indexes=false");
    }

    @Test
    void usesTheMongoTokenStoreByDefault() {
        testContext.run(context -> assertThat(
                context.getBean(AxonConfiguration.class).getComponent(TokenStore.class)
        ).isInstanceOf(MongoTokenStore.class));
    }

    @Test
    void keepsAnInMemoryTokenStoreBeanTheUserDeclared() {
        testContext.withUserConfiguration(InMemoryTokenStoreContext.class)
                   .run(context -> assertThat(
                           context.getBean(AxonConfiguration.class).getComponent(TokenStore.class)
                   ).isInstanceOf(InMemoryTokenStore.class));
    }

    @Test
    void ignoresTheAxonFramework4PropertyThatDisabledTheMongoTokenStore() {
        testContext.withPropertyValues("axon.mongo.token-store.enabled=false")
                   .run(context -> assertThat(
                           context.getBean(AxonConfiguration.class).getComponent(TokenStore.class)
                   ).isInstanceOf(MongoTokenStore.class));
    }

    @Test
    void yieldsToTheJdbcTokenStoreWhenADataSourceIsPresent() {
        testContext.withBean(DataSource.class, () -> mock(DataSource.class))
                   .run(context -> assertThat(
                           context.getBean(AxonConfiguration.class)
                                  .getComponent(TokenStore.class)
                                  .getClass()
                                  .getSimpleName()
                   ).isEqualTo("JdbcTokenStore"));
    }

    @ContextConfiguration
    @EnableAutoConfiguration(exclude = {
            JpaRepositoriesAutoConfiguration.class,
            HibernateJpaAutoConfiguration.class,
            DataSourceAutoConfiguration.class
    })
    @EnableMBeanExport(registration = RegistrationPolicy.IGNORE_EXISTING)
    private static class TestContext {

    }

    private static class InMemoryTokenStoreContext {

        @Bean
        public TokenStore tokenStore() {
            return new InMemoryTokenStore();
        }
    }
}
