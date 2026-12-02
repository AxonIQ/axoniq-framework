/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.springboot.autoconfig;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.axonframework.extension.springboot.autoconfig.JdbcTransactionAutoConfiguration;
import org.axonframework.extension.springboot.autoconfig.NoOpTransactionAutoConfiguration;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;

class MongoAutoConfigurationOrderingTest {
    private MongoClient client;
    private ApplicationContextRunner runner;

    @BeforeEach
    void setUp() {
        client = MongoClients.create("mongodb://localhost:27017");
        runner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(MongoAutoConfiguration.class,
                        JdbcTransactionAutoConfiguration.class, NoOpTransactionAutoConfiguration.class))
                .withBean(MongoDatabaseFactory.class, () -> new SimpleMongoClientDatabaseFactory(client, "ordering"))
                .withPropertyValues("axon.mongo.token-store.enabled=false", "axon.mongo.saga-store.enabled=false");
    }

    @AfterEach
    void close() {
        client.close();
    }

    @Nested
    class TransactionManagerSelection {

        @Test
        void mongoWinsOverTheNoOpFallback() {
            // given / when
            runner.run(context -> {
                // then
                assertThat(context).hasNotFailed();
                System.out.println("DEFAULT_AXON_MANAGER=" + context.getBean(TransactionManager.class).getClass().getName());
                assertThat(context.getBean(TransactionManager.class).getClass().getSimpleName())
                        .isEqualTo("SpringMongoTransactionManager");
            });
        }

        @Test
        void primaryJdbcManagerWinsInMixedApplications() {
            // given
            DataSource source = new DriverManagerDataSource("jdbc:hsqldb:mem:ordering", "sa", "");

            // when
            runner.withBean(DataSource.class, () -> source)
                  .withBean("jdbcTransactionManager", DataSourceTransactionManager.class,
                            () -> new DataSourceTransactionManager(source), definition -> definition.setPrimary(true))
                  .run(context -> {
                      // then
                      assertThat(context).hasNotFailed();
                      System.out.println("MIXED_AXON_MANAGER=" + context.getBean(TransactionManager.class).getClass().getName());
                      assertThat(context.getBean(TransactionManager.class).getClass().getSimpleName())
                              .isEqualTo("SpringTransactionManager");
                      assertThat(context).hasBean("mongoTransactionManager");
                  });
        }

        @Test
        void twoUnqualifiedPlatformManagersRemainAmbiguous() {
            // given
            DataSource source = new DriverManagerDataSource("jdbc:hsqldb:mem:ordering", "sa", "");

            // when
            runner.withBean(DataSource.class, () -> source)
                  .withBean("jdbcTransactionManager", DataSourceTransactionManager.class,
                            () -> new DataSourceTransactionManager(source))
                  .run(context -> {
                      // then
                      assertThat(context).hasFailed();
                      System.out.println("MIXED_WITHOUT_PRIMARY=" + context.getStartupFailure().getMessage());
                      assertThat(context.getStartupFailure()).hasRootCauseInstanceOf(
                              org.springframework.beans.factory.NoUniqueBeanDefinitionException.class);
                  });
        }
    }
}
