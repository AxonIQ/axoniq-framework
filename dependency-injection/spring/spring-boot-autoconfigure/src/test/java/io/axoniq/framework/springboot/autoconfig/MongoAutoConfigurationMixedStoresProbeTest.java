/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.springboot.autoconfig;

import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.springboot.mongo.MockMongoDatabaseFactory;
import io.axoniq.framework.springboot.mongo.SpringMongoTransactionManager;
import org.axonframework.extension.springboot.autoconfig.JdbcTransactionAutoConfiguration;
import org.axonframework.extension.springboot.autoconfig.JpaTransactionAutoConfiguration;
import org.axonframework.extension.springboot.autoconfig.NoOpTransactionAutoConfiguration;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration;
import org.springframework.boot.autoconfigure.transaction.TransactionAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.transaction.PlatformTransactionManager;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Probe for the PR 823 review: the {@link MongoAutoConfiguration} together with the Axon Framework transaction
 * auto-configurations, instead of on its own.
 * <p>
 * In Axon Framework 4, an application with JPA and the MongoDB extension got the JPA {@code TransactionManager}, and
 * the {@code MongoTokenStore} still wrote its tokens (outside a MongoDB transaction). On the PR head, the processing
 * context of the JPA {@code TransactionManager} has no MongoDB executor, so every MongoDB component that asks for one
 * gets {@code null}.
 *
 * @author Mateusz Nowak
 */
class MongoAutoConfigurationMixedStoresProbeTest {

    private static final AutoConfigurations AXON_TRANSACTION_CONFIGS = AutoConfigurations.of(
            NoOpTransactionAutoConfiguration.class,
            JpaTransactionAutoConfiguration.class,
            JdbcTransactionAutoConfiguration.class,
            MongoAutoConfiguration.class
    );

    private ApplicationContextRunner mongoApp() {
        return new ApplicationContextRunner()
                .withConfiguration(AXON_TRANSACTION_CONFIGS)
                .withPropertyValues("axon.axonserver.enabled=false")
                .withBean(MongoDatabaseFactory.class, () -> MockMongoDatabaseFactory.create("probe"));
    }

    @Test
    void mongoOnlyAppGetsTheMongoTransactionManagerNextToTheNoOpFallback() {
        mongoApp().run(context -> {
            assertThat(context).hasNotFailed();
            assertThat(context.getBean(TransactionManager.class)).isInstanceOf(SpringMongoTransactionManager.class);
        });
    }

    @Test
    void jpaAndMongoAppHandsMongoComponentsAnExecutorInTheProcessingContext() {
        mongoApp().withConfiguration(AutoConfigurations.of(DataSourceAutoConfiguration.class,
                                                           HibernateJpaAutoConfiguration.class,
                                                           TransactionAutoConfiguration.class))
                  .withPropertyValues("spring.datasource.url=jdbc:hsqldb:mem:probe",
                                      "spring.jpa.hibernate.ddl-auto=none")
                  .run(context -> {
                      assertThat(context).hasNotFailed();
                      TransactionManager axonTm = context.getBean(TransactionManager.class);
                      System.out.println("PROBE axon TransactionManager = " + axonTm.getClass().getName());
                      System.out.println("PROBE PlatformTransactionManager beans = "
                                                 + context.getBeansOfType(PlatformTransactionManager.class).keySet());
                      try {
                          context.getBean(PlatformTransactionManager.class);
                          System.out.println("PROBE unqualified PlatformTransactionManager lookup -> unique");
                      } catch (Exception e) {
                          System.out.println("PROBE unqualified PlatformTransactionManager lookup -> "
                                                     + e.getClass().getSimpleName());
                      }

                      MongoTransactionalExecutorProvider provider =
                              context.getBean(MongoTransactionalExecutorProvider.class);
                      var unitOfWorkFactory = new TransactionalUnitOfWorkFactory(
                              axonTm, new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE)
                      );
                      Object executor = unitOfWorkFactory.create().executeWithResult(
                              pc -> CompletableFuture.completedFuture(provider.findTransactionalExecutor(pc))
                      ).get(30, TimeUnit.SECONDS);
                      System.out.println("PROBE Mongo executor in the processing context = " + executor);

                      assertThat(executor).isNotNull();
                  });
    }
}
