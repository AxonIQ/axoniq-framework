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
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;

class MongoTransactionManagerBeanNameTest {

    @Nested
    class ExistingBeanReferences {

        @Test
        void preservesTheTransactionManagerBeanName() {
            // given
            try (MongoClient client = MongoClients.create("mongodb://localhost:27017")) {
                MongoDatabaseFactory factory = new SimpleMongoClientDatabaseFactory(client, "bean-name-probe");
                new ApplicationContextRunner()
                        .withConfiguration(AutoConfigurations.of(MongoAutoConfiguration.class))
                        .withBean(MongoDatabaseFactory.class, () -> factory)
                        .withPropertyValues("axon.mongo.token-store.enabled=false",
                                            "axon.mongo.saga-store.enabled=false",
                                            "axon.mongo.event-store.enabled=false")
                        // when
                        .run(context -> {
                            // then
                            assertThat(context).hasNotFailed();
                            System.out.println("AXON_TRANSACTION_BEANS="
                                                       + Arrays.toString(context.getBeanNamesForType(
                                                               TransactionManager.class)));
                            assertThat(context).hasBean("transactionManager");
                            assertThat(context.getBean("transactionManager")).isInstanceOf(TransactionManager.class);
                        });
            }
        }
    }
}
