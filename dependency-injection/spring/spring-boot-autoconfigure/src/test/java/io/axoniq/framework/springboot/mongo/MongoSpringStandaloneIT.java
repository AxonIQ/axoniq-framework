/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.springboot.mongo;

import com.mongodb.MongoException;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.*;

@Testcontainers
class MongoSpringStandaloneIT {

    @Container
    static final GenericContainer<?> MONGO = new GenericContainer<>(DockerImageName.parse("mongo:7.0"))
            .withExposedPorts(27017).withCommand("mongod", "--bind_ip_all");

    @Nested
    class TransactionsOnStandaloneMongo {

        @Test
        void transactionalWriteIsRejectedByTheServer() {
            // given
            try (MongoClient client = MongoClients.create("mongodb://" + MONGO.getHost()
                                                                  + ":" + MONGO.getMappedPort(27017))) {
                SimpleMongoClientDatabaseFactory factory = new SimpleMongoClientDatabaseFactory(client, "standalone");
                SpringMongoTemplate template = SpringMongoTemplate.builder().factory(factory).build();
                SpringMongoTransactionManager manager = new SpringMongoTransactionManager(new MongoTransactionManager(factory));
                org.axonframework.messaging.core.unitofwork.transaction.Transaction transaction = manager.startTransaction();

                // when / then
                try {
                    Throwable error = catchThrowable(() -> template.trackingTokensCollection()
                            .insertOne(new Document("_id", "transactional")));
                    assertThat(error).isNotNull();
                    while (error.getCause() != null) {
                        error = error.getCause();
                    }
                    assertThat(error).isInstanceOf(MongoException.class);
                    assertThat(((MongoException) error).getCode()).isEqualTo(20);
                    System.out.println("STANDALONE_TRANSACTION=MongoError20");
                } finally {
                    transaction.rollback();
                }
            }
        }
    }
}
