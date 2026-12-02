/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.extensions.mongo;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import org.axonframework.messaging.GenericMessage;
import org.axonframework.messaging.unitofwork.DefaultUnitOfWork;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import static org.junit.jupiter.api.Assertions.assertEquals;

@Testcontainers
class MongoNonTransactionalProcessingIT {

    @Container
    static final GenericContainer<?> MONGO = new GenericContainer<>(DockerImageName.parse("mongo:7.0"))
            .withExposedPorts(27017).withCommand("mongod", "--bind_ip_all");

    private MongoClient client;
    private MongoCollection<Document> collection;

    @BeforeEach
    void setUp() {
        client = MongoClients.create("mongodb://" + MONGO.getHost() + ":" + MONGO.getMappedPort(27017));
        collection = DefaultMongoTemplate.builder().mongoDatabase(client, "nontransactional")
                                         .trackingTokensCollectionName("documents").build().trackingTokensCollection();
        collection.drop();
    }

    @AfterEach
    void close() {
        client.close();
    }

    @Nested
    class WithoutMongoTransactionManager {

        @Test
        void workOutsideProcessingContextStillRunsOnStandaloneMongo() {
            // given / when
            collection.insertOne(new Document("_id", "outside"));

            // then
            System.out.println("OUTSIDE_CONTEXT_DOCUMENTS=" + collection.countDocuments());
            assertEquals(1, collection.countDocuments());
        }

        @Test
        void workInsideNonTransactionalProcessingContextStillRuns() {
            // given
            DefaultUnitOfWork<GenericMessage<String>> unitOfWork = DefaultUnitOfWork.startAndGet(new GenericMessage<>("probe"));

            // when
            unitOfWork.execute(() -> collection.insertOne(new Document("_id", "inside")));

            // then
            System.out.println("INSIDE_CONTEXT_DOCUMENTS=" + collection.countDocuments());
            assertEquals(1, collection.countDocuments());
        }
    }
}
