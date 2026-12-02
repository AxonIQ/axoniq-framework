/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.mongo.transaction;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.axoniq.framework.mongo.util.MongoTestImage;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class MongoNonTransactionalProcessingIT {

    @Container
    static final GenericContainer<?> MONGO = new GenericContainer<>(DockerImageName.parse(MongoTestImage.NAME))
            .withExposedPorts(27017).withCommand("mongod", "--bind_ip_all");

    private MongoClient client;
    private MongoCollection<Document> collection;
    private MongoTransactionalExecutorProvider provider;

    @BeforeEach
    void setUp() {
        client = MongoClients.create("mongodb://" + MONGO.getHost() + ":" + MONGO.getMappedPort(27017));
        collection = client.getDatabase("nontransactional").getCollection("documents");
        collection.drop();
        provider = new MongoTransactionalExecutorProvider(client);
    }

    @AfterEach
    void close() {
        client.close();
    }

    @Nested
    class WithoutMongoTransactionManager {

        @Test
        void workOutsideProcessingContextStillRunsOnStandaloneMongo() throws Exception {
            // given / when
            provider.getTransactionalExecutor(null)
                    .accept(session -> collection.insertOne(session, new Document("_id", "outside")))
                    .get(10, TimeUnit.SECONDS);

            // then
            System.out.println("OUTSIDE_CONTEXT_DOCUMENTS=" + collection.countDocuments());
            assertThat(collection.countDocuments()).isEqualTo(1);
        }

        @Test
        void workInsideNonTransactionalProcessingContextStillRuns() throws Exception {
            // given
            var factory = new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE);

            // when
            factory.create().executeWithResult(context -> provider.getTransactionalExecutor(context)
                    .accept(session -> collection.insertOne(session, new Document("_id", "inside"))))
                   .get(10, TimeUnit.SECONDS);

            // then
            System.out.println("INSIDE_CONTEXT_DOCUMENTS=" + collection.countDocuments());
            assertThat(collection.countDocuments()).isEqualTo(1);
        }
    }
}
