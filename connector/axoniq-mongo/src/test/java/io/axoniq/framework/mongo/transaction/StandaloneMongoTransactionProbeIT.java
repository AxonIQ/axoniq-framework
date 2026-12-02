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
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Probe for the PR 823 review: a standalone MongoDB server (no replica set), which Axon Framework 4's
 * {@code DefaultMongoTemplate} with any {@code TransactionManager} supported.
 * <p>
 * The first test expects what Axon Framework 4 users got on standalone MongoDB (the write succeeds) and fails on the PR
 * head, as the {@link ClientSessionTransactionManager} is the only transaction manager this module offers and it always
 * opens a multi-document transaction. The second test shows the path without a processing context still works.
 *
 * @author Mateusz Nowak
 */
@Testcontainers
class StandaloneMongoTransactionProbeIT {

    @Container
    private static final GenericContainer<?> STANDALONE =
            new GenericContainer<>(MongoTestImage.NAME).withExposedPorts(27017);

    private MongoClient mongoClient;
    private MongoCollection<Document> collection;
    private MongoTransactionalExecutorProvider provider;

    @BeforeEach
    void setUp() {
        mongoClient = MongoClients.create(
                "mongodb://" + STANDALONE.getHost() + ":" + STANDALONE.getMappedPort(27017) + "/probe"
        );
        collection = mongoClient.getDatabase("probe").getCollection("documents");
        collection.drop();
        provider = new MongoTransactionalExecutorProvider(mongoClient);
    }

    @AfterEach
    void tearDown() {
        mongoClient.close();
    }

    @Test
    void writeInAProcessingContextSucceedsOnStandaloneMongo() {
        // given
        var unitOfWorkFactory = new TransactionalUnitOfWorkFactory(
                new ClientSessionTransactionManager(mongoClient),
                new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE)
        );

        // when / then
        assertThatCode(() -> unitOfWorkFactory.create().executeWithResult(
                context -> provider.getTransactionalExecutor(context)
                                   .accept(session -> collection.insertOne(session, new Document("_id", "a")))
        ).get(30, TimeUnit.SECONDS)).doesNotThrowAnyException();
        assertThat(collection.countDocuments()).isEqualTo(1);
    }

    @Test
    void writeWithoutAProcessingContextSucceedsOnStandaloneMongo() throws Exception {
        // when
        provider.getTransactionalExecutor(null)
                .accept(session -> collection.insertOne(session, new Document("_id", "b")))
                .get(30, TimeUnit.SECONDS);

        // then
        assertThat(collection.countDocuments()).isEqualTo(1);
    }
}
