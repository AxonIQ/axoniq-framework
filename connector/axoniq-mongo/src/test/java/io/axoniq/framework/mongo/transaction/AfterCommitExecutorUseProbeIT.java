/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.mongo.transaction;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.axoniq.framework.mongo.util.MongoTestImage;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Probe for the PR 823 review (confirms the existing review thread): the executor bound by the
 * {@link ClientSessionTransactionManager} is first used after the commit phase.
 *
 * @author Mateusz Nowak
 */
@Testcontainers
class AfterCommitExecutorUseProbeIT {

    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet();

    @Test
    void writeInTheAfterCommitPhaseIsCommittedAndItsSessionClosed() throws Exception {
        // given
        try (MongoClient mongoClient = MongoClients.create(MONGO.getReplicaSetUrl("probe"))) {
            MongoCollection<Document> collection = mongoClient.getDatabase("probe").getCollection("documents");
            collection.drop();
            mongoClient.getDatabase("probe").createCollection("documents");
            List<ClientSession> sessions = new CopyOnWriteArrayList<>();
            var provider = new MongoTransactionalExecutorProvider(mongoClient);
            var unitOfWorkFactory = new TransactionalUnitOfWorkFactory(
                    new ClientSessionTransactionManager(() -> {
                        ClientSession session = mongoClient.startSession();
                        sessions.add(session);
                        return session;
                    }),
                    new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE)
            );

            // when
            CompletableFuture<Void> afterCommitWrite = new CompletableFuture<>();
            unitOfWorkFactory.create().executeWithResult(context -> {
                context.runOnAfterCommit(c -> provider.getTransactionalExecutor(c)
                                                      .accept(s -> collection.insertOne(s, new Document("_id", "x")))
                                                      .whenComplete((r, e) -> afterCommitWrite.complete(null)));
                return CompletableFuture.completedFuture(null);
            }).get(30, TimeUnit.SECONDS);
            afterCommitWrite.get(30, TimeUnit.SECONDS);

            // then
            long count = collection.countDocuments();
            boolean activeTransaction = sessions.get(0).hasActiveTransaction();
            System.out.println("PROBE sessions started = " + sessions.size()
                                       + ", documents = " + count
                                       + ", session still has active transaction = " + activeTransaction);
            assertThat(count).isEqualTo(1);
            assertThat(activeTransaction).isFalse();
        }
    }
}
