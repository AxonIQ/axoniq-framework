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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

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
    void firstUseInTheAfterCommitPhaseIsRejectedAndStartsNoSession() throws Exception {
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
            CompletableFuture<Throwable> afterCommitWrite = new CompletableFuture<>();
            unitOfWorkFactory.create().executeWithResult(context -> {
                context.runOnAfterCommit(c -> provider.getTransactionalExecutor(c)
                                                      .accept(s -> collection.insertOne(s, new Document("_id", "x")))
                                                      .whenComplete((r, e) -> afterCommitWrite.complete(e)));
                return CompletableFuture.completedFuture(null);
            }).get(30, TimeUnit.SECONDS);
            Throwable executorFailure = afterCommitWrite.get(30, TimeUnit.SECONDS);

            // then
            long count = collection.countDocuments();
            System.out.println("PROBE after-commit: executor future failure = " + executorFailure
                                       + ", sessions started = " + sessions.size()
                                       + ", documents = " + count);
            assertThat(executorFailure).isInstanceOf(IllegalStateException.class);
            assertThat(sessions).isEmpty();
            assertThat(count).isZero();
        }
    }

    @Test
    void firstUseInAnOnErrorHandlerAfterTheRollbackIsRejectedAndLeavesNoOpenTransaction() throws Exception {
        // given
        try (MongoClient mongoClient = MongoClients.create(MONGO.getReplicaSetUrl("probe"))) {
            MongoCollection<Document> collection = mongoClient.getDatabase("probe").getCollection("onerror");
            collection.drop();
            mongoClient.getDatabase("probe").createCollection("onerror");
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
            CompletableFuture<Throwable> onErrorWrite = new CompletableFuture<>();
            AtomicBoolean afterCommitRan = new AtomicBoolean();
            CompletableFuture<Object> result = unitOfWorkFactory.create().executeWithResult(context -> {
                // registered after the manager's rollback hook (pre-invocation), so it runs after it
                context.onError((c, phase, e) -> provider.getTransactionalExecutor(c)
                                                          .accept(s -> collection.insertOne(s, new Document("_id", "x")))
                                                          .whenComplete((r, ex) -> onErrorWrite.complete(ex)));
                context.runOnAfterCommit(c -> afterCommitRan.set(true));
                return CompletableFuture.failedFuture(new IllegalStateException("failing on purpose"));
            });
            Throwable unitOfWorkFailure = null;
            try {
                result.get(30, TimeUnit.SECONDS);
            } catch (ExecutionException e) {
                unitOfWorkFailure = e.getCause();
            }
            Throwable executorFailure = onErrorWrite.get(30, TimeUnit.SECONDS);

            // then
            long count = collection.countDocuments();
            boolean activeTransaction = !sessions.isEmpty() && sessions.get(0).hasActiveTransaction();
            System.out.println("PROBE onError: unit of work failure = " + unitOfWorkFailure
                                       + ", after-commit ran = " + afterCommitRan.get()
                                       + ", executor future failure = " + executorFailure
                                       + ", sessions started = " + sessions.size()
                                       + ", documents = " + count
                                       + ", session still has active transaction = " + activeTransaction);
            assertThat(afterCommitRan).isFalse();
            assertThat(executorFailure).isNotNull();
            assertThat(activeTransaction).isFalse();
        }
    }
}
