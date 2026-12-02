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
 * Probe for the PR 823 review: attacks a guard that rejects the first use of the {@link ClientSessionExecutor} once
 * the {@link ClientSessionTransactionManager} committed or rolled back. Uses that must keep working are checked next to
 * the one the guard is meant to reject.
 *
 * @author Mateusz Nowak
 */
@Testcontainers
class ConcludedTransactionGuardProbeIT {

    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet();

    private MongoClient mongoClient;
    private MongoCollection<Document> collection;
    private List<ClientSession> sessions;
    private MongoTransactionalExecutorProvider provider;
    private TransactionalUnitOfWorkFactory unitOfWorkFactory;

    @BeforeEach
    void setUp() {
        mongoClient = MongoClients.create(MONGO.getReplicaSetUrl("probe"));
        collection = mongoClient.getDatabase("probe").getCollection("guard");
        collection.drop();
        mongoClient.getDatabase("probe").createCollection("guard");
        sessions = new CopyOnWriteArrayList<>();
        provider = new MongoTransactionalExecutorProvider(mongoClient);
        unitOfWorkFactory = new TransactionalUnitOfWorkFactory(
                new ClientSessionTransactionManager(() -> {
                    ClientSession session = mongoClient.startSession();
                    sessions.add(session);
                    return session;
                }),
                new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE)
        );
    }

    @AfterEach
    void tearDown() {
        mongoClient.close();
    }

    private long openTransactions() {
        return sessions.stream().filter(ClientSession::hasActiveTransaction).count();
    }

    @Test
    void firstUseInOnPrepareCommitIsCommitted() throws Exception {
        // when
        unitOfWorkFactory.create().executeWithResult(context -> {
            context.onPrepareCommit(c -> provider.getTransactionalExecutor(c)
                                                 .accept(s -> collection.insertOne(s, new Document("_id", "x"))));
            return CompletableFuture.completedFuture(null);
        }).get(30, TimeUnit.SECONDS);

        // then
        long count = collection.countDocuments();
        System.out.println("PROBE guard onPrepareCommit: sessions started = " + sessions.size()
                                   + ", documents = " + count + ", open transactions = " + openTransactions());
        assertThat(count).isEqualTo(1);
        assertThat(openTransactions()).isZero();
    }

    @Test
    void firstUseInAnotherOnCommitHandlerIsRejected() throws Exception {
        // given
        CompletableFuture<Throwable> commitWrite = new CompletableFuture<>();

        // when
        Throwable unitOfWorkFailure = unitOfWorkFactory.create().executeWithResult(context -> {
            // registered after the manager's commit hook (pre-invocation), so it runs after it in the commit phase
            context.runOnCommit(c -> provider.getTransactionalExecutor(c)
                                             .accept(s -> collection.insertOne(s, new Document("_id", "x")))
                                             .whenComplete((r, e) -> commitWrite.complete(e)));
            return CompletableFuture.completedFuture(null);
        }).handle((r, e) -> e).get(30, TimeUnit.SECONDS);
        Throwable executorFailure = commitWrite.get(30, TimeUnit.SECONDS);

        // then
        long count = collection.countDocuments();
        System.out.println("PROBE guard other onCommit: unit of work failure = " + unitOfWorkFailure
                                   + ", executor future failure = " + executorFailure
                                   + ", sessions started = " + sessions.size()
                                   + ", documents = " + count + ", open transactions = " + openTransactions());
        assertThat(executorFailure).isInstanceOf(IllegalStateException.class);
        assertThat(openTransactions()).isZero();
    }

    @Test
    void nestedUnitOfWorkInsideTheInvocationCommitsBothWrites() throws Exception {
        // when
        unitOfWorkFactory.create().executeWithResult(
                outer -> provider.getTransactionalExecutor(outer)
                                 .accept(s -> collection.insertOne(s, new Document("_id", "outer")))
                                 .thenCompose(v -> unitOfWorkFactory.create().executeWithResult(
                                         inner -> provider.getTransactionalExecutor(inner)
                                                          .accept(s -> collection.insertOne(
                                                                  s, new Document("_id", "inner")
                                                          ))
                                 ))
        ).get(30, TimeUnit.SECONDS);

        // then
        long count = collection.countDocuments();
        System.out.println("PROBE guard nested unit of work: sessions started = " + sessions.size()
                                   + ", documents = " + count + ", open transactions = " + openTransactions());
        assertThat(count).isEqualTo(2);
        assertThat(sessions).hasSize(2);
        assertThat(openTransactions()).isZero();
    }

    @Test
    void newUnitOfWorkStartedInAfterCommitCommitsItsWrite() throws Exception {
        // given
        CompletableFuture<Object> followUp = new CompletableFuture<>();

        // when
        unitOfWorkFactory.create().executeWithResult(outer -> {
            outer.runOnAfterCommit(c -> unitOfWorkFactory.create().executeWithResult(
                    next -> provider.getTransactionalExecutor(next)
                                    .accept(s -> collection.insertOne(s, new Document("_id", "follow-up")))
            ).whenComplete((r, e) -> followUp.complete(e)));
            return provider.getTransactionalExecutor(outer)
                           .accept(s -> collection.insertOne(s, new Document("_id", "outer")));
        }).get(30, TimeUnit.SECONDS);
        Object followUpFailure = followUp.get(30, TimeUnit.SECONDS);

        // then
        long count = collection.countDocuments();
        System.out.println("PROBE guard new unit of work in after-commit: follow-up failure = " + followUpFailure
                                   + ", sessions started = " + sessions.size()
                                   + ", documents = " + count + ", open transactions = " + openTransactions());
        assertThat(followUpFailure).isNull();
        assertThat(count).isEqualTo(2);
        assertThat(openTransactions()).isZero();
    }
}
