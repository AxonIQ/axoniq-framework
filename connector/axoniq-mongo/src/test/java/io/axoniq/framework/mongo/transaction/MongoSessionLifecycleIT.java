/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.mongo.transaction;

import com.mongodb.ReadConcern;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.axoniq.framework.mongo.util.MongoTestImage;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.Context.ResourceKey;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.*;

@Testcontainers
class MongoSessionLifecycleIT {

    @Container
    static final MongoDBContainer MONGO = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet()
            .withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    private MongoClient client;
    private MongoCollection<Document> collection;
    private ClientSessionTransactionManager manager;
    private MongoTransactionalExecutorProvider provider;
    private final AtomicReference<ClientSession> session = new AtomicReference<>();

    @BeforeEach
    void setUp() {
        client = MongoClients.create(MONGO.getReplicaSetUrl("lifecycle") + "?readConcernLevel=majority&w=majority");
        String collectionName = "documents-" + UUID.randomUUID();
        collection = client.getDatabase("lifecycle").getCollection(collectionName);
        client.getDatabase("lifecycle").createCollection(collectionName);
        manager = new ClientSessionTransactionManager(() -> {
            ClientSession started = client.startSession();
            session.set(started);
            return started;
        });
        provider = new MongoTransactionalExecutorProvider(client);
    }

    @AfterEach
    void close() {
        client.close();
    }

    private void assertSessionClosed() {
        assertThatThrownBy(() -> collection.countDocuments(session.get()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("open");
    }

    @Nested
    class DirectTransactions {

        @Test
        void startingWithUnsupportedWriteConcernClosesTheSession() {
            // given
            ClientSession supplied = client.startSession(com.mongodb.ClientSessionOptions.builder()
                    .defaultTransactionOptions(com.mongodb.TransactionOptions.builder()
                            .writeConcern(WriteConcern.UNACKNOWLEDGED).build()).build());
            session.set(supplied);

            // when / then
            assertThatThrownBy(() -> new ClientSessionTransaction(supplied))
                    .isInstanceOf(com.mongodb.MongoClientException.class);
            assertSessionClosed();
        }

        @Test
        void commitClosesTheSession() {
            // given
            var transaction = manager.startTransaction();
            collection.insertOne(transaction.session(), new Document("_id", "committed"));

            // when
            transaction.commit();

            // then
            assertThat(collection.countDocuments()).isEqualTo(1);
            assertSessionClosed();
        }

        @Test
        void rollbackClosesTheSession() {
            // given
            var transaction = manager.startTransaction();
            collection.insertOne(transaction.session(), new Document("_id", "rolled-back"));

            // when
            transaction.rollback();

            // then
            assertThat(collection.countDocuments()).isZero();
            assertSessionClosed();
        }

        @Test
        void commitFailureClosesTheSessionAndPropagatesTheFailure() {
            // given
            var transaction = manager.startTransaction();
            collection.insertOne(transaction.session(), new Document("_id", "commit-failed"));
            client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                    .append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", List.of("commitTransaction"))
                            .append("errorCode", 251)));

            // when / then
            assertThatThrownBy(transaction::commit).isInstanceOf(com.mongodb.MongoCommandException.class);
            assertThat(collection.countDocuments()).isZero();
            assertSessionClosed();
            transaction.rollback();
        }

        @Test
        void inheritsClientConcernsAndCausalConsistency() {
            // given / when
            var transaction = manager.startTransaction();

            // then
            assertThat(transaction.session().isCausallyConsistent()).isTrue();
            assertThat(transaction.session().getTransactionOptions().getReadConcern()).isEqualTo(ReadConcern.MAJORITY);
            assertThat(transaction.session().getTransactionOptions().getWriteConcern()).isEqualTo(WriteConcern.MAJORITY);
            transaction.rollback();
        }
    }

    @Nested
    class ProcessingLifecycle {

        @Test
        void branchesAndRepeatedOperationsReuseTheSessionAndCloseIt() throws Exception {
            // given
            var factory = new TransactionalUnitOfWorkFactory(manager,
                    new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE));

            // when
            factory.create().executeWithResult(context -> {
                var branch = context.withResource(ResourceKey.<String>withLabel("probe"), "child");
                return provider.getTransactionalExecutor(context).apply(first -> {
                    collection.insertOne(first, new Document("_id", "first"));
                    return first;
                }).thenCompose(first -> provider.getTransactionalExecutor(branch).accept(second -> {
                    assertThat(second).isSameAs(first);
                    collection.insertOne(second, new Document("_id", "second"));
                }));
            }).get(10, TimeUnit.SECONDS);

            // then
            assertThat(collection.countDocuments()).isEqualTo(2);
            assertSessionClosed();
        }

        @Test
        void workFailureClosesTheSessionAndRollsBack() {
            // given
            var factory = new TransactionalUnitOfWorkFactory(manager,
                    new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE));
            IllegalStateException failure = new IllegalStateException("work failed");

            // when
            var result = factory.create().executeWithResult(context -> provider.getTransactionalExecutor(context)
                    .accept(s -> collection.insertOne(s, new Document("_id", "failed")))
                    .thenCompose(ignored -> CompletableFuture.failedFuture(failure)));

            // then
            assertThatThrownBy(() -> result.get(10, TimeUnit.SECONDS)).hasCause(failure);
            assertThat(collection.countDocuments()).isZero();
            assertSessionClosed();
        }

        @Test
        void independentExecutorClosesSessionEvenWhenWorkThrows() {
            // given
            AtomicReference<ClientSession> supplied = new AtomicReference<>();

            // when
            var result = provider.getTransactionalExecutor(null).accept(s -> {
                supplied.set(s);
                throw new IllegalStateException("work failed");
            });

            // then
            assertThatThrownBy(() -> result.get(10, TimeUnit.SECONDS)).hasRootCauseMessage("work failed");
            session.set(supplied.get());
            assertSessionClosed();
        }
    }
}
