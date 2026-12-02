/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.springboot.mongo;

import com.mongodb.TransactionOptions;
import com.mongodb.WriteConcern;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.UUID;

import static org.assertj.core.api.Assertions.*;

@Testcontainers
class MongoSpringSessionLifecycleIT {

    @Container
    static final MongoDBContainer MONGO = new MongoDBContainer(System.getProperty("axoniq.mongo.image", "mongo:7.0"))
            .withReplicaSet().withCommand("--replSet", "docker-rs", "--setParameter", "enableTestCommands=1");

    private MongoClient client;
    private MongoCollection<Document> collection;
    private SimpleMongoClientDatabaseFactory factory;
    private SpringMongoTransactionManager manager;

    @BeforeEach
    void setUp() {
        client = MongoClients.create(MONGO.getReplicaSetUrl("spring-lifecycle"));
        factory = new SimpleMongoClientDatabaseFactory(client, "spring-lifecycle");
        String name = "documents-" + UUID.randomUUID();
        client.getDatabase("spring-lifecycle").createCollection(name);
        collection = client.getDatabase("spring-lifecycle").getCollection(name);
        manager = new SpringMongoTransactionManager(new MongoTransactionManager(factory,
                TransactionOptions.builder().writeConcern(WriteConcern.MAJORITY).build()));
    }

    @AfterEach
    void close() {
        client.close();
    }

    private ClientSession session() throws Exception {
        Object holder = TransactionSynchronizationManager.getResource(factory);
        Method getSession = holder.getClass().getDeclaredMethod("getSession");
        getSession.setAccessible(true);
        return (ClientSession) getSession.invoke(holder);
    }

    private void assertClosed(ClientSession session) {
        assertThat(TransactionSynchronizationManager.hasResource(factory)).isFalse();
        assertThatThrownBy(() -> collection.countDocuments(session))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("open");
    }

    @Nested
    class TransactionCompletion {

        @Test
        void commitClosesSessionAndPreservesMajorityAndCausalConsistency() throws Exception {
            // given
            org.axonframework.messaging.core.unitofwork.transaction.Transaction transaction = manager.startTransaction();
            ClientSession session = session();
            assertThat(session.isCausallyConsistent()).isTrue();
            assertThat(session.getTransactionOptions().getWriteConcern()).isEqualTo(WriteConcern.MAJORITY);
            collection.insertOne(session, new Document("_id", "committed"));

            // when
            transaction.commit();

            // then
            assertThat(collection.countDocuments()).isEqualTo(1);
            assertClosed(session);
            System.out.println("SPRING_COMMIT=committed,closed,majority,causal");
        }

        @Test
        void rollbackClosesSession() throws Exception {
            // given
            org.axonframework.messaging.core.unitofwork.transaction.Transaction transaction = manager.startTransaction();
            ClientSession session = session();
            collection.insertOne(session, new Document("_id", "rolled-back"));

            // when
            transaction.rollback();

            // then
            assertThat(collection.countDocuments()).isZero();
            assertClosed(session);
            System.out.println("SPRING_ROLLBACK=discarded,closed");
        }

        @Test
        void failedCommitClosesSession() throws Exception {
            // given
            org.axonframework.messaging.core.unitofwork.transaction.Transaction transaction = manager.startTransaction();
            ClientSession session = session();
            collection.insertOne(session, new Document("_id", "failed"));
            client.getDatabase("admin").runCommand(new Document("configureFailPoint", "failCommand")
                    .append("mode", new Document("times", 1))
                    .append("data", new Document("failCommands", Arrays.asList("commitTransaction"))
                            .append("errorCode", 251)));

            // when / then
            assertThatThrownBy(transaction::commit).hasRootCauseInstanceOf(com.mongodb.MongoCommandException.class);
            assertThat(collection.countDocuments()).isZero();
            assertClosed(session);
            System.out.println("SPRING_COMMIT_FAILURE=propagated,closed");
        }

        @Test
        void nestedTransactionJoinsAndDoesNotPrematurelyCloseTheOuterSession() throws Exception {
            // given
            org.axonframework.messaging.core.unitofwork.transaction.Transaction outer = manager.startTransaction();
            ClientSession session = session();

            // when
            org.axonframework.messaging.core.unitofwork.transaction.Transaction inner = manager.startTransaction();
            assertThat(session()).isSameAs(session);
            collection.insertOne(session, new Document("_id", "nested"));
            inner.commit();

            // then
            assertThat(collection.countDocuments()).isZero();
            assertThat(collection.countDocuments(session)).isEqualTo(1);
            outer.rollback();
            assertThat(collection.countDocuments()).isZero();
            assertClosed(session);
            System.out.println("SPRING_NESTED=shared,outer-rollback,closed");
        }
    }
}
