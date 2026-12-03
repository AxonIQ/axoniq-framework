/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.mongo.token;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.axoniq.framework.mongo.transaction.ClientSessionExecutor;
import io.axoniq.framework.mongo.transaction.ClientSessionTransaction;
import io.axoniq.framework.mongo.transaction.ClientSessionTransactionManager;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.mongo.util.MongoTestImage;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.StubProcessingContext;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/**
 * Probe: how does the {@link MongoTokenStore} behave when two MongoDB transactions of the same node (or of two nodes)
 * touch the same token document at the same time. A transaction that writes a document another open transaction wrote
 * fails at once in MongoDB, while the relational token stores wait for the row lock.
 */
@Testcontainers
class MongoTokenStoreTransactionalClaimIT {

    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet();

    private MongoClient client;
    private MongoCollection<Document> collection;
    private ClientSessionTransactionManager transactions;
    private MongoTokenStore node1;
    private MongoTokenStore node2;

    @BeforeEach
    void setUp() {
        client = MongoClients.create(MONGO.getReplicaSetUrl("claims"));
        collection = client.getDatabase("claims").getCollection("trackingtokens");
        collection.drop();
        transactions = new ClientSessionTransactionManager(client);
        MongoTransactionalExecutorProvider provider = new MongoTransactionalExecutorProvider(client);
        node1 = new MongoTokenStore(collection, provider, new JacksonConverter(),
                                    MongoTokenStoreConfiguration.DEFAULT.nodeId("node-1"));
        node2 = new MongoTokenStore(collection, provider, new JacksonConverter(),
                                    MongoTokenStoreConfiguration.DEFAULT.nodeId("node-2")
                                                                       .claimTimeout(Duration.ofSeconds(10)));
        Tx setup = open();
        node1.initializeTokenSegments("proc", 2, null, setup.ctx()).orTimeout(10, TimeUnit.SECONDS).join();
        setup.transaction().commit();
        Tx claim = open();
        node1.fetchToken("proc", 0, claim.ctx()).orTimeout(10, TimeUnit.SECONDS).join();
        claim.transaction().commit();
    }

    @AfterEach
    void tearDown() {
        client.close();
    }

    /** A processing context bound to the session of an open MongoDB transaction, like the TransactionManager does. */
    private Tx open() {
        ClientSessionTransaction transaction = transactions.startTransaction();
        StubProcessingContext context = new StubProcessingContext();
        ClientSessionExecutor executor = new ClientSessionExecutor(transaction::session);
        context.putResource(MongoTransactionalExecutorProvider.SUPPLIER_KEY, () -> executor);
        return new Tx(transaction, context);
    }

    private record Tx(ClientSessionTransaction transaction, StubProcessingContext context) {

        ProcessingContext ctx() {
            return context;
        }
    }

    @Test
    void theOwnerCanExtendItsClaimWhileItsOwnBatchTransactionHasStoredTheToken() {
        // given: the worker of segment 0 stored its token in a transaction that is still open
        Tx batch = open();
        node1.storeToken(new GlobalSequenceTrackingToken(5), "proc", 0, batch.ctx())
             .orTimeout(10, TimeUnit.SECONDS).join();

        // when: the coordinator of the same node extends the claim of that segment in its own transaction
        Tx coordinator = open();
        assertThatCode(() -> node1.extendClaim("proc", 0, coordinator.ctx()).orTimeout(10, TimeUnit.SECONDS).join())
                .doesNotThrowAnyException();

        // cleanup
        batch.transaction().rollback();
        coordinator.transaction().rollback();
    }

    @Test
    void theOwnerCanStoreItsTokenWhileItsCoordinatorTransactionHasExtendedTheClaim() {
        // given: the coordinator of the node extended the claim in a transaction that is still open
        Tx coordinator = open();
        node1.extendClaim("proc", 0, coordinator.ctx()).orTimeout(10, TimeUnit.SECONDS).join();

        // when: the worker of the same node stores its token for the batch
        Tx batch = open();
        assertThatCode(() -> node1.storeToken(new GlobalSequenceTrackingToken(5), "proc", 0, batch.ctx())
                                  .orTimeout(10, TimeUnit.SECONDS).join())
                .doesNotThrowAnyException();

        // cleanup
        batch.transaction().rollback();
        coordinator.transaction().rollback();
    }

    @Test
    void twoNodesInitializingTheSameProcessorEndUpWithOneSetOfSegments() {
        // given
        collection.deleteMany(new Document("processorName", "fresh"));
        Tx first = open();
        Tx second = open();

        // when
        node1.initializeTokenSegments("fresh", 4, null, first.ctx()).orTimeout(10, TimeUnit.SECONDS).join();
        Throwable secondFailure = null;
        try {
            node2.initializeTokenSegments("fresh", 4, null, second.ctx()).orTimeout(10, TimeUnit.SECONDS).join();
        } catch (Exception e) {
            secondFailure = e.getCause() != null ? e.getCause() : e;
        }
        first.transaction().commit();
        second.transaction().rollback();

        // then
        assertThat(secondFailure).isInstanceOf(
                org.axonframework.messaging.eventhandling.processing.streaming.token.store.UnableToClaimTokenException.class
        );
        assertThat(collection.countDocuments(new Document("processorName", "fresh"))).isEqualTo(4);
    }

    @Test
    void parallelSplitsOfDifferentSegmentsByDifferentNodesBothSucceed() {
        // given: node 2 owns segment 1, node 1 owns segment 0 (the setup claimed it)
        Tx claim = open();
        node2.fetchToken("proc", 1, claim.ctx()).orTimeout(10, TimeUnit.SECONDS).join();
        claim.transaction().commit();

        // when: both split their own segment at the same time, the way the SplitTask does
        Tx split1 = open();
        Tx split2 = open();
        split(node1, split1.ctx(), new Segment(0, 1));
        split(node2, split2.ctx(), new Segment(1, 1));
        split1.transaction().commit();
        split2.transaction().commit();

        // then
        List<Segment> segments = node1.fetchSegments("proc", open().ctx()).orTimeout(10, TimeUnit.SECONDS).join();
        assertThat(segments).extracting(Segment::getSegmentId).containsExactly(0, 1, 2, 3);
        assertThat(segments).extracting(Segment::getMask).containsOnly(3);
    }

    private void split(MongoTokenStore store, ProcessingContext context, Segment segment) {
        Segment[] halves = segment.split();
        store.initializeSegment(new GlobalSequenceTrackingToken(0), "proc", halves[1], context)
             .orTimeout(10, TimeUnit.SECONDS).join();
        store.deleteToken("proc", segment.getSegmentId(), context).orTimeout(10, TimeUnit.SECONDS).join();
        store.initializeSegment(new GlobalSequenceTrackingToken(0), "proc", halves[0], context)
             .orTimeout(10, TimeUnit.SECONDS).join();
    }
}
