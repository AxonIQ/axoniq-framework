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
import org.axonframework.messaging.core.unitofwork.StubProcessingContext;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.UnableToClaimTokenException;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.UnableToInitializeTokenException;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Parity with the real MongoDB tests of the Axon Framework 4 {@code MongoTokenStoreTest} (claim, extend, release,
 * available segments, claim timeout, concurrent access), run against the {@link MongoTokenStore} with every operation in
 * its own MongoDB transaction, as the event processors run them.
 */
@Testcontainers
class MongoTokenStoreAf4ParityIT {

    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet();

    private static final String PROC = "proc";

    private MongoClient client;
    private MongoCollection<Document> collection;
    private ClientSessionTransactionManager transactions;
    private MongoTransactionalExecutorProvider provider;

    @BeforeEach
    void setUp() {
        client = MongoClients.create(MONGO.getReplicaSetUrl("parity"));
        collection = client.getDatabase("parity").getCollection("trackingtokens");
        collection.drop();
        transactions = new ClientSessionTransactionManager(client);
        provider = new MongoTransactionalExecutorProvider(client);
    }

    @AfterEach
    void tearDown() {
        client.close();
    }

    private MongoTokenStore node(String id, Duration claimTimeout) {
        return new MongoTokenStore(collection, provider, new JacksonConverter(),
                                   MongoTokenStoreConfiguration.DEFAULT.nodeId(id).claimTimeout(claimTimeout));
    }

    /** Runs the action in a MongoDB transaction of its own, commits when it completes and rolls back when it fails. */
    private <T> T tx(Function<StubProcessingContext, CompletableFuture<T>> action) {
        ClientSessionTransaction transaction = transactions.startTransaction();
        StubProcessingContext context = new StubProcessingContext();
        ClientSessionExecutor executor = new ClientSessionExecutor(transaction::session);
        context.putResource(MongoTransactionalExecutorProvider.SUPPLIER_KEY, () -> executor);
        try {
            T result = action.apply(context).orTimeout(30, TimeUnit.SECONDS).join();
            transaction.commit();
            return result;
        } catch (CompletionException e) {
            transaction.rollback();
            throw e.getCause() instanceof RuntimeException r ? r : e;
        } catch (RuntimeException e) {
            transaction.rollback();
            throw e;
        }
    }

    @Test
    void claimedTokenCannotBeStoredOrClaimedByAnotherNode() {
        MongoTokenStore one = node("one", Duration.ofSeconds(10));
        MongoTokenStore other = node("other", Duration.ofSeconds(10));
        tx(c -> one.initializeTokenSegments(PROC, 3, null, c));
        assertThat((Object) tx(c -> one.fetchToken(PROC, 0, c))).isNull();

        assertThatThrownBy(() -> tx(c -> other.storeToken(new GlobalSequenceTrackingToken(1), PROC, 0, c)))
                .isInstanceOf(UnableToClaimTokenException.class);
        assertThatThrownBy(() -> tx(c -> other.fetchToken(PROC, 0, c)))
                .isInstanceOf(UnableToClaimTokenException.class);
        assertThatThrownBy(() -> tx(c -> other.extendClaim(PROC, 0, c)))
                .isInstanceOf(UnableToClaimTokenException.class);
    }

    @Test
    void releasedClaimCanBeTakenOverAndTheOldOwnerCannotExtendIt() {
        MongoTokenStore one = node("one", Duration.ofSeconds(10));
        MongoTokenStore other = node("other", Duration.ofSeconds(10));
        tx(c -> one.initializeTokenSegments(PROC, 3, null, c));
        tx(c -> one.fetchToken(PROC, 0, c));

        tx(c -> one.releaseClaim(PROC, 0, c));

        assertThat((Object) tx(c -> other.fetchToken(PROC, 0, c))).isNull();
        assertThatThrownBy(() -> tx(c -> one.extendClaim(PROC, 0, c))).isInstanceOf(UnableToClaimTokenException.class);
    }

    @Test
    void expiredClaimIsStolenAndTheFormerOwnerCanNoLongerStore() throws Exception {
        MongoTokenStore one = node("one", Duration.ofMillis(200));
        MongoTokenStore other = node("other", Duration.ofMillis(200));
        tx(c -> one.initializeTokenSegments(PROC, 1, null, c));
        tx(c -> one.fetchToken(PROC, 0, c));
        Thread.sleep(400);

        tx(c -> other.fetchToken(PROC, 0, c));

        assertThatThrownBy(() -> tx(c -> one.storeToken(new GlobalSequenceTrackingToken(1), PROC, 0, c)))
                .isInstanceOf(UnableToClaimTokenException.class);
    }

    @Test
    void availableSegmentsExcludeThoseClaimedByAnotherNode() {
        MongoTokenStore one = node("one", Duration.ofSeconds(10));
        MongoTokenStore other = node("other", Duration.ofSeconds(10));
        tx(c -> one.initializeTokenSegments(PROC, 3, null, c));
        tx(c -> other.fetchToken(PROC, 0, c));

        List<Segment> mine = tx(c -> one.fetchAvailableSegments(PROC, c));

        assertThat(mine).extracting(Segment::getSegmentId).containsExactly(1, 2);
        List<Segment> others = tx(c -> other.fetchAvailableSegments(PROC, c));
        assertThat(others).hasSize(3);
    }

    @Test
    void tenNodesInitializingAndClaimingTheSameSegmentConcurrentlyLeaveExactlyOneWinner() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(10);
        List<Future<Integer>> futures = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            int iteration = i;
            futures.add(executor.submit(() -> {
                MongoTokenStore store = node(String.valueOf(iteration), Duration.ofSeconds(10));
                try {
                    GlobalSequenceTrackingToken token = new GlobalSequenceTrackingToken(iteration);
                    tx(c -> store.initializeSegment(token, PROC, new Segment(0, 0), c));
                    tx(c -> store.storeToken(token, PROC, 0, c));
                    return iteration;
                } catch (UnableToClaimTokenException | UnableToInitializeTokenException e) {
                    return null;
                }
            }));
        }
        executor.shutdown();
        assertThat(executor.awaitTermination(60, TimeUnit.SECONDS)).isTrue();

        List<Integer> winners = new ArrayList<>();
        for (Future<Integer> f : futures) {
            Integer winner = f.get();
            if (winner != null) {
                winners.add(winner);
            }
        }
        assertThat(winners).hasSize(1);
    }

    @Test
    void tenNodesClaimingTheSameSegmentConcurrentlyLeaveExactlyOneOwnerAndTheOthersSeeAClaimFailure() throws Exception {
        tx(c -> node("seed", Duration.ofSeconds(10)).initializeTokenSegments(PROC, 1, null, c));
        ExecutorService executor = Executors.newFixedThreadPool(10);
        CyclicBarrier barrier = new CyclicBarrier(10);
        List<Future<Object>> futures = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            String id = "n" + i;
            futures.add(executor.submit(() -> {
                MongoTokenStore store = node(id, Duration.ofSeconds(10));
                barrier.await();
                try {
                    tx(c -> store.fetchToken(PROC, 0, c));
                    return id;
                } catch (Throwable e) {
                    return e;
                }
            }));
        }
        executor.shutdown();
        assertThat(executor.awaitTermination(60, TimeUnit.SECONDS)).isTrue();

        List<Object> results = new ArrayList<>();
        for (Future<Object> f : futures) {
            results.add(f.get());
        }
        assertThat(results.stream().filter(String.class::isInstance)).hasSize(1);
        assertThat(results.stream().filter(Throwable.class::isInstance))
                .allMatch(t -> t instanceof UnableToClaimTokenException);
    }

    @Test
    void splitFollowedByMergeRestoresTheOriginalSegmentThroughTheSameStoreCallsAsTheTasksMake() {
        MongoTokenStore one = node("one", Duration.ofSeconds(10));
        tx(c -> one.initializeTokenSegments(PROC, 1, null, c));
        tx(c -> one.fetchToken(PROC, 0, c));

        // split, as the SplitTask does
        Segment[] halves = new Segment(0, 0).split();
        tx(c -> one.initializeSegment(new GlobalSequenceTrackingToken(4), PROC, halves[1], c)
                   .thenCompose(r -> one.deleteToken(PROC, 0, c))
                   .thenCompose(r -> one.initializeSegment(new GlobalSequenceTrackingToken(4), PROC, halves[0], c)));
        List<Segment> afterSplit = tx(c -> one.fetchSegments(PROC, c));
        assertThat(afterSplit).extracting(Segment::getSegmentId).containsExactly(0, 1);
        assertThat(afterSplit).extracting(Segment::getMask).containsOnly(1);

        // merge, as the MergeTask does
        tx(c -> one.fetchToken(PROC, halves[0], c).thenCompose(t -> one.fetchToken(PROC, halves[1], c)));
        tx(c -> one.deleteToken(PROC, 0, c)
                   .thenCompose(r -> one.deleteToken(PROC, 1, c))
                   .thenCompose(r -> one.initializeSegment(new GlobalSequenceTrackingToken(4), PROC, new Segment(0, 0), c)));
        List<Segment> afterMerge = tx(c -> one.fetchSegments(PROC, c));
        assertThat(afterMerge).containsExactly(new Segment(0, 0));
    }
}
