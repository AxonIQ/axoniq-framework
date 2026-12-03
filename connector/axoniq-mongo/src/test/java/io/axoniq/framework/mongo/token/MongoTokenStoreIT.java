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
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.Updates;
import io.axoniq.framework.mongo.DefaultMongoTemplate;
import io.axoniq.framework.mongo.MongoTemplate;
import io.axoniq.framework.mongo.transaction.ClientSessionTransactionManager;
import io.axoniq.framework.mongo.transaction.MongoSessionContexts;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.mongo.util.MongoTestImage;
import org.axonframework.common.ClockUtils;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.UnableToClaimTokenException;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.UnableToInitializeTokenException;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Validates the {@link MongoTokenStore} against a real MongoDB instance, with two stores acting as two nodes, and
 * against documents exactly as the Axon Framework 4 {@code MongoTokenStore} wrote them.
 *
 * @author Mateusz Nowak
 */
@Testcontainers
class MongoTokenStoreIT {

    @Container
    private static final MongoDBContainer MONGO_CONTAINER = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet();

    private static final String DATABASE = "token-store-it";
    private static final String PROCESSOR = "processor";
    private static final Duration CLAIM_TIMEOUT = Duration.ofSeconds(10);
    private static final Instant NOW = Instant.parse("2026-12-03T10:00:00Z");

    private MongoClient mongoClient;
    private MongoCollection<Document> collection;
    private ProcessingContext context;
    private MongoTokenStore nodeA;
    private MongoTokenStore nodeB;

    @BeforeEach
    void setUp() {
        ClockUtils.set(Clock.fixed(NOW, ZoneOffset.UTC));
        mongoClient = MongoClients.create(MONGO_CONTAINER.getReplicaSetUrl(DATABASE));
        MongoTemplate template = DefaultMongoTemplate.builder().mongoDatabase(mongoClient, DATABASE).build();
        collection = template.trackingTokensCollection();
        collection.drop();
        MongoTransactionalExecutorProvider provider = new MongoTransactionalExecutorProvider(mongoClient);
        context = MongoSessionContexts.withSession(mongoClient);
        nodeA = store(provider, "nodeA");
        nodeB = store(provider, "nodeB");
    }

    @AfterEach
    void tearDown() {
        ClockUtils.reset();
        mongoClient.close();
    }

    private MongoTokenStore store(MongoTransactionalExecutorProvider provider, String nodeId) {
        return new MongoTokenStore(collection,
                                   provider,
                                   new JacksonConverter(),
                                   MongoTokenStoreConfiguration.DEFAULT.claimTimeout(CLAIM_TIMEOUT).nodeId(nodeId));
    }

    private static <T> T join(CompletableFuture<T> future) {
        return future.orTimeout(10, TimeUnit.SECONDS).join();
    }

    private static void advanceClock(Duration duration) {
        ClockUtils.set(Clock.offset(ClockUtils.get(), duration));
    }

    @Nested
    class ClaimsAcrossTwoNodes {

        @BeforeEach
        void initialize() {
            join(nodeA.initializeTokenSegments(PROCESSOR, 2, new GlobalSequenceTrackingToken(1), context));
        }

        @Test
        void aClaimedTokenCannotBeClaimedByAnotherNode() {
            // given
            join(nodeA.fetchToken(PROCESSOR, 0, context));

            // when / then
            assertThatThrownBy(() -> join(nodeB.fetchToken(PROCESSOR, 0, context)))
                    .hasCauseInstanceOf(UnableToClaimTokenException.class)
                    .hasMessageContaining("owned by 'nodeA'");
        }

        @Test
        void anExpiredClaimIsTakenOverAndTheFormerOwnerCanNoLongerStoreExtendOrDelete() {
            // given
            join(nodeA.fetchToken(PROCESSOR, 0, context));
            advanceClock(CLAIM_TIMEOUT.plusMillis(1));

            // when
            join(nodeB.fetchToken(PROCESSOR, 0, context));

            // then
            assertThatThrownBy(() -> join(nodeA.storeToken(new GlobalSequenceTrackingToken(2), PROCESSOR, 0, context)))
                    .hasCauseInstanceOf(UnableToClaimTokenException.class);
            assertThatThrownBy(() -> join(nodeA.extendClaim(PROCESSOR, 0, context)))
                    .hasCauseInstanceOf(UnableToClaimTokenException.class);
            assertThatThrownBy(() -> join(nodeA.deleteToken(PROCESSOR, 0, context)))
                    .hasCauseInstanceOf(UnableToClaimTokenException.class);
            assertThat(collection.find(Filters.eq("segment", 0)).first().getString("owner")).isEqualTo("nodeB");
        }

        @Test
        void aClaimThatIsExtendedIsNotTakenOver() {
            // given
            join(nodeA.fetchToken(PROCESSOR, 0, context));
            advanceClock(CLAIM_TIMEOUT.minusSeconds(1));
            join(nodeA.extendClaim(PROCESSOR, 0, context));
            advanceClock(Duration.ofSeconds(2));

            // when / then
            assertThatThrownBy(() -> join(nodeB.fetchToken(PROCESSOR, 0, context)))
                    .hasCauseInstanceOf(UnableToClaimTokenException.class);
        }

        @Test
        void aReleasedClaimIsAvailableToAnotherNodeAtOnce() {
            // given
            join(nodeA.fetchToken(PROCESSOR, 0, context));
            join(nodeA.fetchToken(PROCESSOR, 1, context));
            assertThat(join(nodeB.fetchAvailableSegments(PROCESSOR, context))).isEmpty();

            // when
            join(nodeA.releaseClaim(PROCESSOR, 0, context));

            // then
            assertThat(join(nodeB.fetchAvailableSegments(PROCESSOR, context))).containsExactly(new Segment(0, 1));
            assertThat(join(nodeB.fetchToken(PROCESSOR, 0, context))).isEqualTo(new GlobalSequenceTrackingToken(1));
        }

        @Test
        void storeAndFetchRoundTripTheToken() {
            // given
            join(nodeA.fetchToken(PROCESSOR, 0, context));

            // when
            join(nodeA.storeToken(new GlobalSequenceTrackingToken(42), PROCESSOR, 0, context));

            // then
            assertThat(join(nodeA.fetchToken(PROCESSOR, 0, context))).isEqualTo(new GlobalSequenceTrackingToken(42));
        }
    }

    @Nested
    class Segments {

        @Test
        void initializesBalancedSegmentsWithTheirMasks() {
            // when
            join(nodeA.initializeTokenSegments(PROCESSOR, 3, null, context));

            // then
            assertThat(join(nodeA.fetchSegments(PROCESSOR, context)))
                    .containsExactlyElementsOf(Segment.splitBalanced(Segment.ROOT_SEGMENT, 2));
        }

        @Test
        void initializingSegmentsTwiceFails() {
            // given
            join(nodeA.initializeTokenSegments(PROCESSOR, 2, null, context));

            // when / then
            assertThatThrownBy(() -> join(nodeB.initializeTokenSegments(PROCESSOR, 2, null, context)))
                    .hasCauseInstanceOf(UnableToClaimTokenException.class);
        }

        @Test
        void initializingAnExistingSegmentFails() {
            // given
            join(nodeA.initializeTokenSegments(PROCESSOR, 1, null, context));

            // when / then
            assertThatThrownBy(() -> join(nodeA.initializeSegment(null, PROCESSOR, Segment.ROOT_SEGMENT, context)))
                    .hasCauseInstanceOf(UnableToInitializeTokenException.class);
        }

        @Test
        void claimingASegmentThatWasSplitFails() {
            // given segment 0 (mask 0) was split into 0 and 1 (mask 1) by another node
            join(nodeA.initializeTokenSegments(PROCESSOR, 2, null, context));

            // when / then
            assertThatThrownBy(() -> join(nodeB.fetchToken(PROCESSOR, Segment.ROOT_SEGMENT, context)))
                    .hasCauseInstanceOf(UnableToClaimTokenException.class)
                    .hasMessageContaining("split");
        }

        @Test
        void claimingASegmentThatWasMergedFails() {
            // given segments 0 and 1 (mask 1) were merged into 0 (mask 0) by another node
            join(nodeA.initializeTokenSegments(PROCESSOR, 1, null, context));

            // when / then
            assertThatThrownBy(() -> join(nodeB.fetchToken(PROCESSOR, new Segment(0, 1), context)))
                    .hasCauseInstanceOf(UnableToClaimTokenException.class)
                    .hasMessageContaining("merged");
        }
    }

    @Nested
    class ConcurrentAccessInTransactions {

        private static final int NODES = 8;

        private List<Throwable> raceOnSegment(
                Function<MongoTokenStore, Function<ProcessingContext, CompletableFuture<?>>> operation
        ) throws Exception {
            UnitOfWorkFactory unitOfWorkFactory = new TransactionalUnitOfWorkFactory(
                    new ClientSessionTransactionManager(mongoClient),
                    new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE)
            );
            MongoTransactionalExecutorProvider provider = new MongoTransactionalExecutorProvider(mongoClient);
            ExecutorService executor = Executors.newFixedThreadPool(NODES);
            CountDownLatch start = new CountDownLatch(1);
            List<Future<Throwable>> results = new ArrayList<>();
            for (int i = 0; i < NODES; i++) {
                MongoTokenStore node = store(provider, "node" + i);
                results.add(executor.submit(() -> {
                    start.await();
                    try {
                        unitOfWorkFactory.create()
                                         .executeWithResult(ctx -> operation.apply(node).apply(ctx))
                                         .orTimeout(10, TimeUnit.SECONDS)
                                         .join();
                        return null;
                    } catch (CompletionException e) {
                        return e.getCause();
                    }
                }));
            }
            start.countDown();
            List<Throwable> failures = new ArrayList<>();
            for (Future<Throwable> result : results) {
                failures.add(result.get(30, TimeUnit.SECONDS));
            }
            executor.shutdownNow();
            return failures;
        }

        @RepeatedTest(10)
        void onlyOneOfManyNodesClaimsTheSameSegment() throws Exception {
            // given
            join(nodeA.initializeTokenSegments(PROCESSOR, 1, null, context));

            // when
            List<Throwable> outcomes = raceOnSegment(node -> ctx -> node.fetchToken(PROCESSOR, 0, ctx));

            // then
            assertThat(outcomes).filteredOn(Objects::isNull).hasSize(1);
            assertThat(outcomes).filteredOn(Objects::nonNull)
                                .allSatisfy(failure -> assertThat(failure)
                                        .isInstanceOf(UnableToClaimTokenException.class));
        }

        @RepeatedTest(10)
        void onlyOneOfManyNodesInitializesTheSegments() throws Exception {
            // when
            List<Throwable> outcomes = raceOnSegment(
                    node -> ctx -> node.initializeTokenSegments(PROCESSOR, 4, null, ctx)
            );

            // then
            assertThat(outcomes).filteredOn(Objects::isNull).hasSize(1);
            assertThat(outcomes).filteredOn(Objects::nonNull)
                                .allSatisfy(failure -> assertThat(failure)
                                        .isInstanceOf(UnableToClaimTokenException.class));
            assertThat(collection.countDocuments(Filters.eq("processorName", PROCESSOR))).isEqualTo(4);
        }
    }

    @Nested
    class SplitAndMergeWithSegmentsReadEarlier {

        /**
         * Replays the token store calls of the pooled processor's {@code SplitTask} on node A and {@code MergeTask} on
         * node B, where B read both segments before A split one of them, as two autoscaling nodes can.
         */
        @Test
        void aMergeOfSegmentsReadBeforeASplitKeepsTheSegmentsAPartition() {
            // given segments 0 and 1 (mask 1), and node B reads both to merge them
            join(nodeA.initializeTokenSegments(PROCESSOR, 2, new GlobalSequenceTrackingToken(1), context));
            Segment thisSegment = join(nodeB.fetchSegment(PROCESSOR, 0, context));
            Segment thatSegment = join(nodeB.fetchSegment(PROCESSOR, thisSegment.mergeableSegmentId(), context));

            // when node A splits segment 1 into 1 and 3 (mask 3), as SplitTask does
            Segment[] split = thatSegment.split();
            join(nodeA.fetchToken(PROCESSOR, thatSegment.getSegmentId(), context));
            join(nodeA.initializeSegment(new GlobalSequenceTrackingToken(1), PROCESSOR, split[1], context));
            join(nodeA.deleteToken(PROCESSOR, split[0].getSegmentId(), context));
            join(nodeA.initializeSegment(new GlobalSequenceTrackingToken(1), PROCESSOR, split[0], context));

            // and node B merges with the segments it read before, as MergeTask does
            join(nodeB.fetchToken(PROCESSOR, thisSegment.getSegmentId(), context));
            join(nodeB.fetchToken(PROCESSOR, thatSegment.getSegmentId(), context));
            join(nodeB.deleteToken(PROCESSOR, thisSegment.getSegmentId(), context));
            join(nodeB.deleteToken(PROCESSOR, thatSegment.getSegmentId(), context));
            join(nodeB.initializeSegment(new GlobalSequenceTrackingToken(1),
                                         PROCESSOR,
                                         thisSegment.mergedWith(thatSegment),
                                         context));

            // then
            List<Segment> segments = join(nodeA.fetchSegments(PROCESSOR, context));
            assertThat(segments).as("segment 3 (mask 3) overlaps the merged root segment")
                                .containsExactly(Segment.ROOT_SEGMENT);
        }

        @Test
        void claimingWithTheSegmentRejectsASegmentThatWasSplitInTheMeantime() {
            // given
            join(nodeA.initializeTokenSegments(PROCESSOR, 2, null, context));
            Segment thatSegment = join(nodeB.fetchSegment(PROCESSOR, 1, context));
            Segment[] split = thatSegment.split();
            join(nodeA.fetchToken(PROCESSOR, 1, context));
            join(nodeA.initializeSegment(null, PROCESSOR, split[1], context));
            join(nodeA.deleteToken(PROCESSOR, 1, context));
            join(nodeA.initializeSegment(null, PROCESSOR, split[0], context));

            // when / then
            assertThatThrownBy(() -> join(nodeB.fetchToken(PROCESSOR, thatSegment, context)))
                    .hasCauseInstanceOf(UnableToClaimTokenException.class)
                    .hasMessageContaining("split");
        }
    }

    @Nested
    class DocumentsStoredByAxonFramework4 {

        /**
         * Documents as the Axon Framework 4 {@code MongoTokenStore} (extension-mongo main, 6ebe4cc) wrote them with a
         * {@code JacksonSerializer}: two segments, segment 0 claimed at index 7, and the storage identifier.
         */
        private static final List<String> AF4_DOCUMENTS = List.of(
                "{\"processorName\": \"processor\", \"segment\": 0, \"owner\": \"af4-node\", \"timestamp\": 1796305776374, \"token\": {\"$binary\": {\"base64\": \"eyJnbG9iYWxJbmRleCI6N30=\", \"subType\": \"00\"}}, \"tokenType\": \"org.axonframework.eventhandling.GlobalSequenceTrackingToken\"}",
                "{\"processorName\": \"processor\", \"segment\": 1, \"owner\": null, \"timestamp\": 1796305776384, \"token\": {\"$binary\": {\"base64\": \"eyJnbG9iYWxJbmRleCI6N30=\", \"subType\": \"00\"}}, \"tokenType\": \"org.axonframework.eventhandling.GlobalSequenceTrackingToken\"}",
                "{\"processorName\": \"__config\", \"segment\": 0, \"owner\": null, \"timestamp\": 1796305776391, \"token\": {\"$binary\": {\"base64\": \"eyJjb25maWciOnsiaWQiOiI2ZTMyM2Q2Zi02ZmMzLTQ4ZjQtYmZiZS1iMjhkMzU1YjFjM2EifX0=\", \"subType\": \"00\"}}, \"tokenType\": \"org.axonframework.eventhandling.tokenstore.ConfigToken\"}"
        );

        @BeforeEach
        void storeAxonFramework4Documents() {
            AF4_DOCUMENTS.forEach(json -> collection.insertOne(Document.parse(json)));
        }

        @Test
        void keepsTheStorageIdentifierOfAxonFramework4() {
            assertThat(join(nodeA.retrieveStorageIdentifier(context)))
                    .isEqualTo("6e323d6f-6fc3-48f4-bfbe-b28d355b1c3a");
        }

        @Test
        void readsTheTokensOnceTheMasksArePopulated() {
            // given the masks are populated as the migration guide describes
            collection.updateMany(Filters.eq("processorName", PROCESSOR), Updates.set("mask", 1));
            advanceClock(Duration.ofDays(3650));

            // when / then
            assertThat(join(nodeA.fetchSegments(PROCESSOR, context)))
                    .containsExactly(new Segment(0, 1), new Segment(1, 1));
            assertThat(join(nodeA.fetchToken(PROCESSOR, new Segment(0, 1), context)))
                    .isEqualTo(new GlobalSequenceTrackingToken(7));
        }

        @Test
        void readsAReplayTokenThatAxonFramework4Stored() {
            // given a processor of Axon Framework 4 that was replaying, as its MongoTokenStore stored it
            collection.insertOne(Document.parse(
                    "{\"processorName\": \"replaying\", \"segment\": 0, \"mask\": 0, \"owner\": null, \"timestamp\": 1796305776384, \"token\": {\"$binary\": {\"base64\": \"eyJ0b2tlbkF0UmVzZXQiOnsiQGNsYXNzIjoib3JnLmF4b25mcmFtZXdvcmsuZXZlbnRoYW5kbGluZy5HbG9iYWxTZXF1ZW5jZVRyYWNraW5nVG9rZW4iLCJnbG9iYWxJbmRleCI6OX0sImN1cnJlbnRUb2tlbiI6eyJAY2xhc3MiOiJvcmcuYXhvbmZyYW1ld29yay5ldmVudGhhbmRsaW5nLkdsb2JhbFNlcXVlbmNlVHJhY2tpbmdUb2tlbiIsImdsb2JhbEluZGV4IjozfSwiY29udGV4dCI6bnVsbH0=\", \"subType\": \"00\"}}, \"tokenType\": \"org.axonframework.eventhandling.ReplayToken\"}"
            ));

            // when / then
            assertThat(join(nodeA.fetchToken("replaying", 0, context))).isNotNull();
        }

        @Test
        void fetchingSegmentsWithoutMasksFails() {
            assertThatThrownBy(() -> join(nodeA.fetchSegments(PROCESSOR, context)))
                    .hasRootCauseInstanceOf(NullPointerException.class);
        }
    }
}
