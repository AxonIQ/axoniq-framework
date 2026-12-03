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
import io.axoniq.framework.mongo.transaction.MongoSessionContexts;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.mongo.util.MongoTestImage;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GapAwareTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Probe: can the {@link MongoTokenStore} use the token documents that the Axon Framework 4 {@code MongoTokenStore}
 * wrote? The fixtures in {@code src/test/resources/af4-token-documents} are the output of the Axon Framework 4
 * extension-mongo {@code MongoTokenStore} (4 segments, segment 2 split into 2 and 6, a stored GapAwareTrackingToken, a
 * GlobalSequenceTrackingToken and the {@code __config} document), once serialized with Jackson and once with XStream.
 */
@Testcontainers
class MongoTokenStoreAf4DataIT {

    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet();

    private static final String AF4_STORAGE_IDENTIFIER = "fc2f03b2-5855-4a57-8502-2d2da47a471b";
    /** Masks as the migration script of the documentation computes them for segments 0, 1, 2, 3 and 6. */
    private static final Map<Integer, Integer> MASKS = Map.of(0, 3, 1, 3, 2, 7, 3, 3, 6, 7);

    private MongoClient client;
    private MongoCollection<Document> collection;
    private ProcessingContext context;
    private MongoTokenStore testSubject;

    @BeforeEach
    void setUp() {
        client = MongoClients.create(MONGO.getReplicaSetUrl("af4-data"));
        collection = client.getDatabase("af4-data").getCollection("trackingtokens");
        collection.drop();
        context = MongoSessionContexts.withSession(client);
        testSubject = new MongoTokenStore(
                collection,
                new MongoTransactionalExecutorProvider(client),
                new JacksonConverter(),
                MongoTokenStoreConfiguration.DEFAULT.nodeId("af5-node").claimTimeout(Duration.ofMillis(1))
        );
    }

    @AfterEach
    void tearDown() {
        client.close();
    }

    private void load(String fixture, boolean withMask) throws IOException {
        for (String line : Files.readAllLines(Path.of("src/test/resources/af4-token-documents/" + fixture))) {
            Document document = Document.parse(line);
            if (withMask) {
                document.append("mask", "__config".equals(document.getString("processorName"))
                        ? 0 : MASKS.get(document.getInteger("segment")));
            }
            collection.insertOne(document);
        }
    }

    @Nested
    class DocumentsWithoutMask {

        @Test
        void fetchSegmentsReadsTheSegmentsOfAxonFramework4() throws IOException {
            load("af4-jackson.jsonl", false);

            List<Segment> segments = testSubject.fetchSegments("proc", context).orTimeout(10, TimeUnit.SECONDS).join();

            assertThat(segments).extracting(Segment::getSegmentId).containsExactly(0, 1, 2, 3, 6);
        }

        @Test
        void fetchAvailableSegmentsReadsTheSegmentsOfAxonFramework4() throws IOException {
            load("af4-jackson.jsonl", false);

            List<Segment> segments = testSubject.fetchAvailableSegments("proc", context)
                                                .orTimeout(10, TimeUnit.SECONDS).join();

            assertThat(segments).hasSize(5);
        }
    }

    @Nested
    class DocumentsWithMaskPopulated {

        @Test
        void jacksonTokensAreRead() throws IOException {
            load("af4-jackson.jsonl", true);

            TrackingToken token = testSubject.fetchToken("proc", 0, context).orTimeout(10, TimeUnit.SECONDS).join();

            assertThat(token).isEqualTo(GapAwareTrackingToken.newInstance(10, List.of(3L, 5L)));
        }

        @Test
        void storageIdentifierIsTheOneOfAxonFramework4() throws IOException {
            load("af4-jackson.jsonl", true);

            String identifier = testSubject.retrieveStorageIdentifier(context).orTimeout(10, TimeUnit.SECONDS).join();

            assertThat(identifier).isEqualTo(AF4_STORAGE_IDENTIFIER);
        }

        @Test
        void xstreamTokensAreRead() throws IOException {
            load("af4-xstream.jsonl", true);

            TrackingToken token = testSubject.fetchToken("proc", 0, context).orTimeout(10, TimeUnit.SECONDS).join();

            assertThat(token).isEqualTo(GapAwareTrackingToken.newInstance(10, List.of(3L, 5L)));
        }
    }
}
