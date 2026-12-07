/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.mongo.deadletter;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.model.Filters;
import io.axoniq.framework.messaging.deadletter.Decisions;
import io.axoniq.framework.messaging.deadletter.GenericDeadLetter;
import io.axoniq.framework.mongo.DefaultMongoTemplate;
import io.axoniq.framework.mongo.MongoTemplate;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.mongo.util.MongoTestImage;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.axonframework.messaging.eventhandling.conversion.DelegatingEventConverter;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Validates, against a real MongoDB, that the {@link MongoSequencedDeadLetterQueue} hands every dead letter to exactly
 * one of several processors running at the same time, and that it returns a sequence larger than its query page size
 * complete and in order.
 *
 * @author Steven van Beelen
 */
@Testcontainers
class MongoSequencedDeadLetterQueueClaimAndPagingIT {

    @Container
    private static final MongoDBContainer MONGO_CONTAINER = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet();

    private static final String DATABASE = "dead-letter-claim-and-paging-test";
    private static final String PROCESSING_GROUP = "processing-group";

    private final JacksonConverter jacksonConverter = new JacksonConverter();
    private final DelegatingEventConverter eventConverter = new DelegatingEventConverter(jacksonConverter);
    private MongoClient mongoClient;
    private MongoTemplate mongoTemplate;

    @BeforeEach
    void setUp() {
        mongoClient = MongoClients.create(MONGO_CONTAINER.getReplicaSetUrl(DATABASE));
        mongoTemplate = DefaultMongoTemplate.builder().mongoDatabase(mongoClient, DATABASE).build();
        mongoTemplate.deadLetterCollection().deleteMany(Filters.empty());
    }

    @AfterEach
    void tearDown() {
        mongoClient.close();
    }

    private MongoSequencedDeadLetterQueue<EventMessage> queue(MongoSequencedDeadLetterQueueConfiguration configuration) {
        return new MongoSequencedDeadLetterQueue<>(PROCESSING_GROUP,
                                                   mongoTemplate.deadLetterCollection(),
                                                   new MongoTransactionalExecutorProvider(mongoClient),
                                                   eventConverter,
                                                   jacksonConverter,
                                                   configuration);
    }

    private static void enqueue(MongoSequencedDeadLetterQueue<EventMessage> queue, String sequence, String payload) {
        queue.enqueue(sequence,
                      new GenericDeadLetter<>(sequence, EventTestUtils.asEventMessage(payload)),
                      null).orTimeout(30, TimeUnit.SECONDS).join();
    }

    @Nested
    class WhenSeveralProcessorsRunAtTheSameTime {

        @Test
        void everyLetterIsHandledExactlyOnce() throws Exception {
            // given
            MongoSequencedDeadLetterQueue<EventMessage> queue = queue(MongoSequencedDeadLetterQueueConfiguration.DEFAULT);
            int sequences = 30;
            for (int i = 0; i < sequences; i++) {
                enqueue(queue, "sequence-" + i, "letter-" + i);
            }
            ConcurrentHashMap<String, AtomicInteger> handled = new ConcurrentHashMap<>();
            ExecutorService executor = Executors.newFixedThreadPool(8);

            // when
            List<Future<?>> processors = new ArrayList<>();
            for (int processor = 0; processor < 8; processor++) {
                processors.add(executor.submit(() -> {
                    boolean processedALetter = true;
                    while (processedALetter) {
                        processedALetter = queue.process(letter -> {
                            handled.computeIfAbsent(letter.message().identifier(), id -> new AtomicInteger())
                                   .incrementAndGet();
                            return CompletableFuture.completedFuture(Decisions.evict());
                        }, null).orTimeout(30, TimeUnit.SECONDS).join();
                    }
                }));
            }
            for (Future<?> processor : processors) {
                processor.get(60, TimeUnit.SECONDS);
            }
            executor.shutdown();

            // then
            assertThat(handled).hasSize(sequences);
            assertThat(handled.values()).allSatisfy(count -> assertThat(count).hasValue(1));
            assertThat(queue.size(null).join()).isZero();
        }
    }

    @Nested
    class WhenASequenceIsLargerThanTheQueryPageSize {

        @Test
        void sequenceIsReturnedCompleteAndInOrder() {
            // given
            MongoSequencedDeadLetterQueue<EventMessage> queue =
                    queue(MongoSequencedDeadLetterQueueConfiguration.DEFAULT.queryPageSize(3));
            List<String> expected = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                expected.add("letter-" + i);
                enqueue(queue, "sequence", "letter-" + i);
            }

            // when
            List<String> payloads = new ArrayList<>();
            queue.deadLetterSequence("sequence", null).orTimeout(30, TimeUnit.SECONDS).join().forEach(
                    letter -> payloads.add(letter.message().payloadAs(String.class, eventConverter))
            );

            // then
            assertThat(payloads).containsExactlyElementsOf(expected);
        }
    }
}
