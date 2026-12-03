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
import io.axoniq.framework.mongo.DefaultMongoTemplate;
import io.axoniq.framework.mongo.MongoTemplate;
import io.axoniq.framework.mongo.transaction.ClientSessionTransactionManager;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.mongo.util.MongoTestImage;
import org.axonframework.common.FutureUtils;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.AsyncInMemoryStreamableEventSource;
import org.axonframework.messaging.eventhandling.SimpleEventHandlingComponent;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.axonframework.messaging.eventhandling.EventTestUtils.asEventMessage;

/**
 * Validates that two nodes that split and merge the segments of one processor at the same time, as autoscaling does,
 * keep the segments in the {@link MongoTokenStore} a partition of the event stream, and keep processing every event.
 *
 * @author Mateusz Nowak
 */
@Testcontainers
class MongoTokenStoreSplitMergeIT {

    private static final Logger logger = LoggerFactory.getLogger(MongoTokenStoreSplitMergeIT.class);

    @Container
    private static final MongoDBContainer MONGO_CONTAINER = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet();

    private static final String DATABASE = "split-merge-it";
    private static final String PROCESSOR = "scaling-processor";
    private static final int EVENTS_PER_PHASE = 200;

    private final Map<String, AtomicInteger> handled = new ConcurrentHashMap<>();
    private final List<ScheduledExecutorService> executors = new ArrayList<>();
    private MongoClient mongoClient;
    private MongoCollection<Document> tokens;
    private AsyncInMemoryStreamableEventSource eventSource;
    private PooledStreamingEventProcessor nodeA;
    private PooledStreamingEventProcessor nodeB;

    @BeforeEach
    void setUp() {
        mongoClient = MongoClients.create(MONGO_CONTAINER.getReplicaSetUrl(DATABASE));
        MongoTemplate template = DefaultMongoTemplate.builder().mongoDatabase(mongoClient, DATABASE).build();
        tokens = template.trackingTokensCollection();
        tokens.drop();
        eventSource = new AsyncInMemoryStreamableEventSource(false, false);
        nodeA = processor(template, "nodeA");
        nodeB = processor(template, "nodeB");
        FutureUtils.joinAndUnwrap(nodeA.start());
        FutureUtils.joinAndUnwrap(nodeB.start());
    }

    @AfterEach
    void tearDown() throws Exception {
        nodeA.shutdown().get(15, TimeUnit.SECONDS);
        nodeB.shutdown().get(15, TimeUnit.SECONDS);
        executors.forEach(ScheduledExecutorService::shutdownNow);
        mongoClient.close();
    }

    private PooledStreamingEventProcessor processor(MongoTemplate template, String nodeId) {
        MongoTokenStore tokenStore = new MongoTokenStore(template.trackingTokensCollection(),
                                                         new MongoTransactionalExecutorProvider(mongoClient),
                                                         new JacksonConverter(),
                                                         MongoTokenStoreConfiguration.DEFAULT.nodeId(nodeId));
        SimpleEventHandlingComponent component = SimpleEventHandlingComponent.create(
                "counter", (event, context) -> Optional.of(event.identifier())
        );
        component.subscribe(new QualifiedName(String.class), (event, context) -> {
            handled.computeIfAbsent(event.payloadAs(String.class), k -> new AtomicInteger()).incrementAndGet();
            return MessageStream.empty();
        });
        ScheduledExecutorService coordinator = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService workers = Executors.newScheduledThreadPool(4);
        executors.add(coordinator);
        executors.add(workers);
        PooledStreamingEventProcessorConfiguration configuration = new PooledStreamingEventProcessorConfiguration(
                new EventProcessorConfiguration(PROCESSOR, null)
        ).eventSource(eventSource)
         .unitOfWorkFactory(new TransactionalUnitOfWorkFactory(
                 new ClientSessionTransactionManager(mongoClient),
                 new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE)
         ))
         .tokenStore(tokenStore)
         .coordinatorExecutor(coordinator)
         .workerExecutor(workers)
         .initialSegmentCount(4)
         .tokenClaimInterval(100)
         .claimExtensionThreshold(1000);
        return new PooledStreamingEventProcessor(PROCESSOR, List.of(component), configuration);
    }

    private void publish(int from) {
        for (int i = from; i < from + EVENTS_PER_PHASE; i++) {
            eventSource.publishMessage(asEventMessage("event-" + i));
        }
    }

    @RepeatedTest(20)
    void concurrentSplitsAndMergesOnTwoNodesKeepTheSegmentsAPartition(RepetitionInfo repetition) {
        // given
        publish(0);
        await().atMost(Duration.ofSeconds(30)).until(() -> handled.size() == EVENTS_PER_PHASE);

        // when both nodes split and merge at the same time
        Random random = new Random(repetition.getCurrentRepetition());
        AtomicInteger succeeded = new AtomicInteger();
        AtomicInteger failed = new AtomicInteger();
        List<CompletableFuture<Boolean>> instructions = new ArrayList<>();
        for (int round = 0; round < 60; round++) {
            for (PooledStreamingEventProcessor node : List.of(nodeA, nodeB)) {
                List<Integer> owned = new ArrayList<>(node.processingStatus().keySet());
                if (owned.isEmpty()) {
                    continue;
                }
                int segment = owned.get(random.nextInt(owned.size()));
                instructions.add(random.nextBoolean() ? node.splitSegment(segment) : node.mergeSegment(segment));
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(random.nextInt(15)));
        }
        for (CompletableFuture<Boolean> instruction : instructions) {
            try {
                if (instruction.get(30, TimeUnit.SECONDS)) {
                    succeeded.incrementAndGet();
                }
            } catch (Exception e) {
                failed.incrementAndGet();
            }
        }
        logger.info("PROBE split/merge instructions succeeded={} failed={}", succeeded, failed);

        // then the segments still cover every event exactly once
        List<Segment> segments = new ArrayList<>();
        for (Document d : tokens.find(new Document("processorName", PROCESSOR))) {
            segments.add(new Segment(d.getInteger("segment"), d.getInteger("mask")));
        }
        logger.info("PROBE segments after storm: {}", segments);
        for (int value = 0; value < 4096; value++) {
            int v = value;
            assertThat(segments.stream().filter(s -> s.matches(v)).count())
                    .as("segments covering value %s in %s", v, segments)
                    .isEqualTo(1);
        }
        assertThat(succeeded.get()).isPositive();

        // and every new event is still handled
        publish(EVENTS_PER_PHASE);
        await().atMost(Duration.ofSeconds(60)).until(() -> handled.size() == 2 * EVENTS_PER_PHASE);
    }
}
