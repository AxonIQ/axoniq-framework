/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.mongo;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import io.axoniq.framework.messaging.deadletter.Decisions;
import io.axoniq.framework.messaging.deadletter.GenericDeadLetter;
import io.axoniq.framework.messaging.deadletter.ThrowableCause;
import io.axoniq.framework.messaging.eventhandling.deadletter.DeadLetteringEventHandlingComponent;
import io.axoniq.framework.mongo.deadletter.MongoSequencedDeadLetterQueue;
import io.axoniq.framework.mongo.deadletter.MongoSequencedDeadLetterQueueConfiguration;
import io.axoniq.framework.mongo.token.MongoTokenStore;
import io.axoniq.framework.mongo.token.MongoTokenStoreConfiguration;
import io.axoniq.framework.mongo.transaction.ClientSessionTransactionManager;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.mongo.util.MongoTestImage;
import org.axonframework.common.FutureUtils;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.Message;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.AsyncInMemoryStreamableEventSource;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.axonframework.messaging.eventhandling.SimpleEventHandlingComponent;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.conversion.DelegatingEventConverter;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.mongodb.client.model.Filters.eq;
import static org.assertj.core.api.Assertions.assertThat;
import static org.axonframework.messaging.eventhandling.EventTestUtils.asEventMessage;

/**
 * Atomicity probe: one pooled processor with the Mongo token store, the Mongo dead letter queue and a projection
 * collection in the same database. Prints lines starting with {@code AF5PROBE}.
 * <p>
 * The failure is injected after the handler (and the dead letter enqueue) ran and the token was stored, before the
 * unit of work commits.
 */
@Testcontainers
class MongoAtomicityProbeIT {

    @Container
    private static final MongoDBContainer MONGO_CONTAINER = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet();

    private static final String PROCESSOR = "probe-group";

    private final JacksonConverter converter = new JacksonConverter();
    private final AtomicInteger handlerInvocations = new AtomicInteger();
    private final AtomicBoolean handlerRan = new AtomicBoolean();
    private final AtomicInteger injectedFailures = new AtomicInteger();

    private MongoClient mongoClient;
    private String database;
    private MongoTemplate template;
    private MongoSequencedDeadLetterQueue<EventMessage> queue;
    private MongoTransactionalExecutorProvider provider;

    @BeforeEach
    void setUp() {
        database = "probe_" + UUID.randomUUID().toString().replace("-", "");
        mongoClient = MongoClients.create(MONGO_CONTAINER.getReplicaSetUrl(database));
        template = DefaultMongoTemplate.builder().mongoDatabase(mongoClient, database).build();
        provider = new MongoTransactionalExecutorProvider(mongoClient);
        queue = new MongoSequencedDeadLetterQueue<>(PROCESSOR,
                                                    template.deadLetterCollection(),
                                                    provider,
                                                    new DelegatingEventConverter(converter),
                                                    converter,
                                                    MongoSequencedDeadLetterQueueConfiguration.DEFAULT);
    }

    @AfterEach
    void tearDown() {
        mongoClient.close();
    }

    private MongoCollection<Document> projection() {
        return mongoClient.getDatabase(database).getCollection("projection");
    }

    private UnitOfWorkFactory transactionalFactory() {
        return new TransactionalUnitOfWorkFactory(new ClientSessionTransactionManager(mongoClient),
                                                  new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE));
    }

    /** Stores the token, then fails once if the handler already ran. */
    private class FailingOnceAfterHandling extends MongoTokenStore {

        FailingOnceAfterHandling() {
            super(template.trackingTokensCollection(), provider, converter, MongoTokenStoreConfiguration.DEFAULT);
        }

        @Override
        public CompletableFuture<Void> storeToken(@Nullable TrackingToken token,
                                                  String processorName,
                                                  int segmentId,
                                                  ProcessingContext context) {
            return super.storeToken(token, processorName, segmentId, context).thenCompose(stored -> {
                if (handlerRan.get() && injectedFailures.compareAndSet(0, 1)) {
                    return CompletableFuture.failedFuture(new IllegalStateException("injected failure"));
                }
                return CompletableFuture.completedFuture(stored);
            });
        }
    }

    private void scenario(String label, String id) throws Exception {
        FailingOnceAfterHandling tokenStore = new FailingOnceAfterHandling();
        SimpleEventHandlingComponent simple = SimpleEventHandlingComponent.create(
                "projector", (event, context) -> Optional.of("seq")
        );
        simple.subscribe(new QualifiedName(Projected.class), (event, context) -> {
            handlerInvocations.incrementAndGet();
            handlerRan.set(true);
            String payloadId = event.payloadAs(Projected.class).id();
            if (payloadId.startsWith("bad")) {
                return MessageStream.<Message>failed(new IllegalStateException("handler fails for " + payloadId))
                                    .ignoreEntries();
            }
            FutureUtils.joinAndUnwrap(
                    provider.getTransactionalExecutor(context)
                            .accept(session -> projection().insertOne(
                                    session, new Document("_id", UUID.randomUUID().toString()).append("event", payloadId)
                            ))
            );
            return MessageStream.<Message>empty();
        });
        DeadLetteringEventHandlingComponent component = new DeadLetteringEventHandlingComponent(
                simple, queue, (letter, cause) -> Decisions.enqueue(ThrowableCause.truncated(cause)),
                transactionalFactory(), true
        );
        AsyncInMemoryStreamableEventSource eventSource = new AsyncInMemoryStreamableEventSource(false, false);
        ScheduledExecutorService coordinator = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor();
        PooledStreamingEventProcessor processor = new PooledStreamingEventProcessor(
                PROCESSOR, List.of(component),
                new PooledStreamingEventProcessorConfiguration(new EventProcessorConfiguration(PROCESSOR, null))
                        .eventSource(eventSource)
                        .unitOfWorkFactory(transactionalFactory())
                        .tokenStore(tokenStore)
                        .coordinatorExecutor(coordinator)
                        .workerExecutor(worker)
                        .initialSegmentCount(1)
                        .claimExtensionThreshold(1000)
        );
        FutureUtils.joinAndUnwrap(processor.start());
        eventSource.publishMessage(asEventMessage(new Projected(id)));
        long deadline = System.currentTimeMillis() + 60_000;
        boolean settled = false;
        while (System.currentTimeMillis() < deadline) {
            if (injectedFailures.get() == 1 && storedPosition() >= 1) {
                settled = true;
                Thread.sleep(2_000);
                break;
            }
            Thread.sleep(100);
        }
        processor.shutdown().get(15, TimeUnit.SECONDS);
        coordinator.shutdownNow();
        worker.shutdownNow();

        long deadLetters = queue.size(null).orTimeout(30, TimeUnit.SECONDS).join();
        long token = storedPosition();
        System.out.println("AF5PROBE " + label + " setup=AF5_PR825_TX deadLettersForE=" + deadLetters
                                   + " tokenPosition=" + token
                                   + " projectionWrites=" + projection().countDocuments(Filters.empty())
                                   + " handlerInvocations=" + handlerInvocations.get()
                                   + " injectedFailures=" + injectedFailures.get() + " settled=" + settled);
    }

    private long storedPosition() {
        Document tokenDoc = template.trackingTokensCollection().find(eq("processorName", PROCESSOR)).first();
        if (tokenDoc == null || tokenDoc.get("token") == null) {
            return -1;
        }
        return converter.convert(tokenDoc.get("token", org.bson.types.Binary.class).getData(),
                                 GlobalSequenceTrackingToken.class).getGlobalIndex();
    }

    @Test
    void s1DeadLetterVersusToken() throws Exception {
        scenario("S1", "bad-1");
    }

    @Test
    void s2ProjectionVersusToken() throws Exception {
        scenario("S2", "ok-1");
    }

    @Test
    void s3TwoTransactionalProcessorsOnOneLetter() throws Exception {
        // given
        queue.enqueue("sequence", new GenericDeadLetter<>("sequence", EventTestUtils.asEventMessage("letter")), null)
             .orTimeout(30, TimeUnit.SECONDS).join();
        UnitOfWorkFactory factory = transactionalFactory();
        CountDownLatch firstIsProcessing = new CountDownLatch(1);
        CompletableFuture<io.axoniq.framework.messaging.deadletter.EnqueueDecision<EventMessage>> firstFinishes =
                new CompletableFuture<>();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        Future<Object> first = pool.submit(() -> factory.create().executeWithResult(
                context -> queue.process(letter -> {
                    firstIsProcessing.countDown();
                    return firstFinishes;
                }, context).thenApply(processed -> (Object) processed)).get(60, TimeUnit.SECONDS));
        assertThat(firstIsProcessing.await(10, TimeUnit.SECONDS)).isTrue();

        // when
        long start = System.nanoTime();
        Future<Object> second = pool.submit(() -> factory.create().executeWithResult(
                context -> queue.process(letter -> CompletableFuture.completedFuture(Decisions.evict()), context)
                                .thenApply(processed -> (Object) processed)).get(30, TimeUnit.SECONDS));
        String secondResult;
        try {
            secondResult = "returned " + second.get(15, TimeUnit.SECONDS);
        } catch (java.util.concurrent.TimeoutException e) {
            secondResult = "BLOCKED over 15s";
        } catch (Exception e) {
            Throwable t = e;
            StringBuilder sb = new StringBuilder("EXCEPTION ");
            while (t != null) {
                sb.append(t.getClass().getSimpleName()).append(": ")
                  .append(String.valueOf(t.getMessage()).split("\n")[0], 0,
                          Math.min(90, String.valueOf(t.getMessage()).split("\n")[0].length())).append(" <- ");
                t = t.getCause();
            }
            secondResult = sb.toString();
        }
        long ms = (System.nanoTime() - start) / 1_000_000;
        firstFinishes.complete(Decisions.evict());
        Object firstResult;
        try {
            firstResult = first.get(30, TimeUnit.SECONDS);
        } catch (Exception e) {
            firstResult = "EXCEPTION " + e.getClass().getSimpleName();
        }
        pool.shutdownNow();

        // then
        System.out.println("AF5PROBE S3 setup=AF5_PR825_TX second=" + secondResult + " after_ms=" + ms
                                   + " first=" + firstResult
                                   + " remaining=" + queue.size(null).orTimeout(30, TimeUnit.SECONDS).join());
    }

    private record Projected(String id) {

    }
}
