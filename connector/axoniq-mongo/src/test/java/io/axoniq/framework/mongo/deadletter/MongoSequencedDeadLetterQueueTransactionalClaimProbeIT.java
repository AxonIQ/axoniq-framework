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
import io.axoniq.framework.messaging.deadletter.EnqueueDecision;
import io.axoniq.framework.messaging.deadletter.GenericDeadLetter;
import io.axoniq.framework.mongo.DefaultMongoTemplate;
import io.axoniq.framework.mongo.MongoTemplate;
import io.axoniq.framework.mongo.transaction.ClientSessionTransactionManager;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.mongo.util.MongoTestImage;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.axonframework.messaging.eventhandling.conversion.DelegatingEventConverter;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two processors that process dead letters inside a MongoDB transaction each, and reach the same dead letter while the
 * first still holds it.
 *
 * @author Steven van Beelen
 */
@Testcontainers
class MongoSequencedDeadLetterQueueTransactionalClaimProbeIT {

    @Container
    private static final MongoDBContainer MONGO_CONTAINER = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet();

    private static final String DATABASE = "dead-letter-transactional-claim-probe";

    private MongoClient mongoClient;
    private MongoSequencedDeadLetterQueue<EventMessage> queue;
    private UnitOfWorkFactory unitOfWorkFactory;

    @BeforeEach
    void setUp() {
        mongoClient = MongoClients.create(MONGO_CONTAINER.getReplicaSetUrl(DATABASE));
        MongoTemplate mongoTemplate = DefaultMongoTemplate.builder().mongoDatabase(mongoClient, DATABASE).build();
        mongoTemplate.deadLetterCollection().deleteMany(Filters.empty());
        JacksonConverter jacksonConverter = new JacksonConverter();
        queue = new MongoSequencedDeadLetterQueue<>("processing-group",
                                                    mongoTemplate.deadLetterCollection(),
                                                    new MongoTransactionalExecutorProvider(mongoClient),
                                                    new DelegatingEventConverter(jacksonConverter),
                                                    jacksonConverter,
                                                    MongoSequencedDeadLetterQueueConfiguration.DEFAULT);
        unitOfWorkFactory = new TransactionalUnitOfWorkFactory(
                new ClientSessionTransactionManager(mongoClient),
                new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE)
        );
    }

    @AfterEach
    void tearDown() {
        mongoClient.close();
    }

    @Test
    void secondProcessorFindsNothingToProcessInsteadOfFailing() throws Exception {
        // given
        queue.enqueue("sequence", new GenericDeadLetter<>("sequence", EventTestUtils.asEventMessage("letter")), null)
             .orTimeout(30, TimeUnit.SECONDS).join();
        CountDownLatch firstIsProcessing = new CountDownLatch(1);
        CompletableFuture<EnqueueDecision<EventMessage>> firstFinishes = new CompletableFuture<>();
        ExecutorService pool = Executors.newFixedThreadPool(2);
        Future<Object> first = pool.submit(() -> unitOfWorkFactory.create().executeWithResult(
                context -> queue.process(letter -> {
                    firstIsProcessing.countDown();
                    return firstFinishes;
                }, context).thenApply(processed -> (Object) processed)).get(60, TimeUnit.SECONDS));
        assertThat(firstIsProcessing.await(10, TimeUnit.SECONDS)).isTrue();

        // when
        Future<Object> second = pool.submit(() -> unitOfWorkFactory.create().executeWithResult(
                context -> queue.process(letter -> CompletableFuture.completedFuture(Decisions.evict()), context)
                                .thenApply(processed -> (Object) processed)).get(30, TimeUnit.SECONDS));
        Object secondResult;
        try {
            secondResult = second.get(15, TimeUnit.SECONDS);
        } catch (Exception e) {
            secondResult = e;
        } finally {
            firstFinishes.complete(Decisions.evict());
        }

        // then
        assertThat(first.get(30, TimeUnit.SECONDS)).isEqualTo(true);
        pool.shutdownNow();
        assertThat(secondResult).isEqualTo(false);
    }
}
