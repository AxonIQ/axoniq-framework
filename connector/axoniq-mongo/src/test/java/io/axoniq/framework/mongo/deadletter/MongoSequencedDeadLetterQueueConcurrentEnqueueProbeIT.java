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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Enqueues 24 dead letters into one sequence from 8 threads.
 *
 * @author Steven van Beelen
 */
@Testcontainers
class MongoSequencedDeadLetterQueueConcurrentEnqueueProbeIT {

    @Container
    private static final MongoDBContainer MONGO_CONTAINER = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet();

    private static final String DATABASE = "dead-letter-concurrent-enqueue-probe";

    @Test
    void concurrentEnqueuesToOneSequenceAllSucceed() throws Exception {
        // given
        MongoClient mongoClient = MongoClients.create(MONGO_CONTAINER.getReplicaSetUrl(DATABASE));
        MongoTemplate mongoTemplate = DefaultMongoTemplate.builder().mongoDatabase(mongoClient, DATABASE).build();
        mongoTemplate.deadLetterCollection().deleteMany(Filters.empty());
        JacksonConverter jacksonConverter = new JacksonConverter();
        MongoSequencedDeadLetterQueue<EventMessage> queue = new MongoSequencedDeadLetterQueue<>(
                "processing-group",
                mongoTemplate.deadLetterCollection(),
                new MongoTransactionalExecutorProvider(mongoClient),
                new DelegatingEventConverter(jacksonConverter),
                jacksonConverter,
                MongoSequencedDeadLetterQueueConfiguration.DEFAULT
        );
        ExecutorService executor = Executors.newFixedThreadPool(8);

        // when
        List<Future<String>> results = new ArrayList<>();
        for (int i = 0; i < 24; i++) {
            results.add(executor.submit(() -> {
                try {
                    queue.enqueue("sequence",
                                  new GenericDeadLetter<>("sequence", EventTestUtils.asEventMessage("letter")),
                                  null).orTimeout(30, TimeUnit.SECONDS).join();
                    return "ok";
                } catch (Exception e) {
                    return e.getMessage();
                }
            }));
        }
        List<String> outcomes = new ArrayList<>();
        for (Future<String> result : results) {
            outcomes.add(result.get(60, TimeUnit.SECONDS));
        }
        executor.shutdown();
        mongoClient.close();

        // then
        assertThat(outcomes).containsOnly("ok");
    }
}
