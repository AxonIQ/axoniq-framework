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
import io.axoniq.framework.messaging.deadletter.DeadLetter;
import io.axoniq.framework.messaging.deadletter.GenericDeadLetter;
import io.axoniq.framework.messaging.deadletter.SequencedDeadLetterQueue;
import io.axoniq.framework.messaging.deadletter.SequencedDeadLetterQueueTest;
import io.axoniq.framework.mongo.DefaultMongoTemplate;
import io.axoniq.framework.mongo.MongoTemplate;
import io.axoniq.framework.mongo.transaction.MongoSessionContexts;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.mongo.util.MongoTestImage;
import org.bson.Document;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.Context;
import org.axonframework.messaging.core.LegacyResources;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.conversion.DelegatingEventConverter;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Runs the {@link SequencedDeadLetterQueueTest} contract that every {@link SequencedDeadLetterQueue} implementation has
 * to satisfy against the {@link MongoSequencedDeadLetterQueue} and a real MongoDB.
 *
 * @author Steven van Beelen
 */
@Testcontainers
class MongoSequencedDeadLetterQueueContractIT extends SequencedDeadLetterQueueTest<EventMessage> {

    private static final int MAX_SEQUENCES_AND_SEQUENCE_SIZE = 16;
    private static final String DATABASE = "dead-letter-contract-test";
    private static final String PROCESSING_GROUP = "some-processing-group";

    @Container
    private static final MongoDBContainer MONGO_CONTAINER = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet();

    private final JacksonConverter jacksonConverter = new JacksonConverter();
    private final DelegatingEventConverter eventConverter = new DelegatingEventConverter(jacksonConverter);
    private final AtomicLong sequenceCounter = new AtomicLong(0);
    private MongoClient mongoClient;

    @Override
    protected SequencedDeadLetterQueue<EventMessage> buildTestSubject() {
        mongoClient = MongoClients.create(MONGO_CONTAINER.getReplicaSetUrl(DATABASE));
        MongoTemplate mongoTemplate = DefaultMongoTemplate.builder().mongoDatabase(mongoClient, DATABASE).build();
        mongoTemplate.deadLetterCollection().deleteMany(Filters.empty());
        return new MongoSequencedDeadLetterQueue<>(
                PROCESSING_GROUP,
                mongoTemplate.deadLetterCollection(),
                new MongoTransactionalExecutorProvider(mongoClient),
                eventConverter,
                jacksonConverter,
                MongoSequencedDeadLetterQueueConfiguration.DEFAULT
                        .maxSequences(MAX_SEQUENCES_AND_SEQUENCE_SIZE)
                        .maxSequenceSize(MAX_SEQUENCES_AND_SEQUENCE_SIZE)
        );
    }

    @AfterEach
    void closeClient() {
        mongoClient.close();
    }

    @Override
    protected long maxSequences() {
        return MAX_SEQUENCES_AND_SEQUENCE_SIZE;
    }

    @Override
    protected long maxSequenceSize() {
        return MAX_SEQUENCES_AND_SEQUENCE_SIZE;
    }

    @Override
    public DeadLetter<EventMessage> generateInitialLetter() {
        return new GenericDeadLetter<>("sequenceIdentifier", generateEvent(), generateThrowable(), buildTestContext());
    }

    @Override
    protected DeadLetter<EventMessage> generateFollowUpLetter() {
        return new GenericDeadLetter<>("sequenceIdentifier", generateEvent(), (Throwable) null, buildTestContext());
    }

    private Context buildTestContext() {
        long seqNo = sequenceCounter.getAndIncrement();
        return Context.with(TrackingToken.RESOURCE_KEY, new GlobalSequenceTrackingToken(seqNo))
                      .withResource(LegacyResources.AGGREGATE_TYPE_KEY, "TestAggregate")
                      .withResource(LegacyResources.AGGREGATE_IDENTIFIER_KEY, "aggregate-" + seqNo)
                      .withResource(LegacyResources.AGGREGATE_SEQUENCE_NUMBER_KEY, seqNo);
    }

    @Override
    protected DeadLetter<EventMessage> mapToQueueImplementation(DeadLetter<EventMessage> deadLetter) {
        if (deadLetter instanceof MongoDeadLetter) {
            return deadLetter;
        }
        DeadLetterEntry entry = new DeadLetterEntry(PROCESSING_GROUP,
                                                    "no-such-sequence",
                                                    0L,
                                                    new Document(),
                                                    deadLetter.enqueuedAt(),
                                                    deadLetter.lastTouched(),
                                                    deadLetter.cause().orElse(null),
                                                    deadLetter.diagnostics(),
                                                    jacksonConverter);
        return new MongoDeadLetter<>(entry, deadLetter.diagnostics(), deadLetter.message(), deadLetter.context());
    }

    @Override
    protected void setClock(Clock clock) {
        GenericDeadLetter.clock = clock;
    }

    @Override
    protected ProcessingContext toProcessingContext(Context context) {
        return super.toProcessingContext(context) == null ? null : MongoSessionContexts.withSession(mongoClient);
    }

    @Override
    protected void assertLetter(DeadLetter<? extends EventMessage> expected,
                                DeadLetter<? extends EventMessage> actual) {
        assertMessage(expected.message(), actual.message());
        assertThat(actual.cause()).isEqualTo(expected.cause());
        assertThat(actual.enqueuedAt()).isEqualTo(expected.enqueuedAt().truncatedTo(ChronoUnit.NANOS));
        assertThat(actual.lastTouched()).isEqualTo(expected.lastTouched().truncatedTo(ChronoUnit.NANOS));
        assertThat(actual.diagnostics()).isEqualTo(expected.diagnostics());
        assertContext(expected.context(), actual.context());
    }

    @Override
    protected void assertMessage(EventMessage expected, EventMessage actual) {
        assertThat(actual.identifier()).isEqualTo(expected.identifier());
        assertThat(actual.type()).isEqualTo(expected.type());
        assertThat(actual.metadata()).isEqualTo(expected.metadata());
        assertThat(eventConverter.convertPayload(actual, expected.payloadType())).isEqualTo(expected.payload());
    }
}
