/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.mongo.deadletter;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Filters;
import io.axoniq.framework.messaging.deadletter.DeadLetter;
import io.axoniq.framework.messaging.deadletter.Decisions;
import io.axoniq.framework.messaging.deadletter.GenericDeadLetter;
import io.axoniq.framework.messaging.deadletter.SequencedDeadLetterQueue;
import io.axoniq.framework.messaging.deadletter.SequencedDeadLetterQueueTest;
import io.axoniq.framework.messaging.deadletter.WrongDeadLetterTypeException;
import io.axoniq.framework.mongo.MongoAxoniqAddon;
import io.axoniq.framework.mongo.DefaultMongoTemplate;
import io.axoniq.framework.mongo.MongoTemplate;
import io.axoniq.framework.mongo.transaction.MongoSessionContexts;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.mongo.util.MongoTestImage;
import io.axoniq.license.entitlement.AxoniqAddonNotGrantedException;
import io.axoniq.license.entitlement.EntitlementManager;
import io.axoniq.license.entitlement.EntitlementMessageType;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.FutureUtils;
import org.axonframework.conversion.Converter;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.Context;
import org.axonframework.messaging.core.LegacyResources;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.StubProcessingContext;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.axonframework.messaging.eventhandling.conversion.DelegatingEventConverter;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.time.Clock;
import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Test class validating the {@link MongoSequencedDeadLetterQueue} and its
 * {@link MongoSequencedDeadLetterQueueConfiguration} against a real MongoDB. It runs the
 * {@link SequencedDeadLetterQueueTest} contract that every {@link SequencedDeadLetterQueue} implementation has to
 * satisfy, and adds what that contract does not cover: the requirement of a MongoDB session, the rejection of dead
 * letters from another implementation, the construction checks and index creation, the registration of the addon, the
 * hand-over of every letter to exactly one of several concurrent processors, and the paging of a sequence larger than
 * the query page size.
 *
 * @author Steven van Beelen
 */
@Testcontainers
class MongoSequencedDeadLetterQueueTest extends SequencedDeadLetterQueueTest<EventMessage> {

    private static final int MAX_SEQUENCES_AND_SEQUENCE_SIZE = 16;
    private static final String DATABASE = "dead-letter-contract-test";
    private static final String PROCESSING_GROUP = "some-processing-group";

    @Container
    private static final MongoDBContainer MONGO_CONTAINER = new MongoDBContainer(MongoTestImage.NAME).withReplicaSet();

    private final JacksonConverter jacksonConverter = new JacksonConverter();
    private final DelegatingEventConverter eventConverter = new DelegatingEventConverter(jacksonConverter);
    private final AtomicLong sequenceCounter = new AtomicLong(0);
    private MongoClient mongoClient;
    private MongoCollection<Document> collection;

    @Override
    protected SequencedDeadLetterQueue<EventMessage> buildTestSubject() {
        mongoClient = MongoClients.create(MONGO_CONTAINER.getReplicaSetUrl(DATABASE));
        MongoTemplate mongoTemplate = DefaultMongoTemplate.builder().mongoDatabase(mongoClient, DATABASE).build();
        collection = mongoTemplate.deadLetterCollection();
        collection.deleteMany(Filters.empty());
        return construct(PROCESSING_GROUP,
                         collection,
                         new MongoTransactionalExecutorProvider(mongoClient),
                         eventConverter,
                         jacksonConverter,
                         MongoSequencedDeadLetterQueueConfiguration.DEFAULT
                                 .maxSequences(MAX_SEQUENCES_AND_SEQUENCE_SIZE)
                                 .maxSequenceSize(MAX_SEQUENCES_AND_SEQUENCE_SIZE));
    }

    private MongoSequencedDeadLetterQueue<EventMessage> construct(String processingGroup,
                                                                  MongoCollection<Document> collection,
                                                                  TransactionalExecutorProvider<ClientSession> provider,
                                                                  EventConverter eventConverter,
                                                                  Converter genericConverter,
                                                                  MongoSequencedDeadLetterQueueConfiguration config) {
        return new MongoSequencedDeadLetterQueue<>(processingGroup,
                                                   collection,
                                                   provider,
                                                   eventConverter,
                                                   genericConverter,
                                                   config);
    }

    private MongoTransactionalExecutorProvider provider() {
        return new MongoTransactionalExecutorProvider(mongoClient);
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

    private MongoSequencedDeadLetterQueue<EventMessage> queueWith(MongoSequencedDeadLetterQueueConfiguration config) {
        return construct(PROCESSING_GROUP, collection, provider(), eventConverter, jacksonConverter, config);
    }

    private static void enqueueLetter(MongoSequencedDeadLetterQueue<EventMessage> queue,
                                      String sequence,
                                      String payload) {
        queue.enqueue(sequence,
                      new GenericDeadLetter<>(sequence, EventTestUtils.asEventMessage(payload)),
                      null).orTimeout(30, TimeUnit.SECONDS).join();
    }

    @Nested
    class WhenSeveralProcessorsRunAtTheSameTime {

        @Test
        void everyLetterIsHandledExactlyOnce() throws Exception {
            // given
            MongoSequencedDeadLetterQueue<EventMessage> queue =
                    queueWith(MongoSequencedDeadLetterQueueConfiguration.DEFAULT);
            int sequences = 30;
            for (int i = 0; i < sequences; i++) {
                enqueueLetter(queue, "sequence-" + i, "letter-" + i);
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
                    queueWith(MongoSequencedDeadLetterQueueConfiguration.DEFAULT.queryPageSize(3));
            List<String> expected = new ArrayList<>();
            for (int i = 0; i < 10; i++) {
                expected.add("letter-" + i);
                enqueueLetter(queue, "sequence", "letter-" + i);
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

    @Nested
    class ProcessingContextHandling {

        @Test
        void enqueueFailsWhenNoMongoDbSessionIsBoundToTheProcessingContext() {
            // given
            MongoSequencedDeadLetterQueue<EventMessage> testSubject = construct(
                    PROCESSING_GROUP, collection, provider(), eventConverter, jacksonConverter,
                    MongoSequencedDeadLetterQueueConfiguration.DEFAULT
            );

            // when / then
            assertThatThrownBy(() -> FutureUtils.joinAndUnwrap(testSubject.enqueue(
                    "sequenceIdentifier", generateInitialLetter(), new StubProcessingContext()
            ))).isInstanceOf(IllegalStateException.class);
            assertThat(collection.countDocuments()).isZero();
        }

        @Test
        void evictFailsForALetterThatDoesNotComeFromMongoDb() {
            // given
            MongoSequencedDeadLetterQueue<EventMessage> testSubject = construct(
                    PROCESSING_GROUP, collection, provider(), eventConverter, jacksonConverter,
                    MongoSequencedDeadLetterQueueConfiguration.DEFAULT
            );

            // when / then
            assertThatThrownBy(() -> FutureUtils.joinAndUnwrap(testSubject.evict(generateInitialLetter(), null)))
                    .isInstanceOf(WrongDeadLetterTypeException.class);
        }

        @Test
        void requeueFailsForALetterThatDoesNotComeFromMongoDb() {
            // given
            MongoSequencedDeadLetterQueue<EventMessage> testSubject = construct(
                    PROCESSING_GROUP, collection, provider(), eventConverter, jacksonConverter,
                    MongoSequencedDeadLetterQueueConfiguration.DEFAULT
            );

            // when / then
            assertThatThrownBy(() -> FutureUtils.joinAndUnwrap(
                    testSubject.requeue(generateInitialLetter(), letter -> letter, null)
            )).isInstanceOf(WrongDeadLetterTypeException.class);
        }
    }

    @Nested
    class Construction {

        @Test
        void createsTheIndexesByDefault() {
            // given
            collection.drop();

            // when
            construct(PROCESSING_GROUP, collection, provider(), eventConverter, jacksonConverter,
                      MongoSequencedDeadLetterQueueConfiguration.DEFAULT);

            // then
            assertThat(collection.listIndexes()).extracting(index -> index.getString("name"))
                                                .contains("processingGroupIdentifierIndex",
                                                          "processingGroupAndSequenceIdentifierIndex",
                                                          "uniqueDeadLetterEntryIndex");
        }

        @Test
        void skipsCreatingTheIndexesWhenDisabled() {
            // given
            collection.drop();

            // when
            construct(PROCESSING_GROUP, collection, provider(), eventConverter, jacksonConverter,
                      MongoSequencedDeadLetterQueueConfiguration.DEFAULT.ensureIndexes(false));

            // then
            assertThat(collection.listIndexes()).extracting(index -> index.getString("name"))
                                                .doesNotContain("processingGroupIdentifierIndex",
                                                                "processingGroupAndSequenceIdentifierIndex",
                                                                "uniqueDeadLetterEntryIndex");
        }

        @Test
        void nullProcessingGroupThrowsAxonConfigurationException() {
            assertThatThrownBy(() -> construct(null, collection, provider(), eventConverter, jacksonConverter,
                                               MongoSequencedDeadLetterQueueConfiguration.DEFAULT))
                    .isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void emptyProcessingGroupThrowsAxonConfigurationException() {
            assertThatThrownBy(() -> construct("", collection, provider(), eventConverter, jacksonConverter,
                                               MongoSequencedDeadLetterQueueConfiguration.DEFAULT))
                    .isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void nullDeadLetterCollectionThrowsAxonConfigurationException() {
            assertThatThrownBy(() -> construct("group", null, provider(), eventConverter, jacksonConverter,
                                               MongoSequencedDeadLetterQueueConfiguration.DEFAULT))
                    .isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void nullTransactionalExecutorProviderThrowsAxonConfigurationException() {
            assertThatThrownBy(() -> construct("group", collection, null, eventConverter, jacksonConverter,
                                               MongoSequencedDeadLetterQueueConfiguration.DEFAULT))
                    .isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void nullEventConverterThrowsAxonConfigurationException() {
            assertThatThrownBy(() -> construct("group", collection, provider(), null, jacksonConverter,
                                               MongoSequencedDeadLetterQueueConfiguration.DEFAULT))
                    .isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void nullGenericConverterThrowsAxonConfigurationException() {
            assertThatThrownBy(() -> construct("group", collection, provider(), eventConverter, null,
                                               MongoSequencedDeadLetterQueueConfiguration.DEFAULT))
                    .isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void nullConfigurationThrowsAxonConfigurationException() {
            assertThatThrownBy(() -> construct("group", collection, provider(), eventConverter, jacksonConverter,
                                               null))
                    .isInstanceOf(AxonConfigurationException.class);
        }
    }

    @Nested
    class TheConfiguration {

        private final MongoSequencedDeadLetterQueueConfiguration defaults =
                MongoSequencedDeadLetterQueueConfiguration.DEFAULT;

        @Test
        void defaultsMatchTheDocumentedValues() {
            assertThat(defaults.converter()).isInstanceOf(EventMessageDeadLetterMongoConverter.class);
            assertThat(defaults.maxSequences()).isEqualTo(1024);
            assertThat(defaults.maxSequenceSize()).isEqualTo(1024);
            assertThat(defaults.queryPageSize()).isEqualTo(100);
            assertThat(defaults.claimDuration()).isEqualTo(Duration.ofSeconds(30));
            assertThat(defaults.ensureIndexes()).isTrue();
            assertThat(defaults.allowDiskUse()).isTrue();
        }

        @Test
        void withMethodsReturnAnAdjustedCopyAndLeaveTheOriginalUntouched() {
            // given
            DeadLetterMongoConverter<EventMessage> customConverter = new EventMessageDeadLetterMongoConverter();

            // when
            MongoSequencedDeadLetterQueueConfiguration result = defaults.converter(customConverter)
                                                                        .maxSequences(1)
                                                                        .maxSequenceSize(2)
                                                                        .queryPageSize(3)
                                                                        .claimDuration(Duration.ofMinutes(4))
                                                                        .ensureIndexes(false)
                                                                        .allowDiskUse(false);

            // then
            assertThat(result.converter()).isSameAs(customConverter);
            assertThat(result.maxSequences()).isEqualTo(1);
            assertThat(result.maxSequenceSize()).isEqualTo(2);
            assertThat(result.queryPageSize()).isEqualTo(3);
            assertThat(result.claimDuration()).isEqualTo(Duration.ofMinutes(4));
            assertThat(result.ensureIndexes()).isFalse();
            assertThat(result.allowDiskUse()).isFalse();
            assertThat(defaults.maxSequences()).isEqualTo(1024);
            assertThat(defaults.ensureIndexes()).isTrue();
        }

        @Test
        void nullConverterThrowsAxonConfigurationException() {
            assertThatThrownBy(() -> defaults.converter(null)).isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void nonPositiveMaxSequencesThrowsAxonConfigurationException() {
            assertThatThrownBy(() -> defaults.maxSequences(0)).isInstanceOf(AxonConfigurationException.class);
            assertThatThrownBy(() -> defaults.maxSequences(-1)).isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void nonPositiveMaxSequenceSizeThrowsAxonConfigurationException() {
            assertThatThrownBy(() -> defaults.maxSequenceSize(0)).isInstanceOf(AxonConfigurationException.class);
            assertThatThrownBy(() -> defaults.maxSequenceSize(-1)).isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void nonPositiveQueryPageSizeThrowsAxonConfigurationException() {
            assertThatThrownBy(() -> defaults.queryPageSize(0)).isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void nullClaimDurationThrowsAxonConfigurationException() {
            assertThatThrownBy(() -> defaults.claimDuration(null)).isInstanceOf(AxonConfigurationException.class);
        }
    }

    @Nested
    class AddonRegistration {

        @Test
        void constructingTheQueueRegistersTheMongoAddonWithTheEntitlementManager() {
            // given / when
            construct("my_processing_group", collection, provider(), eventConverter, jacksonConverter,
                      MongoSequencedDeadLetterQueueConfiguration.DEFAULT);

            // then
            // claimMessage must not fail with an "addon not found" error, which would indicate the addon was never
            // registered. Other exceptions (e.g. grace period expired) are unrelated to registration.
            try {
                EntitlementManager.INSTANCE.claimMessage(MongoAxoniqAddon.IDENTIFIER,
                                                         EntitlementMessageType.EVENT,
                                                         1);
            } catch (AxoniqAddonNotGrantedException e) {
                assertThat(e.getMessage())
                        .as("MongoDB addon should be registered with the entitlement system")
                        .doesNotContain("Addon was not found in the application");
            }
        }
    }
}
