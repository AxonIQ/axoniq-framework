/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import io.axoniq.framework.kafka.codec.CodecTestFixtures;
import io.axoniq.framework.kafka.codec.DefaultKafkaEventCodec;
import io.axoniq.framework.kafka.codec.KafkaEventCodec;
import io.axoniq.framework.kafka.codec.UndecodableRecordException;
import io.axoniq.framework.kafka.codec.UndecodableRecordPolicy;
import io.axoniq.framework.kafka.common.KafkaResources;
import io.axoniq.framework.kafka.common.TopicSubscription;
import io.axoniq.framework.kafka.subscribing.BatchProcessor.BatchResult;
import io.axoniq.framework.kafka.subscribing.BatchProcessor.Outcome;
import io.axoniq.framework.kafka.subscribing.PartitionState.Batch;
import io.axoniq.framework.kafka.utils.ConsumedRecords;
import io.axoniq.framework.kafka.utils.RecordingEntitlementManager;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.axonframework.common.FutureUtils;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.stream.LongStream;

import static org.assertj.core.api.Assertions.assertThat;

class BatchProcessorTest {

    private static final String TOPIC = "parcels";
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

    private final DefaultKafkaEventCodec codec = CodecTestFixtures.defaultCodec();
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final RecordingEntitlementManager entitlementManager = new RecordingEntitlementManager();
    private final Map<String, Long> offsetsByEventId = new ConcurrentHashMap<>();
    private final List<List<Long>> unitsOfWork = new CopyOnWriteArrayList<>();
    private final List<ProcessingContext> contexts = new CopyOnWriteArrayList<>();
    private final List<Thread> processingThreads = new CopyOnWriteArrayList<>();
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicInteger submittedTasks = new AtomicInteger();
    private final PartitionState state = new PartitionState(PARTITION);
    private volatile int rejectedTask;
    private volatile Function<List<Long>, CompletableFuture<?>> handler =
            offsets -> FutureUtils.emptyCompletedFuture();

    record ParcelDispatched(String parcelId) {

    }

    @AfterEach
    void tearDown() {
        executor.shutdownNow();
    }

    private KafkaSubscribableEventSourceConfiguration configuration() {
        return KafkaSubscribableEventSourceConfiguration.create(codec, TopicSubscription.topics(TOPIC), "billing");
    }

    private BatchProcessor<byte[]> processor(KafkaSubscribableEventSourceConfiguration configuration) {
        return processor(configuration, codec);
    }

    private BatchProcessor<byte[]> processor(KafkaSubscribableEventSourceConfiguration configuration,
                                             KafkaEventCodec<byte[]> recordCodec) {
        return new BatchProcessor<>(
                configuration,
                recordCodec,
                this::process,
                UnitOfWorkTestUtils.SIMPLE_FACTORY,
                task -> {
                    if (submittedTasks.incrementAndGet() == rejectedTask) {
                        throw new RejectedExecutionException("task " + rejectedTask + " is rejected");
                    }
                    executor.execute(task);
                },
                entitlementManager,
                running::get
        );
    }

    private CompletableFuture<?> process(List<? extends EventMessage> events, @Nullable ProcessingContext context) {
        contexts.add(Objects.requireNonNull(context));
        processingThreads.add(Thread.currentThread());
        List<Long> offsets = events.stream().map(event -> offsetsByEventId.get(event.identifier())).toList();
        unitsOfWork.add(offsets);
        return handler.apply(offsets);
    }

    private List<ConsumerRecord<String, byte[]>> records(long from, long to) {
        return LongStream.range(from, to).mapToObj(this::eventRecord).toList();
    }

    private ConsumerRecord<String, byte[]> eventRecord(long offset) {
        EventMessage event = EventTestUtils.asEventMessage(new ParcelDispatched("p-" + offset));
        offsetsByEventId.put(event.identifier(), offset);
        ProducerRecord<String, byte[]> produced = codec.encode(event, TOPIC, null, null);
        return ConsumedRecords.consumed(produced, PARTITION.partition(), offset);
    }

    private BatchResult processed(BatchProcessor<byte[]> testSubject,
                                  Batch batch,
                                  List<ConsumerRecord<String, byte[]>> records) {
        CompletableFuture<BatchResult> result = testSubject.process(batch, records);
        assertThat(result).succeedsWithin(Duration.ofSeconds(5));
        return result.join();
    }

    @Nested
    class Processing {

        @Test
        void processesEveryEventInAUnitOfWorkOfItsOwnByDefault() {
            // given
            BatchProcessor<byte[]> testSubject = processor(configuration());

            // when
            BatchResult result = processed(testSubject, state.startBatch(), records(0, 3));

            // then
            assertThat(unitsOfWork).containsExactly(List.of(0L), List.of(1L), List.of(2L));
            assertThat(contexts).allSatisfy(context -> assertThat(context.getResource(KafkaResources.OFFSET))
                    .isNotNull());
            assertThat(result.outcome()).isEqualTo(Outcome.PROCESSED);
            assertThat(result.complete()).isTrue();
            assertThat(result.nextOffset()).isEqualTo(3);
        }

        @Test
        void groupsConsecutiveEventsInUnitsOfWorkOfTheConfiguredSize() {
            // given
            BatchProcessor<byte[]> testSubject = processor(configuration().withMaxBatchSize(2));

            // when
            BatchResult result = processed(testSubject, state.startBatch(), records(0, 5));

            // then - a unit of work of several events only carries the partition, not the resources of one record
            assertThat(unitsOfWork).containsExactly(List.of(0L, 1L), List.of(2L, 3L), List.of(4L));
            assertThat(contexts).allSatisfy(context -> {
                assertThat(context.getResource(KafkaResources.TOPIC_PARTITION)).isEqualTo(PARTITION);
                assertThat(context.getResource(KafkaResources.OFFSET)).isNull();
            });
            assertThat(result.outcome()).isEqualTo(Outcome.PROCESSED);
            assertThat(result.nextOffset()).isEqualTo(5);
        }

        @Test
        void neverProcessesOnTheCallingThread() {
            // given
            BatchProcessor<byte[]> testSubject = processor(configuration());

            // when
            processed(testSubject, state.startBatch(), records(0, 3));

            // then
            assertThat(processingThreads).hasSize(3).doesNotContain(Thread.currentThread());
        }

        @Test
        void claimsEveryRecordOnceAgainstTheEntitlement() {
            // given
            BatchProcessor<byte[]> testSubject = processor(configuration().withMaxBatchSize(2));
            processed(testSubject, state.startBatch(), records(0, 3));

            // when - the same records, and one more, are processed again, as after a retry
            processed(testSubject, state.startBatch(), records(0, 4));

            // then
            assertThat(entitlementManager.claims()).extracting(RecordingEntitlementManager.Claim::count)
                                                   .containsExactly(2, 1, 1);
        }
    }

    @Nested
    class EndingEarly {

        @Test
        void failingUnitOfWorkEndsTheBatchWithAllOfItsRecordsAsFailed() {
            // given
            RuntimeException failure = new IllegalStateException("handler failed");
            handler = offsets -> offsets.contains(2L)
                    ? CompletableFuture.failedFuture(failure)
                    : FutureUtils.emptyCompletedFuture();
            BatchProcessor<byte[]> testSubject = processor(configuration().withMaxBatchSize(2));

            // when
            BatchResult result = processed(testSubject, state.startBatch(), records(0, 6));

            // then
            assertThat(unitsOfWork).containsExactly(List.of(0L, 1L), List.of(2L, 3L));
            assertThat(result.outcome()).isEqualTo(Outcome.FAILED);
            assertThat(result.nextOffset()).isEqualTo(2);
            assertThat(result.failedRecords()).extracting(ConsumerRecord::offset).containsExactly(2L, 3L);
            assertThat(FutureUtils.unwrap(result.failure())).isSameAs(failure);
        }

        @Test
        void recordTheFailPolicyRejectsEndsTheUnitOfWorkBeforeItAndThenTheBatch() {
            // given
            KafkaEventCodec<byte[]> failingCodec =
                    CodecTestFixtures.failingAt(codec, 3, new IllegalArgumentException("unreadable"));
            BatchProcessor<byte[]> testSubject = processor(
                    configuration().withMaxBatchSize(3).withUndecodableRecordPolicy(UndecodableRecordPolicy.FAIL),
                    failingCodec
            );

            // when
            BatchResult result = processed(testSubject, state.startBatch(), records(0, 6));

            // then - the events before the rejected record are processed in a unit of work of their own
            assertThat(unitsOfWork).containsExactly(List.of(0L, 1L, 2L));
            assertThat(result.outcome()).isEqualTo(Outcome.UNDECODABLE);
            assertThat(result.nextOffset()).isEqualTo(3);
            assertThat(result.failure()).isInstanceOf(UndecodableRecordException.class);
        }

        @Test
        void recordTheSkipPolicySkipsIsLeftOutOfItsUnitOfWork() {
            // given
            KafkaEventCodec<byte[]> failingCodec =
                    CodecTestFixtures.failingAt(codec, 1, new IllegalArgumentException("unreadable"));
            BatchProcessor<byte[]> testSubject = processor(
                    configuration().withMaxBatchSize(2)
                                   .withUndecodableRecordPolicy(UndecodableRecordPolicy.SKIP_AND_LOG),
                    failingCodec
            );

            // when
            BatchResult result = processed(testSubject, state.startBatch(), records(0, 4));

            // then
            assertThat(unitsOfWork).containsExactly(List.of(0L), List.of(2L, 3L));
            assertThat(result.outcome()).isEqualTo(Outcome.PROCESSED);
            assertThat(result.complete()).isTrue();
        }

        @Test
        void unitOfWorkWhoseTaskTheExecutorRejectsDidNotStart() {
            // given
            rejectedTask = 2;
            BatchProcessor<byte[]> testSubject = processor(configuration().withMaxBatchSize(2));

            // when
            BatchResult result = processed(testSubject, state.startBatch(), records(0, 4));

            // then - the unit of work before it was processed; the rejected one is retried without its events failing
            assertThat(unitsOfWork).containsExactly(List.of(0L, 1L));
            assertThat(result.outcome()).isEqualTo(Outcome.NOT_STARTED);
            assertThat(result.nextOffset()).isEqualTo(2);
            assertThat(result.failure()).isInstanceOf(RejectedExecutionException.class);
        }

        @Test
        void firstUnitOfWorkWhoseTaskTheExecutorRejectsDidNotStart() {
            // given
            rejectedTask = 1;
            BatchProcessor<byte[]> testSubject = processor(configuration());

            // when
            BatchResult result = processed(testSubject, state.startBatch(), records(0, 2));

            // then
            assertThat(unitsOfWork).isEmpty();
            assertThat(result.outcome()).isEqualTo(Outcome.NOT_STARTED);
            assertThat(result.nextOffset()).isZero();
            assertThat(entitlementManager.claims()).isEmpty();
        }

        @Test
        void stopsAfterTheUnitOfWorkInProgressWhenTheMemberStops() {
            // given
            handler = offsets -> {
                running.set(false);
                return FutureUtils.emptyCompletedFuture();
            };
            BatchProcessor<byte[]> testSubject = processor(configuration());

            // when
            BatchResult result = processed(testSubject, state.startBatch(), records(0, 3));

            // then
            assertThat(unitsOfWork).containsExactly(List.of(0L));
            assertThat(result.outcome()).isEqualTo(Outcome.PROCESSED);
            assertThat(result.complete()).isFalse();
            assertThat(result.nextOffset()).isEqualTo(1);
        }

        @Test
        void stopsAfterTheUnitOfWorkInProgressWhenTheBatchIsCancelled() {
            // given
            Batch batch = state.startBatch();
            handler = offsets -> {
                batch.cancel();
                return FutureUtils.emptyCompletedFuture();
            };
            BatchProcessor<byte[]> testSubject = processor(configuration().withMaxBatchSize(2));

            // when
            BatchResult result = processed(testSubject, batch, records(0, 5));

            // then
            assertThat(unitsOfWork).containsExactly(List.of(0L, 1L));
            assertThat(result.outcome()).isEqualTo(Outcome.PROCESSED);
            assertThat(result.nextOffset()).isEqualTo(2);
        }
    }
}
