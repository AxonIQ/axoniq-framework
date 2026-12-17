/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.publishing;

import io.axoniq.framework.kafka.utils.RecordingKafkaClientFactory;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.axonframework.common.FutureUtils;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.*;

class TransactionalPublisherTest {

    private static final String PREFIX = "parcels-1-";

    private final RecordingKafkaClientFactory clientFactory = new RecordingKafkaClientFactory(true);

    private TransactionalPublisher<byte[]> publisher(@Nullable Executor commitExecutor) {
        return new TransactionalPublisher<>(clientFactory, Map.of(), new ByteArraySerializer(), PREFIX,
                                            KafkaEventSinkConfiguration.DEFAULT_MAX_IDLE_PRODUCERS, commitExecutor);
    }

    private static List<ProducerRecord<String, byte[]>> records(String... values) {
        return Arrays.stream(values)
                     .map(v -> new ProducerRecord<>("parcels", v, v.getBytes(StandardCharsets.UTF_8)))
                     .toList();
    }

    private MockProducer<String, byte[]> producer(int index) {
        return clientFactory.<byte[]>producers().get(index);
    }

    private static void assertPublicationFailure(CompletableFuture<?> result, Class<?> causeType) {
        assertThat(result).failsWithin(Duration.ofSeconds(5))
                          .withThrowableThat()
                          .havingCause()
                          .isInstanceOf(KafkaPublicationException.class)
                          .havingRootCause()
                          .isInstanceOf(causeType);
    }

    @Nested
    class FailingCommit {

        private final TransactionalPublisher<byte[]> testSubject = publisher(null);
        private MockProducer<String, byte[]> producer;

        @BeforeEach
        void warmUp() {
            testSubject.publishOutsideContext(records("warm-up")).orTimeout(5, TimeUnit.SECONDS).join();
            producer = producer(0);
        }

        private void assertDiscardedWithoutAbortAndReplacedUnderTheSameIdentifier(RuntimeException commitFailure) {
            // given
            producer.commitTransactionException = commitFailure;

            // when
            CompletableFuture<Void> result = testSubject.publishOutsideContext(records("p-1"));

            // then - Kafka allows no abort after these failures, so the producer is closed instead
            assertThat(result).failsWithin(Duration.ofSeconds(5))
                              .withThrowableThat()
                              .havingCause()
                              .isInstanceOf(KafkaPublicationException.class)
                              .havingCause()
                              .isSameAs(commitFailure);
            assertThat(producer.transactionAborted()).isFalse();
            assertThat(producer.closed()).isTrue();

            // when
            testSubject.publishOutsideContext(records("p-2")).orTimeout(5, TimeUnit.SECONDS).join();

            // then - a new producer takes over the transactional identifier of the discarded one
            assertThat(clientFactory.producers()).hasSize(2);
            assertThat(producer(1).transactionCommitted()).isTrue();
            assertThat(clientFactory.producerProperties().get(1))
                    .containsEntry(ProducerConfig.TRANSACTIONAL_ID_CONFIG, PREFIX + "0");
        }

        @Test
        void fencedDiscardsTheProducer() {
            assertDiscardedWithoutAbortAndReplacedUnderTheSameIdentifier(new ProducerFencedException("fenced"));
        }

        @Test
        void timingOutDiscardsTheProducer() {
            assertDiscardedWithoutAbortAndReplacedUnderTheSameIdentifier(new TimeoutException("commit timed out"));
        }

        @Test
        void interruptedDiscardsTheProducer() {
            // given - constructing an InterruptException interrupts the current thread; that flag is not under test
            InterruptException interrupted = new InterruptException("interrupted");
            assertThat(Thread.interrupted()).isTrue();

            // when / then
            assertDiscardedWithoutAbortAndReplacedUnderTheSameIdentifier(interrupted);
        }

        @Test
        void otherFailureAbortsTheTransactionAndReturnsTheProducer() {
            // given
            producer.commitTransactionException = new KafkaException("commit failed");

            // when
            CompletableFuture<Void> result = testSubject.publishOutsideContext(records("p-1"));

            // then
            assertPublicationFailure(result, KafkaException.class);
            assertThat(producer.transactionAborted()).isTrue();
            assertThat(producer.closed()).isFalse();

            // when
            producer.commitTransactionException = null;
            testSubject.publishOutsideContext(records("p-2")).orTimeout(5, TimeUnit.SECONDS).join();

            // then
            assertThat(clientFactory.producers()).hasSize(1);
            assertThat(producer.commitCount()).isEqualTo(2);
        }

        @Test
        void otherFailureWhoseAbortFailsTooDiscardsTheProducer() {
            // given
            producer.commitTransactionException = new KafkaException("commit failed");
            producer.abortTransactionException = new KafkaException("abort failed");

            // when
            CompletableFuture<Void> result = testSubject.publishOutsideContext(records("p-1"));

            // then
            assertPublicationFailure(result, KafkaException.class);
            assertThat(producer.closed()).isTrue();
        }
    }

    @Nested
    class FailingSend {

        private final RecordingKafkaClientFactory unacknowledging = new RecordingKafkaClientFactory(false);
        private final TransactionalPublisher<byte[]> testSubject = new TransactionalPublisher<>(
                unacknowledging, Map.of(), new ByteArraySerializer(), PREFIX,
                KafkaEventSinkConfiguration.DEFAULT_MAX_IDLE_PRODUCERS, null
        );

        @Test
        void aSendFailingBeforeTheCommitAbortsTheTransactionAndReturnsTheProducer() {
            // when
            CompletableFuture<Void> result = UnitOfWorkTestUtils.aUnitOfWork().executeWithResult(ctx -> {
                testSubject.send(ctx, records("p-1"));
                unacknowledging.<byte[]>producers().getFirst().errorNext(new KafkaException("not acknowledged"));
                return FutureUtils.emptyCompletedFuture();
            });

            // then
            assertThat(result).failsWithin(Duration.ofSeconds(5))
                              .withThrowableThat()
                              .havingRootCause()
                              .withMessage("not acknowledged");
            MockProducer<String, byte[]> producer = unacknowledging.<byte[]>producers().getFirst();
            assertThat(producer.transactionAborted()).isTrue();
            assertThat(producer.closed()).isFalse();
        }
    }

    @Nested
    class AbortingATransaction {

        private final TransactionalPublisher<byte[]> testSubject = publisher(null);

        @Test
        void aSendDuringASlowAbortIsRejectedWithoutWaitingForTheAbort() {
            // given - the abort that a failing context triggers waits for the broker until the gate opens
            CompletableFuture<Void> abortStarted = new CompletableFuture<>();
            CompletableFuture<Void> gate = new CompletableFuture<>();
            clientFactory.beforeAborting(() -> {
                abortStarted.complete(null);
                gate.orTimeout(10, TimeUnit.SECONDS).join();
            });
            AtomicReference<ProcessingContext> context = new AtomicReference<>();
            CompletableFuture<Void> failing = CompletableFuture.supplyAsync(
                    () -> UnitOfWorkTestUtils.aUnitOfWork().executeWithResult(ctx -> {
                        context.set(ctx);
                        testSubject.send(ctx, records("p-1"));
                        return CompletableFuture.<Void>failedFuture(new IllegalStateException("handler failed"));
                    })
            ).thenCompose(Function.identity());
            assertThat(abortStarted).succeedsWithin(Duration.ofSeconds(5));

            // when
            CompletableFuture<Void> lateSend =
                    CompletableFuture.runAsync(() -> testSubject.send(context.get(), records("p-2")));

            // then - the send is rejected while the abort still waits for the broker
            try {
                assertThat(lateSend).failsWithin(Duration.ofSeconds(5))
                                    .withThrowableThat()
                                    .havingCause()
                                    .isInstanceOf(IllegalStateException.class);
                assertThat(gate).isNotDone();
            } finally {
                gate.complete(null);
            }
            assertThat(failing).failsWithin(Duration.ofSeconds(5));
            MockProducer<String, byte[]> producer = producer(0);
            assertThat(producer.transactionAborted()).isTrue();
            assertThat(producer.closed()).isFalse();
        }
    }

    @Nested
    class WithACommitExecutor {

        private final List<Runnable> commits = new CopyOnWriteArrayList<>();
        private final TransactionalPublisher<byte[]> testSubject = publisher(commits::add);

        private void runCommits() {
            List<Runnable> pending = List.copyOf(commits);
            commits.clear();
            pending.forEach(Runnable::run);
        }

        /**
         * A producer returned to the pool twice would be handed to two transactions at once; two transactions that
         * are open at the same time must run on separate producers.
         */
        private void assertTwoOpenTransactionsUseSeparateProducers() {
            int before = clientFactory.producers().size();
            CompletableFuture<Void> first = publishInContext(testSubject, "open-1");
            CompletableFuture<Void> second = publishInContext(testSubject, "open-2");
            assertThat(clientFactory.producers()).hasSize(before + 1);
            runCommits();
            assertThat(List.of(first, second)).allSatisfy(f -> assertThat(f).succeedsWithin(Duration.ofSeconds(5)));
        }

        private static CompletableFuture<Void> publishInContext(TransactionalPublisher<byte[]> publisher,
                                                                String value) {
            return UnitOfWorkTestUtils.aUnitOfWork().executeWithResult(ctx -> {
                publisher.send(ctx, records(value));
                return FutureUtils.emptyCompletedFuture();
            });
        }

        private static void assertRejectedByTheExecutor(CompletableFuture<Void> result) {
            assertThat(result).failsWithin(Duration.ofSeconds(5))
                              .withThrowableThat()
                              .havingRootCause()
                              .isInstanceOf(RejectedExecutionException.class);
        }

        @Test
        void publicationOutsideAContextRunsTheWholeTransactionOnTheExecutor() {
            // when
            CompletableFuture<Void> result = testSubject.publishOutsideContext(records("p-1"));

            // then - not even a producer is created before the executor runs the transaction
            assertThat(result).isNotDone();
            assertThat(clientFactory.producers()).isEmpty();

            // when
            runCommits();

            // then
            assertThat(result).succeedsWithin(Duration.ofSeconds(5));
            assertThat(producer(0).transactionCommitted()).isTrue();
            assertThat(producer(0).history()).hasSize(1);
        }

        @Test
        void rejectedPublicationOutsideAContextFailsWithoutCreatingAProducer() {
            // given
            TransactionalPublisher<byte[]> rejecting = publisher(task -> {
                throw new RejectedExecutionException("executor shut down");
            });

            // when
            CompletableFuture<Void> result = rejecting.publishOutsideContext(records("p-1"));

            // then
            assertPublicationFailure(result, RejectedExecutionException.class);
            assertThat(clientFactory.producers()).isEmpty();
        }

        @Test
        void rejectedCommitAbortsTheTransactionAndReturnsTheProducer() {
            // given
            TransactionalPublisher<byte[]> rejecting = publisher(task -> {
                throw new RejectedExecutionException("executor shut down");
            });

            // when
            CompletableFuture<Void> result = publishInContext(rejecting, "p-1");

            // then
            assertRejectedByTheExecutor(result);
            MockProducer<String, byte[]> producer = producer(0);
            assertThat(producer.transactionAborted()).isTrue();
            assertThat(producer.closed()).isFalse();
        }

        @Test
        void rejectedCommitWhoseAbortFailsDiscardsTheProducer() {
            // given
            TransactionalPublisher<byte[]> rejecting = publisher(task -> {
                throw new RejectedExecutionException("executor shut down");
            });
            clientFactory.prepareProducers(p -> p.abortTransactionException = new KafkaException("abort failed"));

            // when
            CompletableFuture<Void> result = publishInContext(rejecting, "p-1");

            // then
            assertRejectedByTheExecutor(result);
            assertThat(producer(0).closed()).isTrue();
        }

        @Test
        void contextFailingAfterTheCommitWasHandedOffLeavesTheProducerToTheCommit() {
            // given - another prepare-commit handler fails while the Kafka commit waits for the executor
            CompletableFuture<Void> result = UnitOfWorkTestUtils.aUnitOfWork().executeWithResult(ctx -> {
                testSubject.send(ctx, records("p-1"));
                ctx.onPrepareCommit(c -> CompletableFuture.failedFuture(new IllegalStateException("other failed")));
                return FutureUtils.emptyCompletedFuture();
            });
            assertThat(commits).hasSize(1);

            // when
            runCommits();

            // then - the abort that the failing context triggers finds the transaction already finished
            assertThat(result).failsWithin(Duration.ofSeconds(5));
            MockProducer<String, byte[]> producer = producer(0);
            assertThat(producer.transactionCommitted()).isTrue();
            assertThat(producer.transactionAborted()).isFalse();
            assertTwoOpenTransactionsUseSeparateProducers();
        }

        @Test
        void failedCommitOnTheExecutorReturnsTheProducerExactlyOnce() {
            // given
            clientFactory.prepareProducers(p -> p.commitTransactionException = new KafkaException("commit failed"));
            CompletableFuture<Void> result = UnitOfWorkTestUtils.aUnitOfWork().executeWithResult(ctx -> {
                testSubject.send(ctx, records("p-1"));
                return FutureUtils.emptyCompletedFuture();
            });

            // when
            runCommits();

            // then - the failed commit aborts, and the failing context aborts nothing more
            assertThat(result).failsWithin(Duration.ofSeconds(5));
            MockProducer<String, byte[]> producer = producer(0);
            assertThat(producer.transactionAborted()).isTrue();
            producer.commitTransactionException = null;
            clientFactory.prepareProducers(p -> {
            });
            assertTwoOpenTransactionsUseSeparateProducers();
        }

        @Test
        void successfulCommitReturnsTheProducerExactlyOnce() {
            // given
            CompletableFuture<Void> result = testSubject.publishOutsideContext(records("p-1", "p-2"));

            // when
            runCommits();

            // then
            assertThat(result).succeedsWithin(Duration.ofSeconds(5));
            assertTwoOpenTransactionsUseSeparateProducers();
        }
    }

    @Nested
    class BeginningATransaction {

        private final TransactionalPublisher<byte[]> testSubject = publisher(null);

        @Test
        void failingToCreateAProducerIsAPublicationFailure() {
            // given
            clientFactory.failCreationWith(new KafkaException("no producer"));

            // when / then
            assertThatThrownBy(() -> testSubject.publishOutsideContext(records("p-1")))
                    .isInstanceOf(KafkaPublicationException.class)
                    .hasRootCauseMessage("no producer");
        }

        @Test
        void failingToInitializeTransactionsDiscardsTheProducer() {
            // given
            clientFactory.prepareProducers(p -> p.initTransactionException = new KafkaException("init failed"));

            // when / then
            assertThatThrownBy(() -> testSubject.publishOutsideContext(records("p-1")))
                    .isInstanceOf(KafkaPublicationException.class)
                    .hasRootCauseMessage("init failed");
            assertThat(producer(0).closed()).isTrue();

            // when
            clientFactory.prepareProducers(p -> {
            });
            testSubject.publishOutsideContext(records("p-2")).orTimeout(5, TimeUnit.SECONDS).join();

            // then - the identifier of the discarded producer is free again
            assertThat(clientFactory.producerProperties()).extracting(p -> p.get(ProducerConfig.TRANSACTIONAL_ID_CONFIG))
                                                          .containsExactly(PREFIX + "0", PREFIX + "0");
        }

        @Test
        void failingToBeginDiscardsTheProducer() {
            // given
            testSubject.publishOutsideContext(records("warm-up")).orTimeout(5, TimeUnit.SECONDS).join();
            MockProducer<String, byte[]> producer = producer(0);
            producer.beginTransactionException = new KafkaException("begin failed");

            // when / then
            assertThatThrownBy(() -> testSubject.publishOutsideContext(records("p-1")))
                    .isInstanceOf(KafkaPublicationException.class)
                    .hasRootCauseMessage("begin failed");
            assertThat(producer.closed()).isTrue();

            // when
            testSubject.publishOutsideContext(records("p-2")).orTimeout(5, TimeUnit.SECONDS).join();

            // then
            assertThat(clientFactory.producers()).hasSize(2);
            assertThat(producer(1).transactionCommitted()).isTrue();
        }

        @Test
        void failingToBeginRejectsLaterSendsInTheSameContext() {
            // given
            testSubject.publishOutsideContext(records("warm-up")).orTimeout(5, TimeUnit.SECONDS).join();
            producer(0).beginTransactionException = new KafkaException("begin failed");

            // when
            CompletableFuture<Void> result = UnitOfWorkTestUtils.aUnitOfWork().executeWithResult(ctx -> {
                assertThatThrownBy(() -> testSubject.send(ctx, records("p-1")))
                        .isInstanceOf(KafkaPublicationException.class);
                assertThatThrownBy(() -> testSubject.send(ctx, records("p-2")))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("could not be begun");
                return FutureUtils.emptyCompletedFuture();
            });

            // then - the context itself commits, without a Kafka transaction
            assertThat(result).succeedsWithin(Duration.ofSeconds(5));
            assertThat(clientFactory.producers()).hasSize(1);
        }
    }

    @Nested
    class CreatingTheFirstProducer {

        private final TransactionalPublisher<byte[]> testSubject = publisher(null);

        @Test
        void createsAnInitializedProducerThatTheFirstPublicationUses() {
            // when
            testSubject.createFirstProducer();

            // then
            assertThat(clientFactory.producers()).hasSize(1);
            assertThat(producer(0).transactionInitialized()).isTrue();

            // when
            testSubject.publishOutsideContext(records("p-1")).orTimeout(5, TimeUnit.SECONDS).join();

            // then
            assertThat(clientFactory.producers()).hasSize(1);
            assertThat(producer(0).history()).hasSize(1);
        }

        @Test
        void failingToCreateTheProducerLeavesItToTheFirstPublication() {
            // given
            clientFactory.failCreationWith(new KafkaException("broker unavailable"));

            // when
            testSubject.createFirstProducer();
            clientFactory.failCreationWith(null);
            testSubject.publishOutsideContext(records("p-1")).orTimeout(5, TimeUnit.SECONDS).join();

            // then
            assertThat(clientFactory.producers()).hasSize(1);
            assertThat(clientFactory.producerProperties().getFirst())
                    .containsEntry(ProducerConfig.TRANSACTIONAL_ID_CONFIG, PREFIX + "0");
        }
    }

    @Nested
    class RejectingTransactions {

        private final TransactionalPublisher<byte[]> testSubject = publisher(null);

        @Test
        void rejectsNewTransactionsWithoutCreatingAProducer() {
            // when
            testSubject.rejectTransactions();

            // then
            assertThatThrownBy(() -> testSubject.publishOutsideContext(records("p-1")))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("shut down");
            assertThat(clientFactory.producers()).isEmpty();
        }

        @Test
        void aTransactionThatBeganStillSendsAndCommits() {
            // when
            CompletableFuture<Void> result = UnitOfWorkTestUtils.aUnitOfWork().executeWithResult(ctx -> {
                testSubject.send(ctx, records("p-1"));
                testSubject.rejectTransactions();
                testSubject.send(ctx, records("p-2"));
                return FutureUtils.emptyCompletedFuture();
            });

            // then
            assertThat(result).succeedsWithin(Duration.ofSeconds(5));
            assertThat(producer(0).transactionCommitted()).isTrue();
            assertThat(producer(0).history()).hasSize(2);
        }
    }
}
