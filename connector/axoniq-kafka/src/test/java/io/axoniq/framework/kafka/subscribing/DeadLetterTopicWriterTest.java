/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import io.axoniq.framework.kafka.utils.RecordingKafkaClientFactory;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.*;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

class DeadLetterTopicWriterTest {

    private static final String SUFFIX = ".DLT";

    private final StopSignal stop = new StopSignal();

    private static ConsumerRecord<String, byte[]> failedRecord(long timestamp) {
        RecordHeaders headers = new RecordHeaders();
        headers.add("axon-message-id", bytes("event-1"));
        return new ConsumerRecord<>("parcels", 3, 42L, timestamp, TimestampType.CREATE_TIME, 0, 0,
                                    "parcel-1", bytes("payload"), headers, Optional.empty());
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static String header(ProducerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        assertThat(header).as("header %s", name).isNotNull();
        return new String(header.value(), StandardCharsets.UTF_8);
    }

    @Nested
    class Write {

        private final RecordingKafkaClientFactory clientFactory = new RecordingKafkaClientFactory(true);
        private final DeadLetterTopicWriter<byte[]> testSubject =
                DeadLetterTopicWriter.create(clientFactory, Map.of(), new ByteArraySerializer(), SUFFIX);

        @Test
        void writesTheRecordToItsDeadLetterTopicWithTheFailureAndOriginalPosition() {
            // given
            ConsumerRecord<String, byte[]> record = failedRecord(1_000L);

            // when
            boolean written = testSubject.write(record, new IllegalStateException("handler failed"), stop);

            // then
            assertThat(written).isTrue();
            MockProducer<String, byte[]> producer = clientFactory.<byte[]>producers().getFirst();
            assertThat(producer.history()).singleElement().satisfies(deadLetter -> {
                assertThat(deadLetter.topic()).isEqualTo("parcels.DLT");
                assertThat(deadLetter.partition()).isNull();
                assertThat(deadLetter.key()).isEqualTo("parcel-1");
                assertThat(deadLetter.value()).isEqualTo(bytes("payload"));
                assertThat(deadLetter.timestamp()).isEqualTo(1_000L);
                assertThat(header(deadLetter, "axon-message-id")).isEqualTo("event-1");
                assertThat(header(deadLetter, DeadLetterHeaders.EXCEPTION_CLASS))
                        .isEqualTo(IllegalStateException.class.getName());
                assertThat(header(deadLetter, DeadLetterHeaders.EXCEPTION_MESSAGE)).isEqualTo("handler failed");
                assertThat(header(deadLetter, DeadLetterHeaders.ORIGINAL_TOPIC)).isEqualTo("parcels");
                assertThat(header(deadLetter, DeadLetterHeaders.ORIGINAL_PARTITION)).isEqualTo("3");
                assertThat(header(deadLetter, DeadLetterHeaders.ORIGINAL_OFFSET)).isEqualTo("42");
            });
        }

        @Test
        void leavesTheTimestampToTheProducerWhenTheOriginalRecordHasNone() {
            // when
            testSubject.write(failedRecord(ConsumerRecord.NO_TIMESTAMP), new IllegalStateException("failed"), stop);

            // then
            assertThat(clientFactory.<byte[]>producers().getFirst().history())
                    .singleElement()
                    .satisfies(deadLetter -> assertThat(deadLetter.timestamp()).isNull());
        }

        @Test
        void addsNoExceptionMessageHeaderForAFailureWithoutMessage() {
            // when
            testSubject.write(failedRecord(1_000L), new IllegalStateException(), stop);

            // then
            assertThat(clientFactory.<byte[]>producers().getFirst().history())
                    .singleElement()
                    .satisfies(deadLetter -> assertThat(
                            deadLetter.headers().lastHeader(DeadLetterHeaders.EXCEPTION_MESSAGE)
                    ).isNull());
        }

        @Test
        void returnsFalseWhenSendingFails() {
            // given
            clientFactory.prepareProducers(producer -> producer.sendException = new KafkaException("send failed"));

            // when / then
            assertThat(testSubject.write(failedRecord(1_000L), new IllegalStateException("failed"), stop)).isFalse();
        }
    }

    @Nested
    class Acknowledgement {

        private final RecordingKafkaClientFactory clientFactory = new RecordingKafkaClientFactory(false);
        private final DeadLetterTopicWriter<byte[]> testSubject =
                DeadLetterTopicWriter.create(clientFactory, Map.of(), new ByteArraySerializer(), SUFFIX);

        private CompletableFuture<Boolean> writeAsync() {
            return CompletableFuture.supplyAsync(
                    () -> testSubject.write(failedRecord(1_000L), new IllegalStateException("failed"), stop)
            );
        }

        @Test
        void waitsForTheAcknowledgement() {
            // given
            CompletableFuture<Boolean> written = writeAsync();
            await().atMost(Duration.ofSeconds(5)).until(() -> clientFactory.producers().size() == 1
                    && clientFactory.producers().getFirst().history().size() == 1);
            assertThat(written).isNotDone();

            // when
            clientFactory.producers().getFirst().completeNext();

            // then
            assertThat(written).succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true);
        }

        @Test
        void returnsFalseWhenTheRecordIsNotAcknowledged() {
            // given
            CompletableFuture<Boolean> written = writeAsync();
            await().atMost(Duration.ofSeconds(5)).until(() -> clientFactory.producers().size() == 1
                    && clientFactory.producers().getFirst().history().size() == 1);

            // when
            clientFactory.producers().getFirst().errorNext(new KafkaException("not acknowledged"));

            // then
            assertThat(written).succeedsWithin(Duration.ofSeconds(5)).isEqualTo(false);
        }

        @Test
        void stopsWaitingAtTheStopDeadline() {
            // given
            CompletableFuture<Boolean> written = writeAsync();
            await().atMost(Duration.ofSeconds(5)).until(() -> clientFactory.producers().size() == 1
                    && clientFactory.producers().getFirst().history().size() == 1);

            // when
            stop.request(Duration.ZERO);

            // then
            assertThat(written).succeedsWithin(Duration.ofSeconds(5)).isEqualTo(false);
        }
    }

    @Nested
    class ProducerCreation {

        private final RecordingKafkaClientFactory clientFactory = new RecordingKafkaClientFactory(true);

        @Test
        void isCreatedOnceWhenTheFirstRecordIsWritten() {
            // given
            DeadLetterTopicWriter<byte[]> testSubject =
                    DeadLetterTopicWriter.create(clientFactory, Map.of(), new ByteArraySerializer(), SUFFIX);
            assertThat(clientFactory.producers()).isEmpty();

            // when
            testSubject.write(failedRecord(1_000L), new IllegalStateException("first"), stop);
            testSubject.write(failedRecord(2_000L), new IllegalStateException("second"), stop);

            // then
            assertThat(clientFactory.producers()).singleElement()
                                                 .satisfies(producer -> assertThat(producer.history()).hasSize(2));
            assertThat(clientFactory.producerClientNames()).containsExactly("dlt");
        }

        @Test
        void blocksForAtMostTheDeadLetterMaxBlockByDefault() {
            // given
            DeadLetterTopicWriter<byte[]> testSubject = DeadLetterTopicWriter.create(
                    clientFactory, Map.of(ProducerConfig.ACKS_CONFIG, "all"), new ByteArraySerializer(), SUFFIX
            );

            // when
            testSubject.write(failedRecord(1_000L), new IllegalStateException("failed"), stop);

            // then
            assertThat(clientFactory.producerProperties()).singleElement().satisfies(properties -> assertThat(
                    properties
            ).containsEntry(ProducerConfig.ACKS_CONFIG, "all").containsEntry(
                    ProducerConfig.MAX_BLOCK_MS_CONFIG, (int) ShutdownBudget.DEAD_LETTER_MAX_BLOCK.toMillis()
            ));
        }

        @Test
        void keepsAConfiguredMaxBlock() {
            // given
            DeadLetterTopicWriter<byte[]> testSubject = DeadLetterTopicWriter.create(
                    clientFactory, Map.of(ProducerConfig.MAX_BLOCK_MS_CONFIG, 500), new ByteArraySerializer(), SUFFIX
            );

            // when
            testSubject.write(failedRecord(1_000L), new IllegalStateException("failed"), stop);

            // then
            assertThat(clientFactory.producerProperties()).singleElement().satisfies(
                    properties -> assertThat(properties).containsEntry(ProducerConfig.MAX_BLOCK_MS_CONFIG, 500)
            );
        }
    }

    @Nested
    class Close {

        private final RecordingKafkaClientFactory clientFactory = new RecordingKafkaClientFactory(true);
        private final DeadLetterTopicWriter<byte[]> testSubject =
                DeadLetterTopicWriter.create(clientFactory, Map.of(), new ByteArraySerializer(), SUFFIX);

        @Test
        void closesTheProducer() {
            // given
            testSubject.write(failedRecord(1_000L), new IllegalStateException("failed"), stop);

            // when
            testSubject.close(Duration.ofSeconds(1));

            // then
            assertThat(clientFactory.producers()).singleElement().satisfies(p -> assertThat(p.closed()).isTrue());
        }

        @Test
        void createsNoProducerWhenNothingWasWritten() {
            // when
            testSubject.close(Duration.ofSeconds(1));

            // then
            assertThat(clientFactory.producers()).isEmpty();
        }

        @Test
        void writesNoRecordsOnceClosed() {
            // given
            testSubject.close(Duration.ofSeconds(1));

            // when
            boolean written = testSubject.write(failedRecord(1_000L), new IllegalStateException("failed"), stop);

            // then
            assertThat(written).isFalse();
            assertThat(clientFactory.producers()).isEmpty();
        }
    }
}
