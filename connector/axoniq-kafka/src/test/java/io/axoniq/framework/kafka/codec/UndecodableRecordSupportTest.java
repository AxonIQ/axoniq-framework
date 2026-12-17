/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.codec;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.test.appender.ListAppender;
import org.axonframework.messaging.core.Context;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.junit.jupiter.api.*;

import java.util.Optional;

import static io.axoniq.framework.kafka.utils.ConsumedRecords.foreign;
import static org.assertj.core.api.Assertions.*;

class UndecodableRecordSupportTest {

    private final ConsumerRecord<String, byte[]> record = foreign("parcels", 2, 17, "key", "not an event".getBytes());
    private final KafkaEventCodec<byte[]> carryingNoEvent =
            CodecTestFixtures.decodingWith(CodecTestFixtures.defaultCodec(), r -> Optional.empty());

    @Nested
    class Decode {

        @Test
        void returnsTheDecodedRecordWithoutApplyingThePolicy() {
            // given
            DecodedRecord expected = new DecodedRecord(EventTestUtils.createEvent(0), Context.empty());
            KafkaEventCodec<byte[]> codec =
                    CodecTestFixtures.decodingWith(CodecTestFixtures.defaultCodec(), r -> Optional.of(expected));

            // when
            Optional<DecodedRecord> decoded =
                    UndecodableRecordSupport.decodeOrApplyPolicy(UndecodableRecordPolicy.FAIL, codec, record);

            // then
            assertThat(decoded).contains(expected);
        }
    }

    @Nested
    class SkipAndLog {

        private Logger policyLogger;
        private ListAppender appender;

        @BeforeEach
        void attachAppender() {
            policyLogger = (Logger) LogManager.getLogger(UndecodableRecordPolicy.class);
            appender = new ListAppender("UndecodableRecordPolicy");
            appender.start();
            policyLogger.addAppender(appender);
        }

        @AfterEach
        void detachAppender() {
            policyLogger.removeAppender(appender);
            appender.stop();
        }

        @Test
        void logsWarningNamingTheRecordPosition() {
            // when
            Optional<DecodedRecord> decoded = UndecodableRecordSupport.decodeOrApplyPolicy(
                    UndecodableRecordPolicy.SKIP_AND_LOG, carryingNoEvent, record
            );

            // then
            assertThat(decoded).isEmpty();
            assertThat(appender.getEvents()).singleElement().satisfies(event -> {
                assertThat(event.getLevel()).isEqualTo(Level.WARN);
                assertThat(event.getMessage().getFormattedMessage())
                        .contains("[17]").contains("[2]").contains("[parcels]");
            });
        }

        @Test
        void logsTheCauseOfAMalformedRecord() {
            // given
            UndecodableRecordException cause = new UndecodableRecordException("bad timestamp");

            // when
            Optional<DecodedRecord> decoded = UndecodableRecordSupport.decodeOrApplyPolicy(
                    UndecodableRecordPolicy.SKIP_AND_LOG,
                    CodecTestFixtures.failingAt(CodecTestFixtures.defaultCodec(), 17, cause),
                    record
            );

            // then
            assertThat(decoded).isEmpty();
            assertThat(appender.getEvents()).singleElement().satisfies(event -> {
                assertThat(event.getLevel()).isEqualTo(Level.WARN);
                assertThat(event.getMessage().getFormattedMessage()).contains("[17]").contains("cannot be decoded");
                assertThat(event.getThrown()).isSameAs(cause);
            });
        }
    }

    @Nested
    class Fail {

        @Test
        void failRejectsTheRecord() {
            // when / then
            assertThatThrownBy(() -> UndecodableRecordSupport.decodeOrApplyPolicy(
                    UndecodableRecordPolicy.FAIL, carryingNoEvent, record))
                    .isInstanceOf(UndecodableRecordException.class)
                    .hasMessageContaining("[17]")
                    .hasMessageContaining("[parcels]");
        }

        @Test
        void failRejectsAMalformedRecordKeepingTheCause() {
            // given
            IllegalStateException cause = new IllegalStateException("cannot deserialize");

            // when / then
            assertThatThrownBy(() -> UndecodableRecordSupport.handle(
                    UndecodableRecordPolicy.FAIL, new TopicPartition("parcels", 2), 17, cause))
                    .isInstanceOf(UndecodableRecordException.class)
                    .hasMessageContaining("[17]")
                    .hasCause(cause);
        }
    }
}
