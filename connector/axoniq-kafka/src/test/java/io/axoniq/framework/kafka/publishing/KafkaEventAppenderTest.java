/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.publishing;

import io.axoniq.framework.kafka.codec.CodecTestFixtures;
import io.axoniq.framework.kafka.utils.RecordingKafkaClientFactory;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.annotation.AnnotationMessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.StubProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.axonframework.messaging.eventhandling.annotation.Event;
import org.junit.jupiter.api.*;

import java.util.List;

import static io.axoniq.framework.kafka.codec.CodecTestFixtures.header;
import static org.assertj.core.api.Assertions.assertThat;

class KafkaEventAppenderTest {

    private static final String TOPIC = "parcels";

    private final RecordingKafkaClientFactory clientFactory = new RecordingKafkaClientFactory(true);
    // Sends right away, so that the records can be inspected without committing the processing context.
    private final KafkaEventSink sink = new KafkaEventSink(
            clientFactory,
            KafkaEventSinkConfiguration.create(CodecTestFixtures.defaultCodec(), TopicResolver.fixed(TOPIC))
                                       .withConfirmationMode(ConfirmationMode.NONE)
    );
    private final ProcessingContext context =
            StubProcessingContext.withComponent(MessageTypeResolver.class, new AnnotationMessageTypeResolver());

    @Event(namespace = "parcels", name = "ParcelDispatched", version = "1.0")
    record ParcelDispatched(String parcelId) {

    }

    private List<ProducerRecord<String, byte[]>> published() {
        return clientFactory.<byte[]>producers().getFirst().history();
    }

    @Nested
    class Appending {

        @Test
        void appendsPayloadsWithTheTypeTheContextsResolverResolves() {
            // when
            KafkaEventAppender.forContext(context, sink).append(new ParcelDispatched("p-1"));

            // then - the @Event annotation decides the type, not the class name
            assertThat(published()).singleElement().satisfies(sent -> {
                assertThat(sent.topic()).isEqualTo(TOPIC);
                assertThat(header(sent.headers(), "axon-type")).isEqualTo("parcels.ParcelDispatched");
                assertThat(header(sent.headers(), "axon-version")).isEqualTo("1.0");
            });
        }

        @Test
        void appendsEventMessagesAsTheyAre() {
            // given
            EventMessage event = EventTestUtils.asEventMessage("a payload");

            // when
            KafkaEventAppender.forContext(context, sink).append(List.of(event));

            // then
            assertThat(published()).singleElement()
                                   .satisfies(sent -> assertThat(header(sent.headers(), "axon-id"))
                                           .isEqualTo(event.identifier()));
        }

        @Test
        void addsTheGivenMetadataToEveryEvent() {
            // when
            KafkaEventAppender.forContext(context, sink)
                              .append(List.of(new ParcelDispatched("p-1"), new ParcelDispatched("p-2")),
                                      Metadata.with("origin", "shipping"));

            // then
            assertThat(published()).hasSize(2).allSatisfy(
                    sent -> assertThat(header(sent.headers(), "axon-metadata-origin")).isEqualTo("shipping")
            );
        }
    }
}
