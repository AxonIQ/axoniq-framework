/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.axonserver.connector.event.axon;

import io.axoniq.axonserver.grpc.MetaDataValue;
import io.axoniq.axonserver.grpc.event.CancelScheduledEventRequest;
import io.axoniq.axonserver.grpc.event.Event;
import io.axoniq.axonserver.grpc.event.RescheduleEventRequest;
import io.axoniq.axonserver.grpc.event.ScheduleEventRequest;
import io.axoniq.axonserver.grpc.event.ScheduleToken;
import io.axoniq.framework.axonserver.connector.api.AxonServerConnectionManager;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.AxonException;
import org.axonframework.conversion.Converter;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.java.SimpleScheduleToken;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.junit.jupiter.api.*;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * Test class validating the {@link AxonServerEventScheduler} against an in-process Axon Server stand-in that records
 * the scheduling calls it receives.
 *
 * @author Marc Gathier
 * @author Jakob Hatzl
 */
class AxonServerEventSchedulerTest {

    private static final Instant TRIGGER = Instant.parse("2030-01-01T10:15:30Z");

    private static AxonServerStandIn axonServer;
    private static AxonServerStandIn.RecordingEventScheduler recorder;
    private static AxonServerConnectionManager connectionManager;

    private final Converter converter = new JacksonConverter();
    private AxonServerEventScheduler testSubject;

    @BeforeAll
    static void startServer() throws IOException {
        axonServer = AxonServerStandIn.start();
        recorder = axonServer.recorder();
        connectionManager = axonServer.connectionManager();
    }

    @AfterAll
    static void stopServer() throws InterruptedException {
        axonServer.close();
    }

    @BeforeEach
    void setUp() {
        recorder.reset();
        testSubject = schedulerBuilder().build();
        testSubject.start();
    }

    private AxonServerEventScheduler.Builder schedulerBuilder() {
        return AxonServerEventScheduler.builder()
                                       .connectionManager(connectionManager)
                                       .converter(converter);
    }

    @Nested
    class Schedule {

        @Test
        void schedulesPlainPayloadUnderItsClassNameWithoutRevisionAndTimestamp() {
            // given
            ScheduledPayload payload = new ScheduledPayload("text");

            // when
            org.axonframework.eventhandling.scheduling.ScheduleToken token = testSubject.schedule(TRIGGER, payload);

            // then
            assertThat(token).isInstanceOf(SimpleScheduleToken.class);
            ScheduleEventRequest request = recorder.scheduled.getFirst();
            assertThat(((SimpleScheduleToken) token).getTokenId()).isEqualTo(recorder.tokens.getFirst());
            assertThat(request.getInstant()).isEqualTo(TRIGGER.toEpochMilli());
            Event event = request.getEvent();
            // The binary class name, which Axon Framework 4 loads, not the MessageType name of this nested class.
            assertThat(event.getPayload().getType()).isEqualTo(ScheduledPayload.class.getName());
            assertThat(event.getPayload().getRevision()).isEmpty();
            assertThat(event.getPayload().getData().toByteArray())
                    .isEqualTo(converter.convert(payload, byte[].class));
            assertThat(event.getMessageIdentifier()).isNotBlank();
            assertThat(event.getTimestamp()).isZero();
            assertThat(event.getMetaDataMap()).isEmpty();
        }

        @Test
        void schedulesEventMessageLikeItsPayloadWithItsIdentifierAndMetadataAsText() {
            // given
            ScheduledPayload payload = new ScheduledPayload("text");
            EventMessage message = new GenericEventMessage(new MessageType("custom.Event", "2.0.0"),
                                                           payload,
                                                           org.axonframework.messaging.core.Metadata.with("key",
                                                                                                          "value"));

            // when
            testSubject.schedule(TRIGGER, message);

            // then the type of the message is not stored, as in Axon Framework 4
            Event event = recorder.scheduled.getFirst().getEvent();
            assertThat(event.getPayload().getType()).isEqualTo(ScheduledPayload.class.getName());
            assertThat(event.getPayload().getRevision()).isEmpty();
            assertThat(event.getPayload().getData().toByteArray())
                    .isEqualTo(converter.convert(payload, byte[].class));
            assertThat(event.getMessageIdentifier()).isEqualTo(message.identifier());
            assertThat(event.getTimestamp()).isZero();
            assertThat(event.getMetaDataMap())
                    .containsExactly(Map.entry("key", MetaDataValue.newBuilder().setTextValue("value").build()));
        }

        @Test
        void schedulesStringPayloadOfEventMessageInAxonFramework4Layout() {
            // given
            EventMessage message = new GenericEventMessage(new MessageType("custom.Event"), "text");

            // when
            testSubject.schedule(TRIGGER, message);

            // then
            Event event = recorder.scheduled.getFirst().getEvent();
            assertThat(event.getPayload().getType()).isEqualTo(String.class.getName());
            assertThat(event.getPayload().getData().toStringUtf8()).isEqualTo("\"text\"");
        }

        @Test
        void schedulesPlainStringPayloadInAxonFramework4Layout() {
            // when
            testSubject.schedule(TRIGGER, "text");

            // then Axon Framework 4's JacksonSerializer wrote a String payload as a JSON string
            Event event = recorder.scheduled.getFirst().getEvent();
            assertThat(event.getPayload().getType()).isEqualTo(String.class.getName());
            assertThat(event.getPayload().getData().toStringUtf8()).isEqualTo("\"text\"");
        }

        @Test
        void schedulesWithDurationRelativeToNow() {
            // given
            Instant before = Instant.now();

            // when
            testSubject.schedule(Duration.ofMinutes(5), new ScheduledPayload("text"));

            // then
            assertThat(recorder.scheduled.getFirst().getInstant())
                    .isBetween(before.plus(Duration.ofMinutes(5)).toEpochMilli(),
                               Instant.now().plus(Duration.ofMinutes(5)).toEpochMilli());
        }

        @Test
        void schedulesInConfiguredDefaultContext() {
            // given
            testSubject = schedulerBuilder().defaultContext("customContext").build();
            testSubject.start();

            // when
            testSubject.schedule(TRIGGER, new ScheduledPayload("text"));

            // then
            assertThat(recorder.contexts).containsExactly("customContext");
        }

        @Test
        void schedulesInConnectionManagersDefaultContextWithoutDefaultContext() {
            // when
            testSubject.schedule(TRIGGER, new ScheduledPayload("text"));

            // then
            assertThat(recorder.contexts).containsExactly(connectionManager.getDefaultContext());
        }

        @Test
        void failsWhenAxonServerDoesNotRespondWithinRequestTimeout() {
            // given
            recorder.respond.set(false);
            testSubject = schedulerBuilder().requestTimeout(200, TimeUnit.MILLISECONDS).build();
            testSubject.start();

            // when / then
            assertThatThrownBy(() -> testSubject.schedule(TRIGGER, new ScheduledPayload("text")))
                    .isInstanceOf(AxonException.class);
        }

        @Test
        void stopsWaitingForAxonServerWhenInterruptedAndKeepsTheInterruptFlag() throws InterruptedException {
            // given
            recorder.respond.set(false);
            testSubject = schedulerBuilder().requestTimeout(1, TimeUnit.MINUTES).build();
            testSubject.start();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            AtomicBoolean interruptFlag = new AtomicBoolean();
            Thread caller = new Thread(() -> {
                try {
                    testSubject.schedule(TRIGGER, new ScheduledPayload("text"));
                } catch (Throwable e) {
                    failure.set(e);
                }
                interruptFlag.set(Thread.currentThread().isInterrupted());
            });
            caller.start();
            await().atMost(Duration.ofSeconds(5)).until(() -> !recorder.scheduled.isEmpty());

            // when
            caller.interrupt();

            // then - the caller stops waiting long before the request timeout
            caller.join(Duration.ofSeconds(5));
            assertThat(caller.isAlive()).isFalse();
            assertThat(failure.get()).isInstanceOf(AxonException.class);
            assertThat(interruptFlag).isTrue();
        }

        @Test
        void rejectsSchedulingBeforeStart() {
            // given
            AxonServerEventScheduler notStarted = schedulerBuilder().build();

            // when / then
            assertThatThrownBy(() -> notStarted.schedule(TRIGGER, new ScheduledPayload("text")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(recorder.scheduled).isEmpty();
        }

        @Test
        void rejectsSchedulingAfterDispatchingIsShutDown() {
            // given
            testSubject.shutdownDispatching();

            // when / then
            assertThatThrownBy(() -> testSubject.schedule(Duration.ofMinutes(5), new ScheduledPayload("text")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(recorder.scheduled).isEmpty();
        }

        @Test
        void keepsDispatchingAfterShutdown() {
            // given the configuration's shutdown, which runs while the event processors stop
            testSubject.shutdown();

            // when
            testSubject.schedule(TRIGGER, new ScheduledPayload("text"));

            // then
            assertThat(recorder.scheduled).hasSize(1);
        }
    }

    @Nested
    class CancelSchedule {

        @Test
        void cancelsScheduleOfTokenInAxonServer() {
            // given
            recorder.knownTokens.add("12345");

            // when
            testSubject.cancelSchedule(new SimpleScheduleToken("12345"));

            // then
            assertThat(recorder.cancelled).extracting(CancelScheduledEventRequest::getToken)
                                          .containsExactly("12345");
        }

        @Test
        void throwsConvertedErrorWhenAxonServerRejectsCancellation() {
            // when / then
            assertThatThrownBy(() -> testSubject.cancelSchedule(new SimpleScheduleToken("unknown")))
                    .isInstanceOf(AxonException.class)
                    .hasMessageContaining("Schedule not found");
        }

        @Test
        void rejectsTokenOfAnotherScheduler() {
            // given
            org.axonframework.eventhandling.scheduling.ScheduleToken foreignToken =
                    new org.axonframework.eventhandling.scheduling.ScheduleToken() {
                    };

            // when / then
            assertThatThrownBy(() -> testSubject.cancelSchedule(foreignToken))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(recorder.cancelled).isEmpty();
        }

        @Test
        void rejectsCancellationAfterDispatchingIsShutDown() {
            // given
            testSubject.shutdownDispatching();

            // when / then
            assertThatThrownBy(() -> testSubject.cancelSchedule(new SimpleScheduleToken("12345")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(recorder.cancelled).isEmpty();
        }
    }

    @Nested
    class Reschedule {

        @Test
        void reschedulesWithDurationInOneCall() {
            // given
            EventMessage message = new GenericEventMessage(new MessageType("custom.Event"),
                                                           new ScheduledPayload("updated"),
                                                           org.axonframework.messaging.core.Metadata.with(
                                                                   "updated", "true"));

            // when
            org.axonframework.eventhandling.scheduling.ScheduleToken token =
                    testSubject.reschedule(new SimpleScheduleToken("12345"), Duration.ofDays(1), message);

            // then
            assertThat(recorder.cancelled).isEmpty();
            assertThat(recorder.scheduled).isEmpty();
            RescheduleEventRequest request = recorder.rescheduled.getFirst();
            assertThat(request.getToken()).isEqualTo("12345");
            assertThat(request.getEvent().getMessageIdentifier()).isEqualTo(message.identifier());
            assertThat(request.getEvent().getMetaDataMap()).containsKey("updated");
            assertThat(token).isEqualTo(new SimpleScheduleToken("12345"));
        }

        @Test
        void reschedulesWithoutTokenAsSchedule() {
            // when
            org.axonframework.eventhandling.scheduling.ScheduleToken token =
                    testSubject.reschedule(null, Duration.ofDays(1), new ScheduledPayload("text"));

            // then
            assertThat(recorder.rescheduled.getFirst().getToken()).isEmpty();
            assertThat(token).isEqualTo(new SimpleScheduleToken(recorder.tokens.getFirst()));
        }

        @Test
        void reschedulesWithInstantAsCancelAndSchedule() {
            // given
            recorder.knownTokens.add("12345");

            // when
            org.axonframework.eventhandling.scheduling.ScheduleToken token =
                    testSubject.reschedule(new SimpleScheduleToken("12345"), TRIGGER, new ScheduledPayload("text"));

            // then
            assertThat(recorder.rescheduled).isEmpty();
            assertThat(recorder.cancelled).extracting(CancelScheduledEventRequest::getToken)
                                          .containsExactly("12345");
            assertThat(recorder.scheduled.getFirst().getInstant()).isEqualTo(TRIGGER.toEpochMilli());
            assertThat(token).isEqualTo(new SimpleScheduleToken(recorder.tokens.getFirst()));
        }

        @Test
        void rejectsTokenOfAnotherScheduler() {
            // given
            org.axonframework.eventhandling.scheduling.ScheduleToken foreignToken =
                    new org.axonframework.eventhandling.scheduling.ScheduleToken() {
                    };

            // when / then
            assertThatThrownBy(() -> testSubject.reschedule(foreignToken,
                                                            Duration.ofDays(1),
                                                            new ScheduledPayload("text")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(recorder.rescheduled).isEmpty();
        }

        @Test
        void rejectsReschedulingAfterDispatchingIsShutDown() {
            // given
            testSubject.shutdownDispatching();

            // when / then
            assertThatThrownBy(() -> testSubject.reschedule(new SimpleScheduleToken("12345"),
                                                            Duration.ofDays(1),
                                                            new ScheduledPayload("text")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(recorder.rescheduled).isEmpty();
        }
    }

    @Nested
    class Build {

        @Test
        void requiresConverter() {
            // given
            AxonServerEventScheduler.Builder builder =
                    AxonServerEventScheduler.builder().connectionManager(connectionManager);

            // when / then
            assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void requiresConnectionManager() {
            // given
            AxonServerEventScheduler.Builder builder = AxonServerEventScheduler.builder().converter(converter);

            // when / then
            assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void rejectsNonPositiveRequestTimeout() {
            // given
            AxonServerEventScheduler.Builder builder = AxonServerEventScheduler.builder();

            // when / then
            assertThatThrownBy(() -> builder.requestTimeout(0, TimeUnit.SECONDS))
                    .isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void rejectsEmptyDefaultContext() {
            // given
            AxonServerEventScheduler.Builder builder = AxonServerEventScheduler.builder();

            // when / then
            assertThatThrownBy(() -> builder.defaultContext("")).isInstanceOf(AxonConfigurationException.class);
        }
    }

    record ScheduledPayload(String text) {

    }
}
