/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.axonserver.connector.event.axon;

import io.axoniq.framework.axonserver.connector.api.AxonServerConfiguration;
import io.axoniq.framework.axonserver.connector.api.AxonServerConnectionManager;
import io.axoniq.framework.axonserver.connector.configuration.AxonServerConfigurationEnhancer;
import io.axoniq.framework.axonserver.connector.event.AggregateBasedAxonServerEventStorageEngine;
import io.axoniq.framework.testcontainer.AxonServerContainer;
import io.axoniq.framework.testcontainer.AxonServerContainerUtils;
import io.axoniq.framework.testcontainer.SharedAxonServerContainer;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.util.AxonFramework4;
import org.axonframework.common.util.AxonFramework4.Flavor;
import org.axonframework.common.util.AxonFramework4.Payloads.CompatPayload;
import org.axonframework.conversion.Converter;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.axonframework.eventhandling.scheduling.java.SimpleScheduleToken;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.annotation.AnnotationMessageTypeResolver;
import org.axonframework.messaging.core.annotation.ClasspathHandlerDefinition;
import org.axonframework.messaging.core.annotation.ClasspathParameterResolverFactory;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.core.unitofwork.UnitOfWork;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventHandlingComponent;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.annotation.AnnotatedEventHandlingComponent;
import org.axonframework.messaging.eventhandling.annotation.Event;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.conversion.DelegatingEventConverter;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventstreaming.StreamingCondition;
import org.axonframework.modelling.saga.AnnotatedSagaManager;
import org.axonframework.modelling.saga.AssociationValue;
import org.axonframework.modelling.saga.SagaEventHandler;
import org.axonframework.modelling.saga.StartSaga;
import org.axonframework.modelling.saga.repository.AnnotatedSagaRepository;
import org.axonframework.modelling.saga.repository.inmemory.InMemorySagaStore;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * Integration test class validating the {@link AxonServerEventScheduler} against Axon Server, together with Axon
 * Framework 4.13.2's own {@code AxonServerEventScheduler} on the same aggregate-based context: events scheduled by
 * either version fire in Axon Server and are read by the other, and either version cancels and reschedules the events
 * the other scheduled.
 *
 * @author Jakob Hatzl
 */
@Tag("slow")
class AxonServerEventSchedulerIT {

    private static final String CONTEXT = "legacy-event-scheduling";
    private static final String DCB_CONTEXT = "legacy-event-scheduling-dcb";
    private static final Duration FIRING_DELAY = Duration.ofSeconds(2);
    private static final Duration FIRING_TIMEOUT = Duration.ofSeconds(30);
    private static final CompatPayload PAYLOAD = new CompatPayload("text", 3, Instant.parse("2026-10-06T10:15:30Z"));

    private static final AxonServerContainer axonServer = SharedAxonServerContainer.INSTANCE;

    private static AxonFramework4 axonFramework4;
    private static AxonServerConnectionManager connectionManager;
    private static Object axonFramework4ConnectionManager;

    @BeforeAll
    static void setUp() throws IOException {
        SharedAxonServerContainer.ensureStarted();
        createContext(CONTEXT, AxonServerContainerUtils.NO_DCB_CONTEXT);
        createContext(DCB_CONTEXT, AxonServerContainerUtils.DCB_CONTEXT);
        String servers = axonServer.getHost() + ":" + axonServer.getGrpcPort();
        connectionManager = AxonServerConnectionManager.builder()
                                                       .axonServerConfiguration(AxonServerConfiguration.builder()
                                                                                                       .servers(servers)
                                                                                                       .context(CONTEXT)
                                                                                                       .build())
                                                       .build();
        axonFramework4 = AxonFramework4.withAxonServerConnector();
        Object configurationBuilder = axonFramework4.callStatic(
                "org.axonframework.axonserver.connector.AxonServerConfiguration", "builder"
        );
        axonFramework4.call(configurationBuilder, "servers", servers);
        axonFramework4.call(configurationBuilder, "context", CONTEXT);
        Object configuration = axonFramework4.call(configurationBuilder, "build");
        Object managerBuilder = axonFramework4.callStatic(
                "org.axonframework.axonserver.connector.AxonServerConnectionManager", "builder"
        );
        axonFramework4.call(managerBuilder, "axonServerConfiguration", configuration);
        axonFramework4ConnectionManager = axonFramework4.call(managerBuilder, "build");
    }

    private static void createContext(String context, boolean dcb) throws IOException {
        try {
            AxonServerContainerUtils.deleteContext(axonServer.getHost(), axonServer.getHttpPort(), context);
        } catch (IOException e) {
            // The context did not exist yet.
        }
        AxonServerContainerUtils.createContext(axonServer.getHost(), axonServer.getHttpPort(), context, dcb);
    }

    @AfterAll
    static void tearDown() throws IOException {
        if (axonFramework4ConnectionManager != null) {
            axonFramework4.call(axonFramework4ConnectionManager, "shutdown");
        }
        if (connectionManager != null) {
            connectionManager.shutdown();
        }
        if (axonFramework4 != null) {
            axonFramework4.close();
        }
    }

    private static AxonServerEventScheduler axonFramework5Scheduler(Flavor flavor) {
        return axonFramework5Scheduler(flavor, CONTEXT);
    }

    private static AxonServerEventScheduler axonFramework5Scheduler(Flavor flavor, String context) {
        AxonServerEventScheduler scheduler = AxonServerEventScheduler.builder()
                                                                     .connectionManager(connectionManager)
                                                                     .converter(flavor.axonFramework5Converter())
                                                                     .defaultContext(context)
                                                                     .build();
        scheduler.start();
        return scheduler;
    }

    private static Object axonFramework4Scheduler(Flavor flavor) {
        return axonFramework4Scheduler(flavor, CONTEXT);
    }

    private static Object axonFramework4Scheduler(Flavor flavor, String context) {
        Object builder = axonFramework4.callStatic(
                "org.axonframework.axonserver.connector.event.axon.AxonServerEventScheduler", "builder"
        );
        axonFramework4.call(builder, "eventSerializer", flavor.axonFramework4Serializer(axonFramework4));
        axonFramework4.call(builder, "connectionManager", axonFramework4ConnectionManager);
        axonFramework4.call(builder, "defaultContext", context);
        Object scheduler = axonFramework4.call(builder, "build");
        axonFramework4.call(scheduler, "start");
        return scheduler;
    }

    private static Object axonFramework4Event(Object payload, Map<String, ?> metadata) {
        return axonFramework4.create("org.axonframework.eventhandling.GenericEventMessage", payload, metadata);
    }

    private static String axonFramework4TokenId(Object axonFramework4Token) {
        return (String) axonFramework4.call(axonFramework4Token, "getTokenId");
    }

    private static Instant trigger() {
        return Instant.now().plus(FIRING_DELAY);
    }

    @Nested
    class ScheduledByAxonFramework4 {

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void firedEventIsReadByAxonFramework5(Flavor flavor) {
            // given
            AxonFramework5Reader reader = new AxonFramework5Reader(flavor);
            UUID metadataId = UUID.randomUUID();
            Map<String, Object> metadata = new HashMap<>();
            metadata.put("text", "value");
            metadata.put("number", 42L);
            metadata.put("flag", true);
            metadata.put("id", metadataId);
            Object event = axonFramework4Event(PAYLOAD, metadata);
            String identifier = (String) axonFramework4.call(event, "getIdentifier");

            // when
            axonFramework4.call(axonFramework4Scheduler(flavor), "schedule", trigger(), event);

            // then
            EventMessage fired = reader.awaitEvent(identifier);
            // Axon Framework 4 wrote no revision, which Axon Framework 5 reads as version 0.0.0.
            assertThat(fired.type()).isEqualTo(new MessageType(CompatPayload.class.getName(), "0.0.0"));
            assertThat(fired.payloadAs(CompatPayload.class, flavor.axonFramework5Converter())).isEqualTo(PAYLOAD);
            assertThat(fired.timestamp()).isAfter(Instant.now().minus(FIRING_TIMEOUT));
            // Typed Axon Framework 4 values arrive as Strings, others as the text of their serialized form.
            assertThat(fired.metadata()).containsEntry("text", "value")
                                        .containsEntry("number", "42")
                                        .containsEntry("flag", "true");
            assertThat(fired.metadata().get("id")).contains(metadataId.toString());
        }

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void firedStringAndBinaryPayloadsReachAxonFramework5InTheirAxonFramework4Form(Flavor flavor) {
            // given
            AxonFramework5Reader reader = new AxonFramework5Reader(flavor);
            Object text = axonFramework4Event(AxonFramework4.TEXT_PAYLOAD, Map.of());
            Object binary = axonFramework4Event(AxonFramework4.BINARY_PAYLOAD, Map.of());
            Object axonFramework4Scheduler = axonFramework4Scheduler(flavor);

            // when
            axonFramework4.call(axonFramework4Scheduler, "schedule", trigger(), text);
            axonFramework4.call(axonFramework4Scheduler, "schedule", trigger(), binary);

            // then Axon Framework 5 reads the bytes Axon Framework 4's serializer wrote, a JSON string or an XStream
            // element, not the value: as for any stored Axon Framework 4 event, event transformation maps them
            Object serializer = flavor.axonFramework4Serializer(axonFramework4);
            Converter converter = flavor.axonFramework5Converter();
            EventMessage firedText = reader.awaitEvent((String) axonFramework4.call(text, "getIdentifier"));
            EventMessage firedBinary = reader.awaitEvent((String) axonFramework4.call(binary, "getIdentifier"));
            assertThat(firedText.payloadAs(byte[].class, converter))
                    .isEqualTo(axonFramework4.serialize(serializer, AxonFramework4.TEXT_PAYLOAD, byte[].class));
            assertThat(firedBinary.payloadAs(byte[].class, converter))
                    .isEqualTo(axonFramework4.serialize(serializer, AxonFramework4.BINARY_PAYLOAD, byte[].class));
        }

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void axonFramework5CancelsTheScheduledEvent(Flavor flavor) {
            // given
            AxonFramework5Reader reader = new AxonFramework5Reader(flavor);
            Object axonFramework4Scheduler = axonFramework4Scheduler(flavor);
            Object cancelled = axonFramework4Event(PAYLOAD, Map.of());
            Object marker = axonFramework4Event(PAYLOAD, Map.of());
            Object token = axonFramework4.call(axonFramework4Scheduler, "schedule", trigger(), cancelled);
            axonFramework4.call(axonFramework4Scheduler, "schedule", trigger().plusSeconds(1), marker);

            // when
            axonFramework5Scheduler(flavor).cancelSchedule(new SimpleScheduleToken(axonFramework4TokenId(token)));

            // then the marker scheduled after it fires, and the cancelled event did not
            reader.awaitEvent((String) axonFramework4.call(marker, "getIdentifier"));
            assertThat(reader.identifiers()).doesNotContain((String) axonFramework4.call(cancelled, "getIdentifier"));
        }

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void axonFramework5ReschedulesTheScheduledEventWithADuration(Flavor flavor) {
            // given
            AxonFramework5Reader reader = new AxonFramework5Reader(flavor);
            Object original = axonFramework4Event(PAYLOAD, Map.of());
            Object token = axonFramework4.call(axonFramework4Scheduler(flavor),
                                               "schedule",
                                               trigger(),
                                               original);
            EventMessage replacement = new GenericEventMessage(new MessageType("legacy.Rescheduled", "2.0.0"),
                                                               PAYLOAD,
                                                               Metadata.with("rescheduled", "true"));

            // when
            ScheduleToken rescheduled = axonFramework5Scheduler(flavor).reschedule(
                    new SimpleScheduleToken(axonFramework4TokenId(token)), FIRING_DELAY.plusSeconds(1), replacement
            );

            // then the replacement, due after the original, fires, and the original did not
            EventMessage fired = reader.awaitEvent(replacement.identifier());
            assertThat(fired.type()).isEqualTo(new MessageType(CompatPayload.class.getName(), "0.0.0"));
            assertThat(fired.payloadAs(CompatPayload.class, flavor.axonFramework5Converter())).isEqualTo(PAYLOAD);
            assertThat(fired.metadata()).containsEntry("rescheduled", "true");
            assertThat(rescheduled).isInstanceOf(SimpleScheduleToken.class);
            assertThat(reader.identifiers()).doesNotContain((String) axonFramework4.call(original, "getIdentifier"));
        }

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void axonFramework5ReschedulesTheScheduledEventWithAnInstant(Flavor flavor) {
            // given
            AxonFramework5Reader reader = new AxonFramework5Reader(flavor);
            Object original = axonFramework4Event(PAYLOAD, Map.of());
            Object token = axonFramework4.call(axonFramework4Scheduler(flavor),
                                               "schedule",
                                               trigger(),
                                               original);
            EventMessage replacement = new GenericEventMessage(new MessageType(CompatPayload.class), PAYLOAD);

            // when
            axonFramework5Scheduler(flavor).reschedule(
                    new SimpleScheduleToken(axonFramework4TokenId(token)), trigger().plusSeconds(1), replacement
            );

            // then the replacement, due after the original, fires, and the original did not
            reader.awaitEvent(replacement.identifier());
            assertThat(reader.identifiers()).doesNotContain((String) axonFramework4.call(original, "getIdentifier"));
        }
    }

    @Nested
    class ScheduledByAxonFramework5 {

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void plainPayloadsAreReadByAxonFramework4(Flavor flavor) {
            // given
            AxonFramework4Reader reader = new AxonFramework4Reader(flavor);
            AxonServerEventScheduler scheduler = axonFramework5Scheduler(flavor);

            // when a nested payload class, a String and a byte[] are scheduled
            scheduler.schedule(trigger(), PAYLOAD);
            scheduler.schedule(trigger(), AxonFramework4.TEXT_PAYLOAD);
            scheduler.schedule(trigger(), AxonFramework4.BINARY_PAYLOAD);

            // then Axon Framework 4 loads each of them, as it loads the events it scheduled itself
            assertThat(reader.awaitPayloadOfType(CompatPayload.class)).isEqualTo(PAYLOAD);
            assertThat(reader.awaitPayloadOfType(String.class)).isEqualTo(AxonFramework4.TEXT_PAYLOAD);
            assertThat(reader.awaitPayloadOfType(byte[].class)).isEqualTo(AxonFramework4.BINARY_PAYLOAD);
        }

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void plainPayloadIsReadByAxonFramework5LikeAnEventAxonFramework4Scheduled(Flavor flavor) {
            // given
            AxonFramework5Reader reader = new AxonFramework5Reader(flavor);

            // when
            axonFramework5Scheduler(flavor).schedule(trigger(), PAYLOAD);

            // then it carries the class name and no revision, as an event Axon Framework 4 scheduled
            EventMessage fired = reader.awaitEventOfType(new MessageType(CompatPayload.class.getName(), "0.0.0"));
            assertThat(fired.payloadAs(CompatPayload.class, flavor.axonFramework5Converter())).isEqualTo(PAYLOAD);
        }

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void eventMessageIsReadByAxonFramework5UnderItsPayloadClassName(Flavor flavor) {
            // given
            AxonFramework5Reader reader = new AxonFramework5Reader(flavor);
            EventMessage event = new GenericEventMessage(new MessageType("legacy.Named", "1.0.0"),
                                                         PAYLOAD,
                                                         Metadata.with("text", "value"));

            // when
            axonFramework5Scheduler(flavor).schedule(trigger(), event);

            // then the type of the message is not stored, as in Axon Framework 4
            EventMessage fired = reader.awaitEvent(event.identifier());
            assertThat(fired.type()).isEqualTo(new MessageType(CompatPayload.class.getName(), "0.0.0"));
            assertThat(fired.payloadAs(CompatPayload.class, flavor.axonFramework5Converter())).isEqualTo(PAYLOAD);
            assertThat(fired.metadata()).containsEntry("text", "value");
        }

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void axonFramework4LoadsAnEventMessageWhateverItsType(Flavor flavor) {
            // given
            AxonFramework4Reader reader = new AxonFramework4Reader(flavor);
            EventMessage event = new GenericEventMessage(new MessageType("legacy.Named", "1.0.0"),
                                                         PAYLOAD,
                                                         Metadata.with("text", "value"));

            // when
            axonFramework5Scheduler(flavor).schedule(trigger(), event);

            // then
            Object fired = reader.awaitEvent(event.identifier());
            assertThat(axonFramework4.call(fired, "getPayload")).isEqualTo(PAYLOAD);
            assertThat(((Map<?, ?>) axonFramework4.call(fired, "getMetaData")).get("text")).isEqualTo("value");
        }

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void axonFramework4CancelsTheScheduledEvent(Flavor flavor) {
            // given
            AxonFramework4Reader reader = new AxonFramework4Reader(flavor);
            AxonServerEventScheduler scheduler = axonFramework5Scheduler(flavor);
            EventMessage cancelled = new GenericEventMessage(new MessageType(CompatPayload.class), PAYLOAD);
            EventMessage marker = new GenericEventMessage(new MessageType(CompatPayload.class), PAYLOAD);
            ScheduleToken token = scheduler.schedule(trigger(), cancelled);
            scheduler.schedule(trigger().plusSeconds(1), marker);

            // when
            Object axonFramework4Token = axonFramework4.create(
                    "org.axonframework.eventhandling.scheduling.java.SimpleScheduleToken",
                    ((SimpleScheduleToken) token).getTokenId()
            );
            axonFramework4.call(axonFramework4Scheduler(flavor), "cancelSchedule", axonFramework4Token);

            // then
            reader.awaitEvent(marker.identifier());
            assertThat(reader.identifiers()).doesNotContain(cancelled.identifier());
        }
    }

    /**
     * Axon Server 2026.1.3 and later serve the event scheduler on DCB contexts, also on a context migrated from an
     * aggregate-based one.
     */
    @Nested
    class OnADcbContext {

        @Test
        void scheduledEventFiresInTheDcbContext() {
            // given
            AxonFramework5Reader reader = new AxonFramework5Reader(Flavor.JACKSON, DCB_CONTEXT);
            EventMessage event = new GenericEventMessage(new MessageType(CompatPayload.class), PAYLOAD);

            // when
            axonFramework5Scheduler(Flavor.JACKSON, DCB_CONTEXT).schedule(trigger(), event);

            // then
            EventMessage fired = reader.awaitEvent(event.identifier());
            assertThat(fired.payloadAs(CompatPayload.class, Flavor.JACKSON.axonFramework5Converter()))
                    .isEqualTo(PAYLOAD);
        }

        @Test
        void axonFramework5CancelsAnEventAxonFramework4Scheduled() {
            // given
            AxonFramework5Reader reader = new AxonFramework5Reader(Flavor.JACKSON, DCB_CONTEXT);
            Object axonFramework4Scheduler = axonFramework4Scheduler(Flavor.JACKSON, DCB_CONTEXT);
            Object cancelled = axonFramework4Event(PAYLOAD, Map.of());
            Object marker = axonFramework4Event(PAYLOAD, Map.of());
            Object token = axonFramework4.call(axonFramework4Scheduler, "schedule", trigger(), cancelled);
            axonFramework4.call(axonFramework4Scheduler, "schedule", trigger().plusSeconds(1), marker);

            // when
            axonFramework5Scheduler(Flavor.JACKSON, DCB_CONTEXT)
                    .cancelSchedule(new SimpleScheduleToken(axonFramework4TokenId(token)));

            // then
            reader.awaitEvent((String) axonFramework4.call(marker, "getIdentifier"));
            assertThat(reader.identifiers()).doesNotContain((String) axonFramework4.call(cancelled, "getIdentifier"));
        }
    }

    /**
     * Hands the events that Axon Server fired to Axon Framework 5 event handlers and Sagas, which subscribe by event
     * name. The fired event of a plain payload carries the payload's class name, so it reaches only handlers that
     * subscribe by that name.
     */
    @Nested
    class HandledByAxonFramework5 {

        private AxonConfiguration configuration;

        @BeforeEach
        void setUp() {
            configuration = MessagingConfigurer.create()
                                               .componentRegistry(registry -> registry.disableEnhancer(
                                                       AxonServerConfigurationEnhancer.class
                                               ))
                                               .build();
        }

        @AfterEach
        void tearDown() {
            configuration.shutdown();
        }

        @Test
        void eventHandlerReceivesTheEventWhenThePayloadClassIsNamedByItsClassName() {
            // given a handler of a nested payload class whose @Event name is its class name
            AxonFramework5Reader reader = new AxonFramework5Reader(Flavor.JACKSON);
            EventRecorder recorder = new EventRecorder();
            AnnotatedEventHandlingComponent<EventRecorder> handler = eventHandlingComponent(recorder);
            NamedByClassName payload = new NamedByClassName("text");

            // when
            axonFramework5Scheduler(Flavor.JACKSON).schedule(trigger(), payload);

            // then
            EventMessage fired = reader.awaitEventOfType(new MessageType(NamedByClassName.class.getName(), "0.0.0"));
            assertThat(handler.supports(fired.type().qualifiedName())).isTrue();
            handle(handler, fired);
            assertThat(recorder.received).containsExactly(payload);
        }

        @Test
        void eventHandlerMissesTheEventOfANestedPayloadClass() {
            // given a handler of a nested payload class without an @Event name
            AxonFramework5Reader reader = new AxonFramework5Reader(Flavor.JACKSON);
            AnnotatedEventHandlingComponent<EventRecorder> handler = eventHandlingComponent(new EventRecorder());

            // when
            axonFramework5Scheduler(Flavor.JACKSON).schedule(trigger(), PAYLOAD);

            // then the handler subscribes by package and simple name, not by the class name the event carries
            EventMessage fired = reader.awaitEventOfType(new MessageType(CompatPayload.class.getName(), "0.0.0"));
            assertThat(handler.supports(fired.type().qualifiedName())).isFalse();
            assertThat(handler.supports(new QualifiedName(CompatPayload.class))).isTrue();
        }

        @Test
        void sagaMissesTheEventOfANestedPayloadClass() {
            // given a Saga that starts on a nested payload class
            AxonFramework5Reader reader = new AxonFramework5Reader(Flavor.JACKSON);
            InMemorySagaStore sagaStore = new InMemorySagaStore();
            AnnotatedSagaManager<ReminderSaga> sagaManager =
                    AnnotatedSagaManager.<ReminderSaga>builder()
                                        .sagaRepository(AnnotatedSagaRepository.<ReminderSaga>builder()
                                                                               .sagaType(ReminderSaga.class)
                                                                               .sagaStore(sagaStore)
                                                                               .build())
                                        .sagaType(ReminderSaga.class)
                                        .sagaFactory(ReminderSaga::new)
                                        .build();

            // when
            axonFramework5Scheduler(Flavor.JACKSON).schedule(trigger(), PAYLOAD);

            // then the Saga subscribes by package and simple name, whatever @Event name the class has
            EventMessage fired = reader.awaitEventOfType(new MessageType(CompatPayload.class.getName(), "0.0.0"));
            assertThat(sagaManager.supports(fired.type().qualifiedName())).isFalse();
            assertThat(sagaManager.supports(new QualifiedName(CompatPayload.class))).isTrue();
            // and handing it the event regardless starts no Saga
            handle(sagaManager, fired);
            assertThat(sagaStore.findSagas(ReminderSaga.class, new AssociationValue("text", PAYLOAD.getText())))
                    .isEmpty();
        }

        private AnnotatedEventHandlingComponent<EventRecorder> eventHandlingComponent(EventRecorder recorder) {
            return new AnnotatedEventHandlingComponent<>(
                    recorder,
                    ClasspathParameterResolverFactory.forClass(EventRecorder.class),
                    ClasspathHandlerDefinition.forClass(EventRecorder.class),
                    new AnnotationMessageTypeResolver(),
                    new DelegatingEventConverter(Flavor.JACKSON.axonFramework5Converter())
            );
        }

        private void handle(EventHandlingComponent component, EventMessage event) {
            UnitOfWork unitOfWork = configuration.getComponent(UnitOfWorkFactory.class).create();
            unitOfWork.runOnInvocation(context -> component.handle(event, context));
            unitOfWork.execute().orTimeout(5, TimeUnit.SECONDS).join();
        }
    }

    /**
     * A nested payload class whose {@link Event @Event} name is its class name. The namespace defaults to the
     * package, so the name leaves the package out.
     */
    @Event(name = "AxonServerEventSchedulerIT$NamedByClassName")
    record NamedByClassName(String text) {

    }

    /**
     * Records the {@link NamedByClassName} and {@link CompatPayload} events it handles.
     */
    public static class EventRecorder {

        private final List<Object> received = new ArrayList<>();

        @EventHandler
        public void on(NamedByClassName event) {
            received.add(event);
        }

        @EventHandler
        public void on(CompatPayload event) {
            received.add(event);
        }
    }

    /**
     * A Saga that starts on a {@link CompatPayload}, as a Saga that scheduled it would end on it.
     */
    public static class ReminderSaga {

        @StartSaga
        @SagaEventHandler(associationProperty = "text")
        public void on(CompatPayload event) {
            // Starting is all this Saga does.
        }
    }

    /**
     * Reads the context's events as an Axon Framework 5 node does, through the aggregate-based Axon Server event
     * storage engine, from the head of the stream at construction.
     */
    private static class AxonFramework5Reader {

        private final MessageStream<EventMessage> stream;
        private final List<EventMessage> events = new ArrayList<>();

        private AxonFramework5Reader(Flavor flavor) {
            this(flavor, CONTEXT);
        }

        /**
         * Reads the given context through the event API of Axon Framework 4 clients, which Axon Server also serves on
         * DCB contexts.
         */
        private AxonFramework5Reader(Flavor flavor, String context) {
            Converter converter = flavor.axonFramework5Converter();
            AggregateBasedAxonServerEventStorageEngine engine = new AggregateBasedAxonServerEventStorageEngine(
                    connectionManager.getConnection(context), new DelegatingEventConverter(converter)
            );
            TrackingToken head = engine.latestToken().orTimeout(10, TimeUnit.SECONDS).join();
            this.stream = engine.stream(StreamingCondition.startingFrom(head));
        }

        private void drain() {
            Optional<MessageStream.Entry<EventMessage>> next;
            while ((next = stream.next()).isPresent()) {
                events.add(next.get().message());
            }
        }

        private List<String> identifiers() {
            drain();
            return events.stream().map(EventMessage::identifier).toList();
        }

        private EventMessage awaitEvent(String identifier) {
            return await().atMost(FIRING_TIMEOUT).until(() -> {
                drain();
                return events.stream().filter(e -> e.identifier().equals(identifier)).findFirst();
            }, Optional::isPresent).orElseThrow();
        }

        private EventMessage awaitEventOfType(MessageType type) {
            return await().atMost(FIRING_TIMEOUT).until(() -> {
                drain();
                return events.stream().filter(e -> e.type().equals(type)).findFirst();
            }, Optional::isPresent).orElseThrow();
        }
    }

    /**
     * Reads the context's events as an Axon Framework 4 node does, through Axon Framework 4's Axon Server event
     * store, from the head of the stream at construction.
     */
    private static class AxonFramework4Reader {

        private final Object stream;
        private final List<Object> events = new ArrayList<>();

        private AxonFramework4Reader(Flavor flavor) {
            Object serializer = flavor.axonFramework4Serializer(axonFramework4);
            Object configurationBuilder = axonFramework4.callStatic(
                    "org.axonframework.axonserver.connector.AxonServerConfiguration", "builder"
            );
            axonFramework4.call(configurationBuilder, "servers",
                                axonServer.getHost() + ":" + axonServer.getGrpcPort());
            axonFramework4.call(configurationBuilder, "context", CONTEXT);
            Object builder = axonFramework4.callStatic(
                    "org.axonframework.axonserver.connector.event.axon.AxonServerEventStore", "builder"
            );
            axonFramework4.call(builder, "configuration", axonFramework4.call(configurationBuilder, "build"));
            axonFramework4.call(builder, "platformConnectionManager", axonFramework4ConnectionManager);
            axonFramework4.call(builder, "eventSerializer", serializer);
            axonFramework4.call(builder, "snapshotSerializer", serializer);
            axonFramework4.call(builder, "snapshotFilter", axonFramework4.callStatic(
                    "org.axonframework.eventsourcing.snapshotting.SnapshotFilter", "allowAll"
            ));
            Object eventStore = axonFramework4.call(builder, "build");
            this.stream = axonFramework4.call(eventStore, "openStream",
                                              axonFramework4.call(eventStore, "createHeadToken"));
        }

        private void drain() {
            while ((Boolean) axonFramework4.call(stream, "hasNextAvailable", 100, TimeUnit.MILLISECONDS)) {
                events.add(axonFramework4.call(stream, "nextAvailable"));
            }
        }

        private List<String> identifiers() {
            drain();
            return events.stream().map(e -> (String) axonFramework4.call(e, "getIdentifier")).toList();
        }

        private Object awaitPayloadOfType(Class<?> type) {
            return await().atMost(FIRING_TIMEOUT).until(() -> {
                drain();
                return events.stream()
                             .map(e -> axonFramework4.call(e, "getPayload"))
                             .filter(type::isInstance)
                             .findFirst();
            }, Optional::isPresent).orElseThrow();
        }

        private Object awaitEvent(String identifier) {
            return await().atMost(FIRING_TIMEOUT).until(() -> {
                drain();
                return events.stream()
                             .filter(e -> identifier.equals(axonFramework4.call(e, "getIdentifier")))
                             .findFirst();
            }, Optional::isPresent).orElseThrow();
        }
    }
}
