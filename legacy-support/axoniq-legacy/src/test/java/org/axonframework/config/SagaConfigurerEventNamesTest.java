/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.config;

import io.axoniq.framework.axonserver.connector.configuration.AxonServerConfigurationEnhancer;
import org.axonframework.common.FutureUtils;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.deadline.annotation.DeadlineHandler;
import org.axonframework.messaging.core.ClassBasedMessageTypeResolver;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.NamespaceMessageTypeResolver;
import org.axonframework.messaging.core.annotation.AnnotationMessageTypeResolver;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.annotation.Event;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.axonframework.modelling.saga.AssociationValue;
import org.axonframework.modelling.saga.MetadataAssociationResolver;
import org.axonframework.modelling.saga.SagaEventHandler;
import org.axonframework.modelling.saga.StartSaga;
import org.axonframework.modelling.saga.repository.SagaStore;
import org.axonframework.modelling.saga.repository.inmemory.InMemorySagaStore;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test class validating under which event names a Saga built by the {@link SagaConfigurer} receives an event. Unless
 * stated otherwise, the payloads are serialized, as in an event read from an event store.
 *
 * @author Mateusz Nowak
 */
class SagaConfigurerEventNamesTest {

    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final MessageTypeResolver DEFAULT_RESOLVER = new AnnotationMessageTypeResolver();
    private static final MessageTypeResolver CUSTOM_RESOLVER =
            payloadType -> Optional.of(new MessageType("custom", payloadType.getSimpleName(), "1.0.0"));

    private final InMemorySagaStore sagaStore = new InMemorySagaStore();
    private @Nullable AxonConfiguration configuration;

    static Stream<Object> payloads() {
        return Stream.of(new TopLevelEvent("order-1"),
                         new NamedTopLevelEvent("order-1"),
                         new NestedEvent("order-1"),
                         new NamedNestedEvent("order-1"));
    }

    @AfterEach
    void tearDown() {
        if (configuration != null) {
            configuration.shutdown();
        }
    }

    @Nested
    class NameOfTheConfiguredMessageTypeResolver {

        @ParameterizedTest
        @MethodSource("org.axonframework.config.SagaConfigurerEventNamesTest#payloads")
        void startsTheSagaWithTheDefaultResolver(Object payload) {
            // given
            start(OrderSaga.class, null);

            // when
            handle(DEFAULT_RESOLVER.resolveOrThrow(payload), payload);

            // then
            assertThat(sagaStore.findSagas(OrderSaga.class, new AssociationValue("orderId", "order-1"))).hasSize(1);
        }

        @ParameterizedTest
        @MethodSource("org.axonframework.config.SagaConfigurerEventNamesTest#payloads")
        void startsTheSagaWithACustomResolver(Object payload) {
            // given
            start(OrderSaga.class, CUSTOM_RESOLVER);

            // when
            handle(CUSTOM_RESOLVER.resolveOrThrow(payload), payload);

            // then
            assertThat(sagaStore.findSagas(OrderSaga.class, new AssociationValue("orderId", "order-1"))).hasSize(1);
        }
    }

    @Nested
    class JavaClassName {

        @ParameterizedTest
        @MethodSource("org.axonframework.config.SagaConfigurerEventNamesTest#payloads")
        void startsTheSagaWithTheDefaultResolver(Object payload) {
            // given
            start(OrderSaga.class, null);

            // when
            handle(new MessageType(payload.getClass().getName(), "0.0.0"), payload);

            // then
            assertThat(sagaStore.findSagas(OrderSaga.class, new AssociationValue("orderId", "order-1"))).hasSize(1);
        }

        @ParameterizedTest
        @MethodSource("org.axonframework.config.SagaConfigurerEventNamesTest#payloads")
        void startsTheSagaWithACustomResolver(Object payload) {
            // given
            start(OrderSaga.class, CUSTOM_RESOLVER);

            // when
            handle(new MessageType(payload.getClass().getName(), "0.0.0"), payload);

            // then
            assertThat(sagaStore.findSagas(OrderSaga.class, new AssociationValue("orderId", "order-1"))).hasSize(1);
        }
    }

    @Nested
    class PackageAndSimpleName {

        private static final MessageTypeResolver CLASS_BASED = new ClassBasedMessageTypeResolver();

        @ParameterizedTest
        @MethodSource("org.axonframework.config.SagaConfigurerEventNamesTest#payloads")
        void startsTheSagaWithTheDefaultResolver(Object payload) {
            // given
            start(OrderSaga.class, null);

            // when
            handle(CLASS_BASED.resolveOrThrow(payload), payload);

            // then
            assertThat(sagaStore.findSagas(OrderSaga.class, new AssociationValue("orderId", "order-1"))).hasSize(1);
        }

        @ParameterizedTest
        @MethodSource("org.axonframework.config.SagaConfigurerEventNamesTest#payloads")
        void startsTheSagaWithACustomResolver(Object payload) {
            // given
            start(OrderSaga.class, CUSTOM_RESOLVER);

            // when
            handle(CLASS_BASED.resolveOrThrow(payload), payload);

            // then
            assertThat(sagaStore.findSagas(OrderSaga.class, new AssociationValue("orderId", "order-1"))).hasSize(1);
        }

        @ParameterizedTest
        @MethodSource("org.axonframework.config.SagaConfigurerEventNamesTest#payloads")
        void startsTheSagaWithAResolverThatDoesNotKnowThePayloadClass(Object payload) {
            // given
            start(OrderSaga.class, NamespaceMessageTypeResolver.namespace("custom").noFallback());

            // when
            handle(CLASS_BASED.resolveOrThrow(payload), payload);

            // then
            assertThat(sagaStore.findSagas(OrderSaga.class, new AssociationValue("orderId", "order-1"))).hasSize(1);
        }

        @Test
        void selectsTheHandlerOfThatClassWhenAnotherHandledClassIsResolvedToTheSameName() {
            // given two payload classes that each carry the name of the other one
            start(SwappedNamesSaga.class, null);

            // when
            handle(CLASS_BASED.resolveOrThrow(First.class), new First("1"));
            handle(CLASS_BASED.resolveOrThrow(Second.class), new Second("2"));

            // then
            assertThat(sagaStore.findSagas(SwappedNamesSaga.class, new AssociationValue("firstId", "1"))).hasSize(1);
            assertThat(sagaStore.findSagas(SwappedNamesSaga.class, new AssociationValue("secondId", "2"))).hasSize(1);
        }
    }

    @Nested
    class DeserializedPayload {

        @Test
        void reachesTheHandlerOfItsOwnClassWhenTwoHandledClassesShareAName() {
            // given
            start(SharedNameSaga.class, null);

            // when
            publish(DEFAULT_RESOLVER.resolveOrThrow(RegisteredV1.class), new RegisteredV1("1"));
            publish(DEFAULT_RESOLVER.resolveOrThrow(RegisteredV2.class), new RegisteredV2("2"));

            // then
            assertThat(sagaStore.findSagas(SharedNameSaga.class, new AssociationValue("firstId", "1"))).hasSize(1);
            assertThat(sagaStore.findSagas(SharedNameSaga.class, new AssociationValue("secondId", "2"))).hasSize(1);
        }
    }

    @Nested
    class SerializedPayload {

        @Test
        void convertsToTheFirstHandledClassWhenTwoHandledClassesShareAName() {
            // given
            start(SharedNameSaga.class, null);

            // when
            handle(DEFAULT_RESOLVER.resolveOrThrow(RegisteredV2.class), new RegisteredV2("2"));

            // then the version is ignored: the first class sharing the name receives the event, so the value of
            // the second class is not found under either of its association properties
            assertThat(sagaStore.size()).isEqualTo(1);
            assertThat(sagaStore.findSagas(SharedNameSaga.class, new AssociationValue("firstId", "2"))).isEmpty();
            assertThat(sagaStore.findSagas(SharedNameSaga.class, new AssociationValue("secondId", "2"))).isEmpty();
        }
    }

    @Test
    void doesNotResolveTheNameOfADeadlinePayload() {
        // given
        List<Class<?>> resolved = new CopyOnWriteArrayList<>();

        // when
        start(DeadlineSaga.class, payloadType -> {
            resolved.add(payloadType);
            return DEFAULT_RESOLVER.resolve(payloadType);
        });

        // then
        assertThat(resolved).contains(TopLevelEvent.class).doesNotContain(ReminderDeadline.class);
    }

    @Test
    void convertsASerializedPayloadWhenTheSagaAlsoHandlesAnyPayload() {
        // given
        start(CatchAllSaga.class, null);

        // when
        handle(DEFAULT_RESOLVER.resolveOrThrow(TopLevelEvent.class), new TopLevelEvent("order-1"));

        // then
        assertThat(sagaStore.findSagas(CatchAllSaga.class, new AssociationValue("orderId", "order-1"))).hasSize(1);
    }

    private void start(Class<?> sagaType, @Nullable MessageTypeResolver resolver) {
        MessagingConfigurer configurer =
                MessagingConfigurer.create()
                                   .componentRegistry(registry -> {
                                       registry.disableEnhancer(AxonServerConfigurationEnhancer.class);
                                       registry.registerComponent(SagaStore.class, c -> sagaStore);
                                       if (resolver != null) {
                                           registry.registerComponent(MessageTypeResolver.class, c -> resolver);
                                       }
                                   })
                                   .eventProcessing(processing -> processing.subscribing(
                                           subscribing -> subscribing.defaultProcessor(
                                                   "sagas",
                                                   components -> components.declarative(
                                                           "Saga", SagaConfigurer.forType(sagaType)
                                                   )
                                           )
                                   ));
        configuration = configurer.start();
    }

    private void handle(MessageType type, Object payload) {
        publish(type, configuration.getComponent(EventConverter.class).convert(payload, byte[].class));
    }

    private void publish(MessageType type, Object payload) {
        FutureUtils.joinAndUnwrap(
                configuration.getComponent(EventSink.class)
                             .publish(null, List.of(new GenericEventMessage(type, payload))),
                TIMEOUT
        );
    }

    record NestedEvent(String orderId) {

    }

    @Event(namespace = "billing", name = "NestedPaymentDue")
    record NamedNestedEvent(String orderId) {

    }

    @Event(name = "Second")
    record First(String firstId) {

    }

    @Event(name = "First")
    record Second(String secondId) {

    }

    @Event(name = "Registered", version = "1.0.0")
    record RegisteredV1(String firstId) {

    }

    @Event(name = "Registered", version = "2.0.0")
    record RegisteredV2(String secondId) {

    }

    record ReminderDeadline(String orderId) {

    }

    @SuppressWarnings({"unused", "removal"})
    public static class OrderSaga {

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(TopLevelEvent event) {
            // Starting the Saga is the behavior under test.
        }

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(NamedTopLevelEvent event) {
            // Starting the Saga is the behavior under test.
        }

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(NestedEvent event) {
            // Starting the Saga is the behavior under test.
        }

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(NamedNestedEvent event) {
            // Starting the Saga is the behavior under test.
        }
    }

    @SuppressWarnings({"unused", "removal"})
    public static class SharedNameSaga {

        @StartSaga
        @SagaEventHandler(associationProperty = "firstId")
        public void on(RegisteredV1 event) {
            // Starting the Saga is the behavior under test.
        }

        @StartSaga
        @SagaEventHandler(associationProperty = "secondId")
        public void on(RegisteredV2 event) {
            // Starting the Saga is the behavior under test.
        }
    }

    @SuppressWarnings({"unused", "removal"})
    public static class CatchAllSaga {

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(TopLevelEvent event) {
            // Starting the Saga is the behavior under test.
        }

        @SagaEventHandler(associationProperty = "orderId", associationResolver = MetadataAssociationResolver.class)
        public void on(Object event) {
            // Accepts any payload, serialized ones included.
        }
    }

    @SuppressWarnings({"unused", "removal"})
    public static class DeadlineSaga {

        @StartSaga
        @SagaEventHandler(associationProperty = "orderId")
        public void on(TopLevelEvent event) {
            // Only the names of the handled payload classes matter here.
        }

        @DeadlineHandler
        public void on(ReminderDeadline deadline) {
            // Only the names of the handled payload classes matter here.
        }
    }

    @SuppressWarnings({"unused", "removal"})
    public static class SwappedNamesSaga {

        @StartSaga
        @SagaEventHandler(associationProperty = "firstId")
        public void on(First event) {
            // Starting the Saga is the behavior under test.
        }

        @StartSaga
        @SagaEventHandler(associationProperty = "secondId")
        public void on(Second event) {
            // Starting the Saga is the behavior under test.
        }
    }
}

record TopLevelEvent(String orderId) {

}

@Event(namespace = "billing", name = "PaymentDue")
record NamedTopLevelEvent(String orderId) {

}
