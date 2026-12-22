/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.transformation.events.configuration;

import com.fasterxml.jackson.databind.JsonNode;
import io.axoniq.framework.messaging.transformation.events.EventTransformation;
import io.axoniq.framework.messaging.transformation.events.EventTransformerChain;
import io.axoniq.framework.messaging.transformation.events.TransformingEventStore;
import io.axoniq.framework.messaging.transformation.events.TransformingStreamableEventSource;
import io.axoniq.framework.messaging.transformation.events.TransformingSubscribableEventSource;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.ComponentRegistry;
import org.axonframework.common.configuration.ConfigurationEnhancer;
import org.axonframework.eventsourcing.configuration.EventSourcingConfigurer;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.SubscribableEventSource;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.AsyncInMemoryStreamableEventSource;
import org.axonframework.messaging.eventhandling.EventBus;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventstreaming.StreamableEventSource;
import org.axonframework.messaging.eventstreaming.StreamingCondition;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;
import org.mockito.Mockito;

import java.io.InputStream;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * End-to-end wiring: the {@link EventTransformationConfigurationEnhancer} is discovered via
 * the {@code java.util.ServiceLoader} mechanism and installs the transforming decorators on the
 * event store and on the registered event sources only when the application has registered an
 * {@link EventTransformerChain}.
 */
final class EventTransformationConfigurationEnhancerTest {

    private static final MessageType V1 = new MessageType("com.example.Sample", "1.0.0");
    private static final MessageType V2 = new MessageType("com.example.Sample", "2.0.0");

    private static final MessageType RENAMED = new MessageType("com.example.Renamed", "1.0.0");

    private final EventTransformerChain renamingChain =
            EventTransformerChain.builder().register(EventTransformation.rename(V1, RENAMED)).build();

    @Test
    void enhancerIsRegisteredAsAServiceLoaderProvider() throws Exception {
        URL registration = getClass().getClassLoader()
                .getResource("META-INF/services/" + ConfigurationEnhancer.class.getName());

        assertThat(registration)
                .as("META-INF/services entry must exist for the framework to auto-discover this enhancer")
                .isNotNull();
        try (InputStream stream = registration.openStream()) {
            String contents = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(contents)
                    .contains(EventTransformationConfigurationEnhancer.class.getName());
        }
    }

    @Test
    void noTransformingDecoratorWhenNoChainIsRegistered() {
        EventStore delegate = Mockito.mock(EventStore.class);

        EventStore resolved = EventSourcingConfigurer.create()
                                                     .registerEventStore(config -> delegate)
                                                     .build()
                                                     .getComponent(EventStore.class);

        // Other framework decorators (e.g., InterceptingEventStore) may still wrap; the
        // contract is that OUR decorator is NOT installed when no chain is registered.
        assertThat(resolved)
                .as("absence of a chain MUST NOT install the TransformingEventStore decorator")
                .isNotInstanceOf(TransformingEventStore.class);
    }

    @Test
    void transformingDecoratorWrapsEventStoreWhenChainIsRegistered() {
        EventStore delegate = Mockito.mock(EventStore.class);
        EventTransformation v1ToV2Transformation = EventTransformation.from(V1).to(V2)
                                                                .transform(JsonNode.class, (in, ctx) -> in.deepCopy());
        EventTransformerChain chain = EventTransformerChain.builder().register(v1ToV2Transformation).build();

        EventStore resolved = EventSourcingConfigurer.create()
                                                     .registerEventStore(config -> delegate)
                                                     .componentRegistry(cr -> cr.registerComponent(EventTransformerChain.class, c -> chain))
                                                     .build()
                                                     .getComponent(EventStore.class);

        assertThat(resolved)
                .as("registering a chain MUST cause the framework to install the transforming decorator")
                .isInstanceOf(TransformingEventStore.class);
    }

    @Nested
    class StreamableSources {

        @Test
        void transformsEventsOfASourceRegisteredAsStreamableEventSource() {
            // given
            AsyncInMemoryStreamableEventSource source = new AsyncInMemoryStreamableEventSource();
            source.publishMessage(new GenericEventMessage(V1, "payload"));
            AxonConfiguration config = configure(
                    cr -> cr.registerComponent(StreamableEventSource.class, "external", c -> source)
                            .registerComponent(EventTransformerChain.class, c -> renamingChain)
            );

            // when
            StreamableEventSource resolved = config.getComponent(StreamableEventSource.class, "external");
            MessageStream<EventMessage> stream = resolved.open(StreamingCondition.startingFrom(null), null);

            // then
            assertThat(resolved).isInstanceOf(TransformingStreamableEventSource.class);
            AtomicReference<EventMessage> read = new AtomicReference<>();
            await().until(() -> {
                stream.next().map(MessageStream.Entry::message).ifPresent(read::set);
                return read.get() != null;
            });
            assertThat(read.get().type()).isEqualTo(RENAMED);
            stream.close();
        }

        @Test
        void leavesTheSourceUndecoratedWhenNoChainIsRegistered() {
            // given
            AsyncInMemoryStreamableEventSource source = new AsyncInMemoryStreamableEventSource();

            // when
            AxonConfiguration config = configure(
                    cr -> cr.registerComponent(StreamableEventSource.class, "external", c -> source)
            );

            // then
            assertThat(config.getComponent(StreamableEventSource.class, "external")).isSameAs(source);
        }

        @Test
        void leavesASourceRegisteredAsASubtypeUndecorated() {
            // given
            AsyncInMemoryStreamableEventSource source = new AsyncInMemoryStreamableEventSource();

            // when
            AxonConfiguration config = configure(
                    cr -> cr.registerComponent(AsyncInMemoryStreamableEventSource.class, "external", c -> source)
                            .registerComponent(EventTransformerChain.class, c -> renamingChain)
            );

            // then - the decorator is not assignable to the registered type, so it must not apply
            assertThat(config.getComponent(AsyncInMemoryStreamableEventSource.class, "external")).isSameAs(source);
        }

        @Test
        void doesNotTransformTheEventStoreTwiceWhenItIsAlsoRegisteredAsStreamableEventSource() {
            // given / when
            AxonConfiguration config =
                    EventSourcingConfigurer.create()
                                           .registerEventStorageEngine(c -> new InMemoryEventStorageEngine())
                                           .componentRegistry(cr -> cr.registerComponent(
                                                   StreamableEventSource.class, "store",
                                                   c -> c.getComponent(EventStore.class)
                                           ).registerComponent(EventTransformerChain.class, c -> renamingChain))
                                           .build();

            // then
            EventStore eventStore = config.getComponent(EventStore.class);
            assertThat(eventStore).isInstanceOf(TransformingEventStore.class);
            assertThat(config.getComponent(StreamableEventSource.class, "store")).isSameAs(eventStore);
        }
    }

    @Nested
    class SubscribableSources {

        private final AtomicReference<BiFunction<List<? extends EventMessage>, @Nullable ProcessingContext,
                CompletableFuture<?>>> subscriber = new AtomicReference<>();
        private final SubscribableEventSource source = consumer -> {
            subscriber.set(consumer);
            return () -> true;
        };

        @Test
        void transformsEventsOfASourceRegisteredAsSubscribableEventSource() {
            // given
            AxonConfiguration config = configure(
                    cr -> cr.registerComponent(SubscribableEventSource.class, "external", c -> source)
                            .registerComponent(EventTransformerChain.class, c -> renamingChain)
            );
            SubscribableEventSource resolved = config.getComponent(SubscribableEventSource.class, "external");
            List<EventMessage> received = new ArrayList<>();
            resolved.subscribe((events, context) -> {
                received.addAll(events);
                return CompletableFuture.completedFuture(null);
            });

            // when
            subscriber.get().apply(List.of(new GenericEventMessage(V1, "payload")), null)
                      .orTimeout(5, TimeUnit.SECONDS)
                      .join();

            // then
            assertThat(resolved).isInstanceOf(TransformingSubscribableEventSource.class);
            assertThat(received).extracting(EventMessage::type).containsExactly(RENAMED);
        }

        @Test
        void leavesTheSourceUndecoratedWhenNoChainIsRegistered() {
            // when
            AxonConfiguration config = configure(
                    cr -> cr.registerComponent(SubscribableEventSource.class, "external", c -> source)
            );

            // then
            assertThat(config.getComponent(SubscribableEventSource.class, "external")).isSameAs(source);
        }

        @Test
        void leavesTheEventBusUndecorated() {
            // when
            AxonConfiguration config = configure(
                    cr -> cr.registerComponent(EventTransformerChain.class, c -> renamingChain)
            );

            // then
            Optional<EventBus> eventBus = config.getOptionalComponent(EventBus.class);
            assertThat(eventBus).isPresent();
            assertThat(eventBus.get()).isNotInstanceOf(TransformingSubscribableEventSource.class);
        }
    }

    private static AxonConfiguration configure(Consumer<ComponentRegistry> registrations) {
        return MessagingConfigurer.create()
                                  .componentRegistry(registrations)
                                  .build();
    }
}
