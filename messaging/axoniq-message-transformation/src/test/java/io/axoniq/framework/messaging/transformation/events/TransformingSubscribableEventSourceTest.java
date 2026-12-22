/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.transformation.events;

import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.SubscribableEventSource;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiFunction;

import static io.axoniq.framework.messaging.transformation.events.EventStreamTestUtils.*;
import static org.assertj.core.api.Assertions.*;

class TransformingSubscribableEventSourceTest {

    private static final MessageType PARCEL_V1 = new MessageType("com.example.ParcelDispatched", "1.0.0");
    private static final MessageType PARCEL_SENT = new MessageType("com.example.ParcelSent", "1.0.0");
    private static final MessageType HEARTBEAT = new MessageType("com.example.Heartbeat", "1.0.0");

    private final EventTransformerChain chain = EventTransformerChain.builder()
                                                                     .register(EventTransformation.rename(PARCEL_V1,
                                                                                                          PARCEL_SENT))
                                                                     .register(EventTransformation.drop(HEARTBEAT))
                                                                     .build();

    private final AtomicReference<BiFunction<List<? extends EventMessage>, @Nullable ProcessingContext,
            CompletableFuture<?>>> subscriber = new AtomicReference<>();
    private final SubscribableEventSource delegate = consumer -> {
        subscriber.set(consumer);
        return () -> true;
    };
    private final TransformingSubscribableEventSource testSubject = new TransformingSubscribableEventSource(
            delegate, chain, neverInvokedConverter(), neverInvokedMessageTypeResolver()
    );

    @Test
    void transformsEveryBatchBeforeTheSubscriberReceivesIt() {
        // given
        List<EventMessage> received = new ArrayList<>();
        testSubject.subscribe((events, context) -> {
            received.addAll(events);
            return CompletableFuture.completedFuture(null);
        });

        // when
        subscriber.get().apply(List.of(eventOf(PARCEL_V1, "p-1"), eventOf(HEARTBEAT, "beat")), null)
                  .orTimeout(5, TimeUnit.SECONDS)
                  .join();

        // then
        assertThat(received).extracting(EventMessage::type).containsExactly(PARCEL_SENT);
    }

    @Test
    void doesNotCallTheSubscriberWhenEveryEventIsDropped() {
        // given
        List<List<? extends EventMessage>> batches = new ArrayList<>();
        testSubject.subscribe((events, context) -> {
            batches.add(events);
            return CompletableFuture.completedFuture(null);
        });

        // when
        CompletableFuture<?> result = subscriber.get().apply(List.of(eventOf(HEARTBEAT, "beat")), null);

        // then
        assertThat(result).isCompleted();
        assertThat(batches).isEmpty();
    }

    @Test
    void subscribingTheSameSubscriberAgainPassesTheSameSubscriberToTheDelegate() {
        // given
        BiFunction<List<? extends EventMessage>, @Nullable ProcessingContext, CompletableFuture<?>> consumer =
                (events, context) -> CompletableFuture.completedFuture(null);
        testSubject.subscribe(consumer);
        var first = subscriber.get();

        // when
        testSubject.subscribe(consumer);

        // then - a source that accepts one subscriber only recognizes the repeated subscription
        assertThat(subscriber.get()).isSameAs(first);
    }
}
