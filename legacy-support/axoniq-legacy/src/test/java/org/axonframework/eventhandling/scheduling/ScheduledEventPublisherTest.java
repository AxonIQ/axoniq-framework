/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling;

import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.annotation.AnnotationMessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Test class validating the {@link ScheduledEventPublisher}.
 *
 * @author Jakob Hatzl
 */
class ScheduledEventPublisherTest {

    private final List<Published> published = new CopyOnWriteArrayList<>();
    private SimpleEventBus eventBus;
    private ScheduledEventPublisher testSubject;

    @BeforeEach
    void setUp() {
        eventBus = new SimpleEventBus();
        eventBus.subscribe((events, context) -> {
            events.forEach(event -> published.add(new Published(event, context)));
            return CompletableFuture.completedFuture(null);
        });
        testSubject = new ScheduledEventPublisher(eventBus,
                                                  UnitOfWorkTestUtils.SIMPLE_FACTORY,
                                                  new AnnotationMessageTypeResolver());
    }

    @Test
    void publishesANewEventWithTheTypeResolvedFromThePayloadInAUnitOfWork() {
        // when
        EventMessage result = testSubject.publish("payload", Metadata.from(Map.of("key", "value")));

        // then
        assertThat(published).singleElement().satisfies(publication -> {
            assertThat(publication.event()).isSameAs(result);
            assertThat(publication.context()).isNotNull();
        });
        assertThat(result.payload()).isEqualTo("payload");
        assertThat(result.type()).isEqualTo(new MessageType(String.class));
        assertThat(result.metadata()).containsExactlyEntriesOf(Map.of("key", "value"));
    }

    @Test
    void rejectsAnEventWithoutPayload() {
        // when / then
        assertThatThrownBy(() -> testSubject.publish(null, Metadata.emptyInstance()))
                .isInstanceOf(SchedulingException.class);
        assertThat(published).isEmpty();
    }

    @Test
    void rethrowsAFailureToResolveTheType() {
        // given
        ScheduledEventPublisher publisher = new ScheduledEventPublisher(
                eventBus, UnitOfWorkTestUtils.SIMPLE_FACTORY, payloadType -> Optional.empty()
        );

        // when / then
        assertThatThrownBy(() -> publisher.publish("payload", Metadata.emptyInstance()))
                .isInstanceOf(SchedulingException.class);
        assertThat(published).isEmpty();
    }

    @Test
    void rethrowsAFailureToPublish() {
        // given
        IllegalStateException failure = new IllegalStateException("publishing failed");
        SimpleEventBus failingBus = new SimpleEventBus();
        failingBus.subscribe((events, context) -> CompletableFuture.failedFuture(failure));
        ScheduledEventPublisher publisher = new ScheduledEventPublisher(
                failingBus, UnitOfWorkTestUtils.SIMPLE_FACTORY, new AnnotationMessageTypeResolver()
        );

        // when / then
        assertThatThrownBy(() -> publisher.publish("payload", Metadata.emptyInstance())).isSameAs(failure);
    }

    private record Published(EventMessage event, @Nullable ProcessingContext context) {

    }
}
