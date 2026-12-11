/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling;

import org.axonframework.common.FutureUtils;
import org.axonframework.common.annotation.Internal;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Objects;

/**
 * Publishes a scheduled event that a persistent {@link EventScheduler} fires.
 * <p>
 * The stored form of a scheduled event holds its payload and metadata, but no message type. The published event is
 * therefore a new {@link EventMessage}, with a new identifier and the firing time as timestamp, whose type the
 * configured {@link MessageTypeResolver} resolves from the payload. It is published on the configured
 * {@link EventSink} in a unit of work from the configured {@link UnitOfWorkFactory}. A failure is rethrown, so that the
 * scheduling library retries firing the event.
 * <p>
 * This class is internal: it only shares the firing of an event between the db-scheduler, JobRunr and Quartz event
 * schedulers, which create it from their builder's settings.
 *
 * @author Jakob Hatzl
 * @since 5.5.0
 */
@Internal
public final class ScheduledEventPublisher {

    private final EventSink eventSink;
    private final UnitOfWorkFactory unitOfWorkFactory;
    private final MessageTypeResolver messageTypeResolver;

    /**
     * Creates a {@code ScheduledEventPublisher} publishing on the given {@code eventSink}.
     *
     * @param eventSink           the sink to publish fired events on
     * @param unitOfWorkFactory   the factory of the unit of work a fired event is published in
     * @param messageTypeResolver the resolver of the type of a fired event, from its payload
     */
    public ScheduledEventPublisher(EventSink eventSink,
                                   UnitOfWorkFactory unitOfWorkFactory,
                                   MessageTypeResolver messageTypeResolver) {
        this.eventSink = Objects.requireNonNull(eventSink, "The EventSink may not be null.");
        this.unitOfWorkFactory = Objects.requireNonNull(unitOfWorkFactory, "The UnitOfWorkFactory may not be null.");
        this.messageTypeResolver =
                Objects.requireNonNull(messageTypeResolver, "The MessageTypeResolver may not be null.");
    }

    /**
     * Publishes a new event with the given {@code payload} and {@code metadata}, and waits until it is published.
     *
     * @param payload  the payload of the scheduled event, {@code null} if none was stored
     * @param metadata the metadata of the scheduled event
     * @return the published event
     * @throws SchedulingException if there is no payload or its type cannot be resolved, and any exception publishing
     *                             the event fails with
     */
    public EventMessage publish(@Nullable Object payload, Metadata metadata) {
        if (payload == null) {
            throw new SchedulingException("The scheduled event has no payload, so its type cannot be resolved");
        }
        EventMessage event;
        try {
            event = new GenericEventMessage(messageTypeResolver.resolveOrThrow(payload), payload, metadata);
        } catch (RuntimeException e) {
            throw new SchedulingException(
                    "The type of the scheduled event with payload [" + payload.getClass().getName()
                            + "] cannot be resolved",
                    e
            );
        }
        FutureUtils.joinAndUnwrap(
                unitOfWorkFactory.create().executeWithResult(context -> eventSink.publish(context, List.of(event)))
        );
        return event;
    }
}
