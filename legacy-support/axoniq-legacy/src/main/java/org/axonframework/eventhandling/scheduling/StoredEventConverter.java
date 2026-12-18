/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling;

import org.axonframework.common.annotation.Internal;
import org.axonframework.conversion.Converter;
import org.axonframework.messaging.conversion.StoredMessageConverter;
import org.jspecify.annotations.Nullable;

/**
 * Converts the payload and metadata of a scheduled event to and from the form in which the persistent
 * {@link EventScheduler event schedulers} store it, the form of Axon Framework 4.13.
 * <p>
 * A stored payload whose class cannot be loaded fails the conversion with a {@link SchedulingException}, so that the
 * scheduling library retries firing the event, rather than publishing an event no handler knows.
 * <p>
 * This class is internal: it only shares the stored layout between the db-scheduler, JobRunr, Quartz and Axon Server
 * event schedulers, which create it from their configured {@link Converter}. The Axon Server event scheduler only
 * writes with it, as Axon Server fires the events itself.
 *
 * @author Jakob Hatzl
 * @since 5.5.0
 */
@Internal
public final class StoredEventConverter extends StoredMessageConverter {

    /**
     * Creates a {@code StoredEventConverter} converting with the given {@code converter}.
     *
     * @param converter the converter matching the stored form of the scheduled events
     */
    public StoredEventConverter(Converter converter) {
        super(converter);
    }

    /**
     * {@inheritDoc}
     * <p>
     * Throws a {@link SchedulingException}, as an event of an unknown payload type cannot be published.
     */
    @Override
    protected Object unknownPayload(String typeName, @Nullable String revision, @Nullable Object data) {
        throw new SchedulingException(
                "The payload type [" + typeName + "] of the scheduled event cannot be loaded, so the event cannot be "
                        + "published"
        );
    }

    @Override
    protected RuntimeException exception(String message, @Nullable Throwable cause) {
        return cause == null ? new SchedulingException(message) : new SchedulingException(message, cause);
    }
}
