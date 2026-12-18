/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.transformation.events;

import io.axoniq.framework.messaging.transformation.DeclaredInputType;
import io.axoniq.framework.messaging.transformation.TransformationContext;
import org.axonframework.messaging.eventhandling.EventMessage;

/**
 * Utilities shared by the {@link EventTransformation} implementations, so behavior that is common to several of them is
 * defined, and fails, identically wherever it is used.
 *
 * @author Laura Devriendt
 * @author Steven van Beelen
 * @since 5.5.0
 */
final class EventTransformationUtils {

    private EventTransformationUtils() {
    }

    /**
     * Returns the message's payload typed as {@code T}, converting it via the
     * {@link TransformationContext#converter() message converter} when the stored payload is not already an instance of
     * the input type's raw class.
     *
     * @param <T>       the declared input payload type
     * @param inputType the declared input type
     * @param message   the message whose payload to resolve
     * @param context   the per-message {@link TransformationContext}, supplying the converter
     * @return the payload typed as {@code T}
     * @throws IllegalStateException if the converter resolves the stored payload to {@code null}
     */
    static <T> T resolvePayload(DeclaredInputType<T> inputType, EventMessage message, TransformationContext context) {
        return inputType.resolve(
                message.payload(),
                type -> context.converter().convertPayload(message, type),
                () -> """
                        MessageConverter resolved the stored payload to null for declared input type %s. \
                        Input event: %s. \
                        The stored payload is missing or malformed.""".formatted(
                        inputType.type().getTypeName(),
                        EventDescriptions.describe(message, context.entryContext()))
        );
    }
}
