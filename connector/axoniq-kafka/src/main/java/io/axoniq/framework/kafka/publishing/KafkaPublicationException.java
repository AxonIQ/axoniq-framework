/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.publishing;

import org.axonframework.common.AxonTransientException;

/**
 * Raised when a {@link KafkaEventSink} fails to publish events to Kafka, for example because a broker is not
 * reachable. Publishing again may succeed, so this exception is transient.
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
public class KafkaPublicationException extends AxonTransientException {

    /**
     * Constructs an exception with the given {@code message} and {@code cause}.
     *
     * @param message the message describing the failed publication
     * @param cause   the failure reported by Kafka
     */
    public KafkaPublicationException(String message, Throwable cause) {
        super(message, cause);
    }
}
