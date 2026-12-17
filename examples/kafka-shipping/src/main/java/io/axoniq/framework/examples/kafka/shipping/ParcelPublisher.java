/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.examples.kafka.shipping;

import io.axoniq.framework.examples.kafka.ParcelDispatched;
import io.axoniq.framework.kafka.publishing.KafkaEventAppender;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.annotation.InjectComponent;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.springframework.stereotype.Component;

/**
 * Publishes a {@link ParcelDispatched} event to Kafka for every international shipment.
 * <p>
 * The internal {@link OrderShipped} event never leaves the service. This handler decides which shipments are relevant
 * to other systems, and what they get to see. It publishes through the Kafka sink named {@code parcels}, injected with
 * {@link InjectComponent @InjectComponent}, and appends with a {@link KafkaEventAppender} to make it explicit that the
 * event leaves the service.
 */
@Component
public class ParcelPublisher {

    @EventHandler
    public void on(OrderShipped event,
                   @InjectComponent(name = "parcels") EventSink kafka,
                   ProcessingContext context) {
        if (!event.international()) {
            return;
        }
        // The application's MessageTypeResolver honors the @Event annotation, so the published type is
        // parcels.ParcelDispatched, version 1.0.
        KafkaEventAppender.forContext(context, kafka)
                          .append(new ParcelDispatched(event.parcelId(), event.destinationCountry()),
                                  Metadata.with("parcelId", event.parcelId()));
    }
}
