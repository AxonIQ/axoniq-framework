/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package connector.kafka;

import connector.kafka.ParcelEvents.OrderShipped;
import connector.kafka.ParcelEvents.ParcelDispatched;
import io.axoniq.framework.kafka.publishing.KafkaEventAppender;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.annotation.InjectComponent;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;

/**
 * Publishes an event with metadata, which a sink's record key resolver can use as the record key.
 */
public class KeyedParcelPublisher {

    @EventHandler
    public void on(OrderShipped event,
                   @InjectComponent(name = "outbound") EventSink outbound,
                   ProcessingContext context) {
        // tag::metadata[]
        KafkaEventAppender.forContext(context, outbound)
                          .append(new ParcelDispatched(event.parcelId(), event.destinationCountry()),
                                  Metadata.with("parcelId", event.parcelId()));
        // end::metadata[]
    }
}
