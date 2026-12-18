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
// tag::publisher[]
import io.axoniq.framework.kafka.publishing.KafkaEventAppender;
import org.axonframework.messaging.core.annotation.InjectComponent;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;

public class ParcelPublisher {

    @EventHandler
    public void on(OrderShipped event,
                   @InjectComponent(name = "outbound") EventSink outbound, // the Kafka sink named "outbound"
                   ProcessingContext context) {
        if (!event.international()) {
            // Not every event on the inside is relevant on the outside.
            return;
        }
        // The type is resolved by the application's MessageTypeResolver, honoring @Event: parcels.ParcelDispatched 1.0
        KafkaEventAppender.forContext(context, outbound)
                          .append(new ParcelDispatched(event.parcelId(), event.destinationCountry()));
    }
}
// end::publisher[]
