/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package connector.kafka;

import org.axonframework.messaging.eventhandling.annotation.Event;

/**
 * The events of the Kafka samples.
 */
public final class ParcelEvents {

    private ParcelEvents() {
    }

    // tag::events[]
    // An event on the inside: the shipping service sources its state from it.
    @Event(namespace = "shipping", name = "OrderShipped", version = "3.2")
    public record OrderShipped(String orderId, String parcelId, String destinationCountry, boolean international) {

    }

    // An event on the outside: the published contract with other systems.
    @Event(namespace = "parcels", name = "ParcelDispatched", version = "1.0")
    public record ParcelDispatched(String parcelId, String destinationCountry) {

    }
    // end::events[]
}
