/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.examples.kafka;

import org.axonframework.messaging.eventhandling.annotation.Event;

/**
 * An event on the outside: the contract the shipping service publishes to other systems through Kafka.
 *
 * @param parcelId           the parcel that was dispatched
 * @param destinationCountry the country the parcel is sent to
 */
@Event(namespace = "parcels", name = "ParcelDispatched", version = "1.0")
public record ParcelDispatched(String parcelId, String destinationCountry) {

}
