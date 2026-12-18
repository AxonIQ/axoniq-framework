/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.examples.kafka.shipping;

import org.axonframework.messaging.eventhandling.annotation.Event;

/**
 * An event on the inside: the shipping service records it, and its shape evolves with the service.
 *
 * @param orderId            the order that shipped
 * @param parcelId           the parcel the order shipped in
 * @param destinationCountry the country the parcel is sent to
 * @param international      whether the parcel crosses a border
 */
@Event(namespace = "shipping", name = "OrderShipped", version = "3.2")
public record OrderShipped(String orderId, String parcelId, String destinationCountry, boolean international) {

}
