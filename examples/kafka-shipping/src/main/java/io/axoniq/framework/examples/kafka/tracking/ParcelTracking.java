/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.examples.kafka.tracking;

import io.axoniq.framework.examples.kafka.ParcelDispatched;
import io.axoniq.framework.kafka.streaming.KafkaPartitionSequencing;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Tracks dispatched parcels, reading {@link ParcelDispatched} events from Kafka.
 * <p>
 * The processor of this package reads the {@code parcel-stream} source, see {@code application.properties}. Events of
 * the same Kafka partition are handled in order, and partitions are handled concurrently.
 */
@Component
public class ParcelTracking {

    private final Map<String, String> destinations = new ConcurrentHashMap<>();

    @KafkaPartitionSequencing
    @EventHandler
    public void on(ParcelDispatched event) {
        destinations.put(event.parcelId(), event.destinationCountry());
    }

    /**
     * Returns the destination of the parcel with the given {@code parcelId}, once it is dispatched.
     *
     * @param parcelId the parcel to look up
     * @return the destination country, or an empty {@link Optional} when the parcel is not dispatched
     */
    public Optional<String> destinationOf(String parcelId) {
        return Optional.ofNullable(destinations.get(parcelId));
    }
}
