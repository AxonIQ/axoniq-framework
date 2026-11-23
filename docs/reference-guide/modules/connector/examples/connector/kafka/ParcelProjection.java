/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package connector.kafka;

import connector.kafka.ParcelEvents.ParcelDispatched;
// tag::projection[]
import io.axoniq.framework.kafka.common.KafkaResources;
import io.axoniq.framework.kafka.streaming.KafkaPartitionSequencing;
import org.apache.kafka.common.TopicPartition;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class ParcelProjection {

    private final Map<String, String> destinations = new ConcurrentHashMap<>();

    @KafkaPartitionSequencing // <1>
    @EventHandler
    public void on(ParcelDispatched event, ProcessingContext context) {
        TopicPartition partition = context.getResource(KafkaResources.TOPIC_PARTITION); // <2>
        destinations.put(event.parcelId(), event.destinationCountry() + " (" + partition + ")");
    }
}
// end::projection[]
