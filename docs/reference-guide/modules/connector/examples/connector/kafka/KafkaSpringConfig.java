/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package connector.kafka;

import connector.kafka.ParcelEvents.ParcelDispatched;
import io.axoniq.framework.kafka.publishing.RecordKeyResolver;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * The Spring Boot samples of the Kafka connector pages.
 */
@Configuration
public class KafkaSpringConfig {

    // tag::record-key-bean[]
    @Bean
    @Qualifier("outbound") // the name of the sink
    public RecordKeyResolver outboundRecordKeys() {
        return (event, context) -> event.payload() instanceof ParcelDispatched parcel ? parcel.parcelId() : null;
    }
    // end::record-key-bean[]
}
