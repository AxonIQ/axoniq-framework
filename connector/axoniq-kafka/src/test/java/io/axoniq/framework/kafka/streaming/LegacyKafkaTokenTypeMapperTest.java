/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.streaming;

import org.axonframework.messaging.eventhandling.processing.streaming.token.store.LegacyTokenTypeMapper;
import org.junit.jupiter.api.*;

import java.util.ServiceLoader;

import static org.assertj.core.api.Assertions.*;

/**
 * Test class validating the {@link LegacyKafkaTokenTypeMapper}.
 *
 * @author Allard Buijze
 */
@SuppressWarnings("removal")
class LegacyKafkaTokenTypeMapperTest {

    @Test
    void mapsTheTokenTypeOfAxonFramework4ToTheLegacyToken() {
        // when / then
        assertThat(new LegacyKafkaTokenTypeMapper().mappings())
                .containsExactly(entry(
                        "org.axonframework.extensions.kafka.eventhandling.consumer.streamable.KafkaTrackingToken",
                        LegacyKafkaTrackingToken.class
                ));
    }

    @Test
    void isRegisteredForTokenStoresToDiscover() {
        // when / then
        assertThat(ServiceLoader.load(LegacyTokenTypeMapper.class).stream().map(ServiceLoader.Provider::type))
                .contains(LegacyKafkaTokenTypeMapper.class);
    }
}
