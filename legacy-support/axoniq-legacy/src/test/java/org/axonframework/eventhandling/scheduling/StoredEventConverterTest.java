/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling;

import org.axonframework.conversion.jackson.JacksonConverter;
import org.junit.jupiter.api.*;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Test class validating the {@link StoredEventConverter}.
 *
 * @author Jakob Hatzl
 */
class StoredEventConverterTest {

    private final StoredEventConverter testSubject = new StoredEventConverter(new JacksonConverter());

    @Test
    void convertsAStoredPayloadBackIntoItsClass() {
        // given
        byte[] stored = testSubject.payloadToStored("payload", byte[].class);

        // when
        Object result = testSubject.payload(String.class.getName(), null, stored);

        // then
        assertThat(result).isEqualTo("payload");
    }

    @Test
    void failsWithASchedulingExceptionForAPayloadClassThatCannotBeLoaded() {
        // when / then
        assertThatThrownBy(() -> testSubject.payload("com.example.RemovedEvent",
                                                     null,
                                                     "{}".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(SchedulingException.class)
                .hasMessageContaining("com.example.RemovedEvent");
    }

    @Test
    void failsWithASchedulingExceptionForAnUnreadableStoredPayload() {
        // when / then
        assertThatThrownBy(() -> testSubject.payload(String.class.getName(),
                                                     null,
                                                     "no json".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(SchedulingException.class);
    }
}
