/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import org.junit.jupiter.api.*;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The names of the dead-letter headers are a contract with the consumers of dead-letter topics, so these tests pin
 * them to their literal values.
 *
 * @author Allard Buijze
 */
class DeadLetterHeadersTest {

    @Test
    void headerNamesMatchTheDocumentedNames() {
        // when / then
        assertThat(DeadLetterHeaders.EXCEPTION_CLASS).isEqualTo("axon-dlt-exception-class");
        assertThat(DeadLetterHeaders.EXCEPTION_MESSAGE).isEqualTo("axon-dlt-exception-message");
        assertThat(DeadLetterHeaders.ORIGINAL_TOPIC).isEqualTo("axon-dlt-original-topic");
        assertThat(DeadLetterHeaders.ORIGINAL_PARTITION).isEqualTo("axon-dlt-original-partition");
        assertThat(DeadLetterHeaders.ORIGINAL_OFFSET).isEqualTo("axon-dlt-original-offset");
    }
}
