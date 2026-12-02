/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.extensions.mongo.spring;

import org.axonframework.common.AxonConfigurationException;
import org.junit.jupiter.api.*;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MongoSpringTemplateNullContractTest {

    @Nested
    class NullBuilderArguments {

        @Test
        void factoryIsRejected() {
            // given / when / then
            assertThatThrownBy(() -> SpringMongoTemplate.builder().factory(null))
                    .isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void databaseNameIsRejected() {
            // given / when / then
            assertThatThrownBy(() -> SpringMongoTemplate.builder().databaseName(null))
                    .isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void trackingCollectionNameIsRejected() {
            // given / when / then
            assertThatThrownBy(() -> SpringMongoTemplate.builder().trackingTokensCollectionName(null))
                    .isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void deadLetterCollectionNameIsRejected() {
            // given / when / then
            assertThatThrownBy(() -> SpringMongoTemplate.builder().deadLetterCollectionName(null))
                    .isInstanceOf(AxonConfigurationException.class);
        }
    }
}
