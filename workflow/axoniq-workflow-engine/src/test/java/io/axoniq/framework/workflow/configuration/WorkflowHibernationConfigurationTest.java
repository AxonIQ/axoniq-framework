/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import org.axonframework.common.AxonConfigurationException;
import org.junit.jupiter.api.*;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the settings of {@link WorkflowHibernationConfiguration}.
 *
 * @author Stefan Dragisic
 */
class WorkflowHibernationConfigurationTest {

    @Nested
    class Defaults {

        @Test
        void scanForIdleWorkflowsEvery30Seconds() {
            // when
            var configuration = WorkflowHibernationConfiguration.defaults();

            // then
            assertThat(configuration.interval()).isEqualTo(Duration.ofSeconds(30));
        }
    }

    @Nested
    class Interval {

        @Test
        void isReplacedInACopy() {
            // given
            var defaults = WorkflowHibernationConfiguration.defaults();

            // when
            var configuration = defaults.withInterval(Duration.ofSeconds(10));

            // then
            assertThat(configuration.interval()).isEqualTo(Duration.ofSeconds(10));
            assertThat(defaults.interval()).isEqualTo(Duration.ofSeconds(30));
        }

        @Test
        void mustBePositive() {
            // given
            var defaults = WorkflowHibernationConfiguration.defaults();

            // when / then
            assertThatThrownBy(() -> defaults.withInterval(Duration.ZERO))
                    .isInstanceOf(AxonConfigurationException.class);
            assertThatThrownBy(() -> defaults.withInterval(Duration.ofSeconds(-1)))
                    .isInstanceOf(AxonConfigurationException.class);
        }
    }
}
