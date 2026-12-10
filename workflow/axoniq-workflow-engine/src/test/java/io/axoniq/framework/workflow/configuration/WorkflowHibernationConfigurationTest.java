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
            assertThat(configuration.idleScanInterval()).isEqualTo(Duration.ofSeconds(30));
        }

        @Test
        void retryAFailedWakeAtMostEvery30Seconds() {
            // when
            var configuration = WorkflowHibernationConfiguration.defaults();

            // then
            assertThat(configuration.awakenRetryInterval()).isEqualTo(Duration.ofSeconds(30));
        }
    }

    @Nested
    class IdleScanInterval {

        @Test
        void isReplacedInACopy() {
            // given
            var defaults = WorkflowHibernationConfiguration.defaults();

            // when
            var configuration = defaults.withIdleScanInterval(Duration.ofSeconds(10));

            // then
            assertThat(configuration.idleScanInterval()).isEqualTo(Duration.ofSeconds(10));
            assertThat(configuration.awakenRetryInterval()).isEqualTo(Duration.ofSeconds(30));
            assertThat(defaults.idleScanInterval()).isEqualTo(Duration.ofSeconds(30));
        }

        @Test
        void mustBePositive() {
            // given
            var defaults = WorkflowHibernationConfiguration.defaults();

            // when / then
            assertThatThrownBy(() -> defaults.withIdleScanInterval(Duration.ZERO))
                    .isInstanceOf(AxonConfigurationException.class);
            assertThatThrownBy(() -> defaults.withIdleScanInterval(Duration.ofSeconds(-1)))
                    .isInstanceOf(AxonConfigurationException.class);
        }
    }

    @Nested
    class AwakenRetryInterval {

        @Test
        void isReplacedInACopy() {
            // given
            var defaults = WorkflowHibernationConfiguration.defaults();

            // when
            var configuration = defaults.withAwakenRetryInterval(Duration.ofSeconds(5));

            // then
            assertThat(configuration.awakenRetryInterval()).isEqualTo(Duration.ofSeconds(5));
            assertThat(configuration.idleScanInterval()).isEqualTo(Duration.ofSeconds(30));
            assertThat(defaults.awakenRetryInterval()).isEqualTo(Duration.ofSeconds(30));
        }

        @Test
        void mustBePositive() {
            // given
            var defaults = WorkflowHibernationConfiguration.defaults();

            // when / then
            assertThatThrownBy(() -> defaults.withAwakenRetryInterval(Duration.ZERO))
                    .isInstanceOf(AxonConfigurationException.class);
            assertThatThrownBy(() -> defaults.withAwakenRetryInterval(Duration.ofSeconds(-1)))
                    .isInstanceOf(AxonConfigurationException.class);
        }
    }
}
