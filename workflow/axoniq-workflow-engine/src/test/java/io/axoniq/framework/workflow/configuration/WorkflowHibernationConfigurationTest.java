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
        void isSetByTheBuilder() {
            // when
            var configuration = WorkflowHibernationConfiguration.builder()
                                                                .idleScanInterval(Duration.ofSeconds(10))
                                                                .build();

            // then
            assertThat(configuration.idleScanInterval()).isEqualTo(Duration.ofSeconds(10));
            assertThat(configuration.awakenRetryInterval()).isEqualTo(Duration.ofSeconds(30));
        }

        @Test
        void mustBePositive() {
            // given
            var builder = WorkflowHibernationConfiguration.builder();

            // when / then
            assertThatThrownBy(() -> builder.idleScanInterval(Duration.ZERO))
                    .isInstanceOf(AxonConfigurationException.class);
            assertThatThrownBy(() -> builder.idleScanInterval(Duration.ofSeconds(-1)))
                    .isInstanceOf(AxonConfigurationException.class);
        }
    }

    @Nested
    class AwakenRetryInterval {

        @Test
        void isSetByTheBuilder() {
            // when
            var configuration = WorkflowHibernationConfiguration.builder()
                                                                .awakenRetryInterval(Duration.ofSeconds(5))
                                                                .build();

            // then
            assertThat(configuration.awakenRetryInterval()).isEqualTo(Duration.ofSeconds(5));
            assertThat(configuration.idleScanInterval()).isEqualTo(Duration.ofSeconds(30));
        }

        @Test
        void mustBePositive() {
            // given
            var builder = WorkflowHibernationConfiguration.builder();

            // when / then
            assertThatThrownBy(() -> builder.awakenRetryInterval(Duration.ZERO))
                    .isInstanceOf(AxonConfigurationException.class);
            assertThatThrownBy(() -> builder.awakenRetryInterval(Duration.ofSeconds(-1)))
                    .isInstanceOf(AxonConfigurationException.class);
        }
    }
}
