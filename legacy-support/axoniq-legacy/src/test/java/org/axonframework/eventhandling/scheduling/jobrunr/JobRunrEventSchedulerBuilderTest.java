/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.jobrunr;

import org.axonframework.common.AxonConfigurationException;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.jobrunr.scheduling.JobScheduler;
import org.jobrunr.storage.InMemoryStorageProvider;
import org.junit.jupiter.api.*;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Test class validating the {@link JobRunrEventScheduler.Builder}.
 *
 * @author Gerard Klijs
 * @author Jakob Hatzl
 */
class JobRunrEventSchedulerBuilderTest {

    private final JobScheduler jobScheduler = new JobScheduler(new InMemoryStorageProvider());

    @Test
    void createsTheSchedulerWhenAllRequiredComponentsAreSet() {
        // when
        JobRunrEventScheduler result = completeBuilder().build();

        // then
        assertThat(result).isNotNull();
    }

    @Test
    void validateNeedsTheJobScheduler() {
        // given
        JobRunrEventScheduler.Builder builder =
                JobRunrEventScheduler.builder()
                                         .converter(new JacksonConverter())
                                         .eventSink(new SimpleEventBus())
                                         .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY);

        // when / then
        assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
    }

    @Test
    void validateNeedsTheConverter() {
        // given
        JobRunrEventScheduler.Builder builder =
                JobRunrEventScheduler.builder()
                                         .jobScheduler(jobScheduler)
                                         .eventSink(new SimpleEventBus())
                                         .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY);

        // when / then
        assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
    }

    @Test
    void validateNeedsTheEventSink() {
        // given
        JobRunrEventScheduler.Builder builder =
                JobRunrEventScheduler.builder()
                                         .jobScheduler(jobScheduler)
                                         .converter(new JacksonConverter())
                                         .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY);

        // when / then
        assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
    }

    @Test
    void validateNeedsTheUnitOfWorkFactory() {
        // given
        JobRunrEventScheduler.Builder builder = JobRunrEventScheduler.builder()
                                                                             .jobScheduler(jobScheduler)
                                                                             .converter(new JacksonConverter())
                                                                             .eventSink(new SimpleEventBus());

        // when / then
        assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
    }

    @SuppressWarnings("DataFlowIssue")
    @Test
    void settingANullComponentThrows() {
        // given
        JobRunrEventScheduler.Builder builder = JobRunrEventScheduler.builder();

        // when / then
        assertThatThrownBy(() -> builder.jobScheduler(null)).isInstanceOf(AxonConfigurationException.class);
        assertThatThrownBy(() -> builder.converter(null)).isInstanceOf(AxonConfigurationException.class);
        assertThatThrownBy(() -> builder.eventSink(null)).isInstanceOf(AxonConfigurationException.class);
        assertThatThrownBy(() -> builder.unitOfWorkFactory(null)).isInstanceOf(AxonConfigurationException.class);
        assertThatThrownBy(() -> builder.messageTypeResolver(null)).isInstanceOf(AxonConfigurationException.class);
        assertThatThrownBy(() -> builder.jobName(null)).isInstanceOf(AxonConfigurationException.class);
    }

    private JobRunrEventScheduler.Builder completeBuilder() {
        return JobRunrEventScheduler.builder()
                                        .jobScheduler(jobScheduler)
                                        .converter(new JacksonConverter())
                                        .eventSink(new SimpleEventBus())
                                        .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY);
    }
}
