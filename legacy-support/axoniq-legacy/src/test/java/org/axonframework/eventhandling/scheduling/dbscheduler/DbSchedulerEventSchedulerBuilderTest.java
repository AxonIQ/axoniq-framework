/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.dbscheduler;

import com.github.kagkarlsson.scheduler.Scheduler;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.hsqldb.jdbc.JDBCDataSource;
import org.junit.jupiter.api.*;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.axonframework.common.util.DbSchedulerTestUtil.getScheduler;

/**
 * Test class validating the {@link DbSchedulerEventScheduler.Builder}.
 *
 * @author Gerard Klijs
 * @author Jakob Hatzl
 */
class DbSchedulerEventSchedulerBuilderTest {

    private Scheduler scheduler;

    @BeforeEach
    void setUp() {
        JDBCDataSource dataSource = new JDBCDataSource();
        dataSource.setUrl("jdbc:hsqldb:mem:eventSchedulerBuilderTest");
        dataSource.setUser("sa");
        scheduler = getScheduler(dataSource, DbSchedulerEventScheduler.binaryTask(() -> null));
    }

    @Test
    void createsTheSchedulerWhenAllRequiredComponentsAreSet() {
        // when
        DbSchedulerEventScheduler result = completeBuilder().build();

        // then
        assertThat(result).isNotNull();
    }

    @Test
    void validateNeedsTheScheduler() {
        // given
        DbSchedulerEventScheduler.Builder builder =
                DbSchedulerEventScheduler.builder()
                                         .converter(new JacksonConverter())
                                         .eventSink(new SimpleEventBus())
                                         .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY);

        // when / then
        assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
    }

    @Test
    void validateNeedsTheConverter() {
        // given
        DbSchedulerEventScheduler.Builder builder =
                DbSchedulerEventScheduler.builder()
                                         .scheduler(scheduler)
                                         .eventSink(new SimpleEventBus())
                                         .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY);

        // when / then
        assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
    }

    @Test
    void validateNeedsTheEventSink() {
        // given
        DbSchedulerEventScheduler.Builder builder =
                DbSchedulerEventScheduler.builder()
                                         .scheduler(scheduler)
                                         .converter(new JacksonConverter())
                                         .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY);

        // when / then
        assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
    }

    @Test
    void validateNeedsTheUnitOfWorkFactory() {
        // given
        DbSchedulerEventScheduler.Builder builder = DbSchedulerEventScheduler.builder()
                                                                             .scheduler(scheduler)
                                                                             .converter(new JacksonConverter())
                                                                             .eventSink(new SimpleEventBus());

        // when / then
        assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
    }

    @SuppressWarnings("DataFlowIssue")
    @Test
    void settingANullComponentThrows() {
        // given
        DbSchedulerEventScheduler.Builder builder = DbSchedulerEventScheduler.builder();

        // when / then
        assertThatThrownBy(() -> builder.scheduler(null)).isInstanceOf(AxonConfigurationException.class);
        assertThatThrownBy(() -> builder.converter(null)).isInstanceOf(AxonConfigurationException.class);
        assertThatThrownBy(() -> builder.eventSink(null)).isInstanceOf(AxonConfigurationException.class);
        assertThatThrownBy(() -> builder.unitOfWorkFactory(null)).isInstanceOf(AxonConfigurationException.class);
        assertThatThrownBy(() -> builder.messageTypeResolver(null)).isInstanceOf(AxonConfigurationException.class);
    }

    private DbSchedulerEventScheduler.Builder completeBuilder() {
        return DbSchedulerEventScheduler.builder()
                                        .scheduler(scheduler)
                                        .converter(new JacksonConverter())
                                        .eventSink(new SimpleEventBus())
                                        .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY);
    }
}
