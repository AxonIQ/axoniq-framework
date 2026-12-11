/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.dbscheduler;

import com.github.kagkarlsson.scheduler.Scheduler;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.ComponentRegistry;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.hsqldb.jdbc.JDBCDataSource;
import org.junit.jupiter.api.*;

import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.axonframework.common.util.DbSchedulerTestUtil.getScheduler;
import static org.axonframework.common.util.DbSchedulerTestUtil.reCreateTable;

/**
 * Test class validating that the {@link DbSchedulerEventSchedulerLifecycleConfigurationEnhancer} starts the
 * {@link DbSchedulerEventScheduler db-scheduler event schedulers} of a configuration with the application.
 *
 * @author Jakob Hatzl
 */
class DbSchedulerEventSchedulerLifecycleConfigurationEnhancerTest {

    private Scheduler scheduler;

    @BeforeEach
    void setUp() {
        JDBCDataSource dataSource = new JDBCDataSource();
        dataSource.setUrl("jdbc:hsqldb:mem:dbSchedulerEventSchedulerLifecycleEnhancerTest");
        dataSource.setUser("sa");
        reCreateTable(dataSource);
        scheduler = getScheduler(dataSource, DbSchedulerEventScheduler.binaryTask(() -> null));
    }

    @AfterEach
    void tearDown() {
        scheduler.stop();
    }

    @Test
    void theSchedulerStartsWithTheApplicationAndStopsWithIt() {
        // given
        AxonConfiguration configuration = start(builder().build(), registry -> {
        });

        // when
        boolean startedWithTheApplication = scheduler.getSchedulerState().isStarted();
        configuration.shutdown();

        // then
        assertThat(startedWithTheApplication).isTrue();
        assertThat(scheduler.getSchedulerState().isShuttingDown()).isTrue();
    }

    @Test
    void theSchedulerIsLeftToTheApplicationWithoutStartAndStopScheduler() {
        // given
        DbSchedulerEventScheduler eventScheduler = builder().startScheduler(false)
                                                            .stopScheduler(false)
                                                            .build();

        // when
        AxonConfiguration configuration = start(eventScheduler, registry -> {
        });

        // then
        assertThat(scheduler.getSchedulerState().isStarted()).isFalse();
        configuration.shutdown();
    }

    @Test
    void anApplicationDisablingTheEnhancerStartsItsSchedulerItself() {
        // given
        DbSchedulerEventScheduler eventScheduler = builder().build();

        // when
        AxonConfiguration configuration = start(
                eventScheduler,
                registry -> registry.disableEnhancer(DbSchedulerEventSchedulerLifecycleConfigurationEnhancer.class)
        );

        // then
        assertThat(scheduler.getSchedulerState().isStarted()).isFalse();
        configuration.shutdown();
    }

    private DbSchedulerEventScheduler.Builder builder() {
        return DbSchedulerEventScheduler.builder()
                                        .scheduler(scheduler)
                                        .converter(new JacksonConverter())
                                        .eventSink(new SimpleEventBus())
                                        .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY);
    }

    private static AxonConfiguration start(EventScheduler eventScheduler,
                                           Consumer<ComponentRegistry> registryCustomization) {
        return MessagingConfigurer.create()
                                  .componentRegistry(cr -> {
                                      cr.registerComponent(EventScheduler.class, c -> eventScheduler);
                                      registryCustomization.accept(cr);
                                  })
                                  .start();
    }
}
