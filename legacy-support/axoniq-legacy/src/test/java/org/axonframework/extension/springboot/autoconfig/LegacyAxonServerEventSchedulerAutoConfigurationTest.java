/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.extension.springboot.autoconfig;

import io.axoniq.framework.axonserver.connector.api.AxonServerConnectionManager;
import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import org.assertj.core.api.ThrowableAssert;
import org.axonframework.axonserver.connector.event.axon.AxonServerEventScheduler;
import org.axonframework.axonserver.connector.event.axon.AxonServerStandIn;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.axonframework.eventhandling.scheduling.java.SimpleEventScheduler;
import org.axonframework.eventhandling.scheduling.java.SimpleScheduleToken;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.data.jpa.JpaRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Test class validating the {@link LegacyAxonServerEventSchedulerAutoConfiguration}.
 *
 * @author Jakob Hatzl
 */
class LegacyAxonServerEventSchedulerAutoConfigurationTest {

    private final ApplicationContextRunner testContext = new ApplicationContextRunner()
            .withUserConfiguration(BaseContext.class);

    @Test
    void configuresAnAxonServerEventSchedulerWhenAxonServerIsUsed() {
        testContext.run(context -> assertThat(context).hasSingleBean(EventScheduler.class)
                                                      .hasSingleBean(AxonServerEventScheduler.class));
    }

    @Test
    void startsTheAxonServerEventSchedulerWithTheApplication() throws Exception {
        AxonServerStandIn axonServer = AxonServerStandIn.start();
        try {
            testContext.withPropertyValues("axon.axonserver.servers=" + axonServer.address())
                       .run(context -> {
                           // when
                           ScheduleToken token = context.getBean(EventScheduler.class)
                                                        .schedule(Duration.ofMinutes(5), "payload");

                           // then the application started the scheduler, which otherwise rejects each call
                           assertThat(token).isInstanceOf(SimpleScheduleToken.class);
                       });
        } finally {
            axonServer.close();
        }
    }

    @Test
    void configuresNoSchedulerWhenAxonServerIsDisabled() {
        testContext.withPropertyValues("axon.axonserver.enabled=false")
                   .run(context -> assertThat(context).doesNotHaveBean(EventScheduler.class));
    }

    @Test
    void configuresNoSchedulerWhenTheAxonServerEventStoreIsDisabled() {
        testContext.withPropertyValues("axon.axonserver.event-store.enabled=false")
                   .run(context -> assertThat(context).doesNotHaveBean(EventScheduler.class));
    }

    @Test
    void configuresNoSchedulerWithoutTheAxonServerConnector() {
        testContext.withClassLoader(new FilteredClassLoader(AxonServerConnectionManager.class))
                   .run(context -> assertThat(context).doesNotHaveBean(EventScheduler.class));
    }

    @Test
    void anEventSchedulerOfTheApplicationWins() {
        testContext.withUserConfiguration(CustomEventSchedulerContext.class)
                   .run(context -> assertThat(context).hasSingleBean(EventScheduler.class)
                                                      .doesNotHaveBean(AxonServerEventScheduler.class));
    }

    /**
     * With Axon Server, the Axon Server event scheduler wins over the event schedulers of the scheduling libraries on
     * the class path, as in Axon Framework 4.
     */
    @Nested
    class NextToASchedulingLibrary {

        private final ApplicationContextRunner libraryContext = new ApplicationContextRunner()
                .withUserConfiguration(LegacyEventSchedulerAutoConfigurationTest.BaseContext.class);

        @Test
        void winsOverTheDbSchedulerEventScheduler() {
            libraryContext.withUserConfiguration(LegacyEventSchedulerAutoConfigurationTest.DbSchedulerContext.class)
                          .run(context -> assertThat(context).hasSingleBean(EventScheduler.class)
                                                             .hasSingleBean(AxonServerEventScheduler.class));
        }

        @Test
        void winsOverTheJobRunrEventScheduler() {
            libraryContext.withUserConfiguration(LegacyEventSchedulerAutoConfigurationTest.JobSchedulerContext.class)
                          .run(context -> assertThat(context).hasSingleBean(EventScheduler.class)
                                                             .hasSingleBean(AxonServerEventScheduler.class));
        }
    }

    /**
     * The Axon Server event scheduler is not tenant-aware, so a multi-tenant application without an event scheduler of
     * its own gets one that rejects each call.
     */
    @Nested
    class WithMultiTenancy {

        // The multi-tenancy module on the class path of the test would make every test configuration multi-tenant, so
        // only this context gets the class the auto-configuration detects multi-tenancy by.
        private final ApplicationContextRunner multiTenantContext =
                testContext.withClassLoader(classLoaderWithMultiTenancy());

        @Test
        void startsWithAnEventSchedulerThatRejectsEachCall() {
            multiTenantContext.run(context -> {
                assertThat(context).hasNotFailed()
                                   .hasSingleBean(EventScheduler.class)
                                   .doesNotHaveBean(AxonServerEventScheduler.class);
                EventScheduler eventScheduler = context.getBean(EventScheduler.class);
                ScheduleToken token = new SimpleScheduleToken("token");

                assertNotTenantAware(() -> eventScheduler.schedule(Duration.ofMinutes(5), "payload"));
                assertNotTenantAware(() -> eventScheduler.schedule(Instant.now(), "payload"));
                assertNotTenantAware(() -> eventScheduler.reschedule(token, Duration.ofMinutes(5), "payload"));
                assertNotTenantAware(() -> eventScheduler.reschedule(token, Instant.now(), "payload"));
                assertNotTenantAware(() -> eventScheduler.cancelSchedule(token));
            });
        }

        @Test
        void rejectsEachCallRatherThanFallingBackToASchedulingLibrary() {
            new ApplicationContextRunner()
                    .withUserConfiguration(LegacyEventSchedulerAutoConfigurationTest.BaseContext.class,
                                           LegacyEventSchedulerAutoConfigurationTest.DbSchedulerContext.class)
                    .withClassLoader(classLoaderWithMultiTenancy())
                    .run(context -> {
                        assertThat(context).hasNotFailed().hasSingleBean(EventScheduler.class);
                        assertNotTenantAware(() -> context.getBean(EventScheduler.class)
                                                          .schedule(Duration.ofMinutes(5), "payload"));
                    });
        }

        @Test
        void startsWithAnEventSchedulerOfTheApplication() {
            multiTenantContext.withUserConfiguration(CustomEventSchedulerContext.class)
                              .run(context -> assertThat(context).hasNotFailed()
                                                                 .hasSingleBean(EventScheduler.class)
                                                                 .doesNotHaveBean(AxonServerEventScheduler.class));
        }

        @Test
        void configuresTheAxonServerEventSchedulerWhenMultiTenancyIsDisabled() {
            multiTenantContext.withPropertyValues("axon.multitenancy.enabled=false")
                              .run(context -> assertThat(context).hasSingleBean(AxonServerEventScheduler.class));
        }

        private static void assertNotTenantAware(ThrowableAssert.ThrowingCallable call) {
            assertThatThrownBy(call).isInstanceOf(AxonConfigurationException.class)
                                    .hasMessageContaining("not tenant-aware");
        }

        private static ClassLoader classLoaderWithMultiTenancy() {
            return new ByteBuddy().subclass(Object.class)
                                  .name("io.axoniq.framework.messaging.multitenancy.configuration."
                                                + "MultiTenancyConfigurationDefaults")
                                  .make()
                                  .load(WithMultiTenancy.class.getClassLoader(), ClassLoadingStrategy.Default.WRAPPER)
                                  .getLoaded()
                                  .getClassLoader();
        }
    }

    @Configuration
    @EnableAutoConfiguration(exclude = {HibernateJpaAutoConfiguration.class, JpaRepositoriesAutoConfiguration.class})
    static class BaseContext {

    }

    @Configuration
    static class CustomEventSchedulerContext {

        @Bean
        public EventScheduler customEventScheduler() {
            return SimpleEventScheduler.builder()
                                       .eventSink(new SimpleEventBus())
                                       .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY)
                                       .build();
        }
    }
}
