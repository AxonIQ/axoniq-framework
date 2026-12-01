/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.extension.springboot.autoconfig;

import com.github.kagkarlsson.scheduler.Scheduler;
import com.github.kagkarlsson.scheduler.SchedulerBuilder;
import com.github.kagkarlsson.scheduler.task.Task;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.dbscheduler.DbSchedulerEventScheduler;
import org.axonframework.eventhandling.scheduling.java.SimpleEventScheduler;
import org.axonframework.eventhandling.scheduling.jobrunr.JobRunrEventScheduler;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.EventBus;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.axonframework.messaging.eventhandling.conversion.DelegatingEventConverter;
import org.hsqldb.jdbc.JDBCDataSource;
import org.jobrunr.jobs.mappers.JobMapper;
import org.jobrunr.scheduling.JobScheduler;
import org.jobrunr.storage.InMemoryStorageProvider;
import org.jobrunr.utils.mapper.jackson3.Jackson3JsonMapper;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.data.jpa.JpaRepositoriesAutoConfiguration;
import org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.lang.reflect.Type;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.axonframework.common.util.DbSchedulerTestUtil.reCreateTable;
import static org.mockito.Mockito.*;

/**
 * Test class validating the {@link LegacyDbSchedulerEventSchedulerAutoConfiguration} and the
 * {@link LegacyJobRunrEventSchedulerAutoConfiguration}.
 *
 * @author Jakob Hatzl
 */
@SuppressWarnings("deprecation")
class LegacyEventSchedulerAutoConfigurationTest {

    private static final String EVENT_TASK_NAME = "AxonScheduledEvent";

    private final ApplicationContextRunner testContext = new ApplicationContextRunner()
            .withPropertyValues("axon.axonserver.enabled=false")
            .withUserConfiguration(BaseContext.class);

    @Nested
    class DbScheduler {

        @Test
        void configuresADbSchedulerEventSchedulerAndItsTask() {
            testContext.withUserConfiguration(DbSchedulerContext.class)
                       .run(context -> {
                           assertThat(context).hasSingleBean(EventScheduler.class)
                                              .hasSingleBean(DbSchedulerEventScheduler.class);
                           assertThat(eventTasks(context)).containsOnlyKeys("eventDataTask");
                       });
        }

        @Test
        void registersTheTaskWithoutAScheduler() {
            testContext.run(context -> {
                assertThat(context).doesNotHaveBean(EventScheduler.class);
                assertThat(eventTasks(context)).containsOnlyKeys("eventDataTask");
            });
        }

        /**
         * The task keeps the events Axon Framework 4 scheduled known to the scheduler, so that db-scheduler does not
         * delete them as unresolved, whichever event scheduler the application uses.
         */
        @Test
        void registersTheTaskNextToAnEventSchedulerOfTheApplication() {
            testContext.withUserConfiguration(DbSchedulerContext.class, CustomEventSchedulerContext.class)
                       .run(context -> {
                           assertThat(context).hasSingleBean(EventScheduler.class)
                                              .doesNotHaveBean(DbSchedulerEventScheduler.class);
                           assertThat(eventTasks(context)).containsOnlyKeys("eventDataTask");
                       });
        }

        @Test
        void aTaskOfTheApplicationNamedEventDataTaskWins() {
            testContext.withUserConfiguration(DbSchedulerContext.class, NamedEventTaskContext.class)
                       .run(context -> {
                           assertThat(context).hasNotFailed();
                           assertThat(eventTasks(context)).containsOnlyKeys("eventDataTask")
                                                          .containsValue(NamedEventTaskContext.TASK);
                       });
        }

        /**
         * Axon Framework 4 applications replaced the task with a bean qualified {@code eventDataTask} under another
         * name. Configuring the default task next to it would register two tasks named {@code AxonScheduledEvent},
         * which db-scheduler rejects.
         */
        @Test
        void aTaskOfTheApplicationQualifiedEventDataTaskWins() {
            testContext.withUserConfiguration(DbSchedulerContext.class, QualifiedEventTaskContext.class)
                       .run(context -> {
                           assertThat(context).hasNotFailed();
                           assertThat(eventTasks(context)).containsOnlyKeys("customEventTask");
                       });
        }

        @Test
        void storesEventsWithTheEventConverter() {
            testContext.withUserConfiguration(StartedDbSchedulerContext.class, RecordingEventConverterContext.class)
                       .run(context -> {
                           // when
                           context.getBean(EventScheduler.class).schedule(Duration.ofMinutes(5), "payload");

                           // then
                           assertThat(context.getBean(RecordingEventConverter.class).conversions).isNotEmpty();
                       });
        }

        @Test
        void publishesAFiredEventOnTheConfigurationsEventBus() {
            testContext.withUserConfiguration(StartedDbSchedulerContext.class)
                       .run(context -> {
                           // given
                           List<EventMessage> published = new CopyOnWriteArrayList<>();
                           context.getBean(org.axonframework.common.configuration.Configuration.class)
                                  .getComponent(EventBus.class)
                                  .subscribe((events, processingContext) -> {
                                      published.addAll(events);
                                      return CompletableFuture.completedFuture(null);
                                  });
                           context.getBean(Scheduler.class).start();

                           // when
                           context.getBean(EventScheduler.class).schedule(Duration.ofMillis(10), "payload");

                           // then
                           await().atMost(Duration.ofSeconds(10))
                                  .untilAsserted(() -> assertThat(published)
                                          .singleElement()
                                          .extracting(EventMessage::payload)
                                          .isEqualTo("payload"));
                       });
        }
    }

    @Nested
    class JobRunr {

        @Test
        void configuresAJobRunrEventScheduler() {
            testContext.withUserConfiguration(JobSchedulerContext.class)
                       .run(context -> assertThat(context).hasSingleBean(EventScheduler.class)
                                                          .hasSingleBean(JobRunrEventScheduler.class));
        }

        @Test
        void configuresNoEventSchedulerWithoutAJobScheduler() {
            testContext.run(context -> assertThat(context).doesNotHaveBean(JobRunrEventScheduler.class));
        }

        @Test
        void anEventSchedulerOfTheApplicationWins() {
            testContext.withUserConfiguration(JobSchedulerContext.class, CustomEventSchedulerContext.class)
                       .run(context -> assertThat(context).hasSingleBean(EventScheduler.class)
                                                          .doesNotHaveBean(JobRunrEventScheduler.class));
        }

        @Test
        void storesEventsWithTheEventConverter() {
            testContext.withUserConfiguration(JobSchedulerContext.class, RecordingEventConverterContext.class)
                       .run(context -> {
                           // when
                           context.getBean(EventScheduler.class).schedule(Duration.ofMinutes(5), "payload");

                           // then
                           assertThat(context.getBean(RecordingEventConverter.class).conversions).isNotEmpty();
                       });
        }

        @Test
        void theAutoConfiguredEventSchedulerShutsDownTheJobSchedulerOnce() {
            // the JobRunr deadline manager shuts down the same JobScheduler, as in Axon Framework 4
            testContext.withUserConfiguration(SpiedJobSchedulerContext.class)
                       .withPropertyValues("spring.autoconfigure.exclude="
                                                   + LegacyJobRunrDeadlineManagerAutoConfiguration.class.getName())
                       .run(context -> {
                           // given
                           assertThat(context).hasSingleBean(JobRunrEventScheduler.class);
                           JobScheduler jobScheduler = context.getBean(JobScheduler.class);

                           // when
                           context.close();

                           // then
                           verify(jobScheduler, times(1)).shutdown();
                       });
        }

        /**
         * As in Axon Framework 4, the db-scheduler event scheduler wins over the JobRunr one when an application has
         * both libraries.
         */
        @Test
        void theDbSchedulerEventSchedulerWinsWhenBothLibrariesArePresent() {
            testContext.withUserConfiguration(JobSchedulerContext.class, DbSchedulerContext.class)
                       .run(context -> assertThat(context).hasSingleBean(EventScheduler.class)
                                                          .hasSingleBean(DbSchedulerEventScheduler.class));
        }
    }

    /**
     * Returns the {@link Task} beans firing scheduled events, leaving out the task of the deadline manager that is
     * registered next to them.
     */
    private static Map<String, Task<?>> eventTasks(ApplicationContext context) {
        Map<String, Task<?>> tasks = new HashMap<>();
        context.getBeansOfType(Task.class).forEach((name, task) -> {
            if (EVENT_TASK_NAME.equals(task.getName())) {
                tasks.put(name, task);
            }
        });
        return tasks;
    }

    @Configuration
    @EnableAutoConfiguration(exclude = {HibernateJpaAutoConfiguration.class, JpaRepositoriesAutoConfiguration.class})
    static class BaseContext {

        @Bean
        public DataSource dataSource() {
            JDBCDataSource dataSource = new JDBCDataSource();
            dataSource.setUrl("jdbc:hsqldb:mem:eventSchedulerAutoConfiguration");
            dataSource.setUser("sa");
            return dataSource;
        }
    }

    @Configuration
    static class DbSchedulerContext {

        @Bean
        public Scheduler scheduler(DataSource dataSource, List<Task<?>> tasks) {
            return new SchedulerBuilder(dataSource, tasks).build();
        }
    }

    @Configuration
    static class JobSchedulerContext {

        @Bean
        public JobScheduler jobScheduler() {
            InMemoryStorageProvider storageProvider = new InMemoryStorageProvider();
            storageProvider.setJobMapper(new JobMapper(new Jackson3JsonMapper()));
            return new JobScheduler(storageProvider);
        }
    }

    /**
     * Provides a spied {@link JobScheduler} whose shutdown does not shut down JobRunr, and which Spring does not shut
     * down itself, so that only the event scheduler's shutdown reaches it.
     */
    @Configuration
    static class SpiedJobSchedulerContext {

        @Bean(destroyMethod = "")
        public JobScheduler jobScheduler() {
            JobScheduler jobScheduler = spy(new JobScheduler(new InMemoryStorageProvider()));
            doNothing().when(jobScheduler).shutdown();
            return jobScheduler;
        }
    }

    @Configuration
    static class StartedDbSchedulerContext {

        @Bean(destroyMethod = "stop")
        public Scheduler scheduler(DataSource dataSource, List<Task<?>> tasks) {
            reCreateTable(dataSource);
            return new SchedulerBuilder(dataSource, tasks).pollingInterval(Duration.ofMillis(50)).build();
        }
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

    @Configuration
    static class NamedEventTaskContext {

        static final Task<?> TASK = DbSchedulerEventScheduler.binaryTask(() -> null);

        @Bean
        public Task<?> eventDataTask() {
            return TASK;
        }
    }

    @Configuration
    static class QualifiedEventTaskContext {

        @Bean
        @Qualifier("eventDataTask")
        public Task<?> customEventTask() {
            return DbSchedulerEventScheduler.humanReadableTask(() -> null);
        }
    }

    @Configuration
    static class RecordingEventConverterContext {

        @Bean
        public RecordingEventConverter eventConverter() {
            return new RecordingEventConverter();
        }
    }

    /**
     * An {@link org.axonframework.messaging.eventhandling.conversion.EventConverter} recording the types it converts
     * to.
     */
    static class RecordingEventConverter extends DelegatingEventConverter {

        private final List<Type> conversions = new CopyOnWriteArrayList<>();

        RecordingEventConverter() {
            super(new JacksonConverter());
        }

        @Override
        public <T> @Nullable T convert(@Nullable Object input, Type targetType) {
            conversions.add(targetType);
            return super.convert(input, targetType);
        }
    }
}
