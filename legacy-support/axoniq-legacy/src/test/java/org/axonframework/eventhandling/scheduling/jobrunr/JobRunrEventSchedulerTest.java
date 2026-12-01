/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.jobrunr;

import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.axonframework.eventhandling.scheduling.SchedulingException;
import org.axonframework.eventhandling.scheduling.java.SimpleScheduleToken;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.annotation.AnnotationMessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.axonframework.messaging.eventhandling.annotation.Event;
import org.jobrunr.jobs.Job;
import org.jobrunr.jobs.JobDetails;
import org.jobrunr.jobs.mappers.JobMapper;
import org.jobrunr.jobs.states.StateName;
import org.jobrunr.scheduling.JobScheduler;
import org.jobrunr.server.BackgroundJobServer;
import org.jobrunr.server.JobActivator;
import org.jobrunr.storage.InMemoryStorageProvider;
import org.jobrunr.utils.mapper.jackson3.Jackson3JsonMapper;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.jobrunr.server.BackgroundJobServerConfiguration.usingStandardBackgroundJobServerConfiguration;
import static org.mockito.Mockito.*;

/**
 * Test class validating the {@link JobRunrEventScheduler}. Most tests run a stored job as JobRunr's background job
 * server does, by invoking the recorded method with the recorded arguments on the scheduler.
 *
 * @author Gerard Klijs
 * @author Jakob Hatzl
 */
@SuppressWarnings("deprecation")
class JobRunrEventSchedulerTest {

    private static final String AXON_FRAMEWORK_4_CLASS =
            "org.axonframework.eventhandling.scheduling.jobrunr.JobRunrEventScheduler";

    private final List<Published> published = new CopyOnWriteArrayList<>();
    private InMemoryStorageProvider storageProvider;
    private JobScheduler jobScheduler;
    private SimpleEventBus eventBus;
    private JobRunrEventScheduler testSubject;

    @BeforeEach
    void setUp() {
        storageProvider = new InMemoryStorageProvider();
        storageProvider.setJobMapper(new JobMapper(new Jackson3JsonMapper()));
        jobScheduler = spy(new JobScheduler(storageProvider));
        doNothing().when(jobScheduler).shutdown();
        eventBus = new SimpleEventBus();
        eventBus.subscribe((events, context) -> {
            events.forEach(event -> published.add(new Published(event, context)));
            return CompletableFuture.completedFuture(null);
        });
        testSubject = builder().build();
    }

    private JobRunrEventScheduler.Builder builder() {
        return JobRunrEventScheduler.builder()
                                    .jobScheduler(jobScheduler)
                                    .converter(new JacksonConverter())
                                    .eventSink(eventBus)
                                    .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY);
    }

    @Nested
    class Scheduling {

        @Test
        void storesAPayloadAsACallOfThePublishMethodOfAxonFramework4() {
            // when
            JobRunrScheduleToken token = (JobRunrScheduleToken) testSubject.schedule(Duration.ofMinutes(5), "payload");

            // then
            Job job = storageProvider.getJobById(token.getJobIdentifier());
            assertThat(job.getJobName()).isEqualTo("AxonScheduledEvent");
            assertThat(job.getLabels()).containsExactly("AxonScheduledEvent");
            JobDetails details = job.getJobDetails();
            assertThat(details.getClassName()).isEqualTo(AXON_FRAMEWORK_4_CLASS);
            assertThat(details.getMethodName()).isEqualTo("publish");
            assertThat(details.getJobParameterTypes()).containsExactly(String.class, String.class);
            assertThat(details.getJobParameterValues()[1]).isEqualTo(String.class.getName());
        }

        @Test
        void storesAnEventMessageWithItsMetadata() {
            // given
            EventMessage scheduled =
                    new GenericEventMessage(new MessageType("scheduled"), "payload", Map.of("key", "value"));

            // when
            JobRunrScheduleToken token = (JobRunrScheduleToken) testSubject.schedule(Instant.now(), scheduled);

            // then
            JobDetails details = storageProvider.getJobById(token.getJobIdentifier()).getJobDetails();
            assertThat(details.getMethodName()).isEqualTo("publish");
            assertThat(details.getJobParameterTypes()).containsExactly(String.class, String.class, String.class);
        }

        @Test
        void storesTheJobUnderTheConfiguredJobName() {
            // given
            JobRunrEventScheduler namedScheduler = builder().jobName("CustomJob").build();

            // when
            JobRunrScheduleToken token = (JobRunrScheduleToken) namedScheduler.schedule(Duration.ofMinutes(5), "p");

            // then
            Job job = storageProvider.getJobById(token.getJobIdentifier());
            assertThat(job.getJobName()).isEqualTo("CustomJob");
            assertThat(job.getLabels()).containsExactly("CustomJob");
        }
    }

    @Nested
    class Firing {

        @Test
        void publishesTheScheduledPayloadAsANewEventInAUnitOfWork() {
            // given
            Instant beforeScheduling = Instant.now();
            ScheduleToken token = testSubject.schedule(Duration.ZERO, "payload");

            // when
            run(token);

            // then
            assertThat(published).singleElement().satisfies(result -> {
                assertThat(result.event().payload()).isEqualTo("payload");
                assertThat(result.event().type()).isEqualTo(new MessageType(String.class));
                assertThat(result.event().metadata()).isEmpty();
                assertThat(result.event().timestamp()).isAfterOrEqualTo(beforeScheduling);
                assertThat(result.context()).isNotNull();
            });
        }

        @Test
        void keepsThePayloadAndMetadataOfAScheduledEventMessageButNotItsIdentifier() {
            // given
            EventMessage scheduled = new GenericEventMessage(new MessageType("scheduled"),
                                                             new ScheduledPayload("text"),
                                                             Map.of("key", "value"));
            ScheduleToken token = testSubject.schedule(Instant.now(), scheduled);

            // when
            run(token);

            // then
            assertThat(published).singleElement().satisfies(result -> {
                assertThat(result.event().payload()).isEqualTo(new ScheduledPayload("text"));
                assertThat(result.event().metadata()).containsExactlyEntriesOf(Map.of("key", "value"));
                assertThat(result.event().identifier()).isNotEqualTo(scheduled.identifier());
            });
        }

        @Test
        void resolvesTheTypeOfTheFiredEventFromItsPayloadThroughTheMessageTypeResolver() {
            // given
            ScheduleToken token = testSubject.schedule(
                    Duration.ZERO, new GenericEventMessage(new MessageType("ignored"), new NamedPayload("text"))
            );

            // when
            run(token);

            // then
            assertThat(published).singleElement()
                                 .extracting(result -> result.event().type())
                                 .isEqualTo(new AnnotationMessageTypeResolver().resolveOrThrow(NamedPayload.class));
        }

        @Test
        void publishesAnEventAxonFramework4StoredWithARevision() {
            // when
            testSubject.publishWithRevision("\"payload\"", String.class.getName(), "1");
            testSubject.publishWithRevision("\"other\"", String.class.getName(), "1", "{\"key\":\"value\"}");

            // then
            assertThat(published).extracting(result -> result.event().payload()).containsExactly("payload", "other");
            assertThat(published.get(1).event().metadata()).containsExactlyEntriesOf(Map.of("key", "value"));
        }

        /**
         * JobRunr retries a job whose method fails, so nothing unknown is published.
         */
        @Test
        void failsTheJobForAPayloadClassThatCannotBeLoaded() {
            // when / then
            assertThatThrownBy(() -> testSubject.publish("{}", "com.example.RemovedEvent"))
                    .isInstanceOf(SchedulingException.class);
            assertThat(published).isEmpty();
        }

        @Test
        void aBackgroundJobServerFiresTheEvent() {
            // given
            BackgroundJobServer server = new BackgroundJobServer(
                    storageProvider,
                    new Jackson3JsonMapper(),
                    new SchedulerActivator(testSubject),
                    usingStandardBackgroundJobServerConfiguration().andPollInterval(Duration.ofSeconds(5))
            );
            testSubject.schedule(Duration.ZERO, "payload");

            // when
            server.start();

            // then
            try {
                await().atMost(Duration.ofSeconds(30))
                       .untilAsserted(() -> assertThat(published).singleElement()
                                                                 .extracting(result -> result.event().payload())
                                                                 .isEqualTo("payload"));
            } finally {
                server.stop();
            }
        }
    }

    @Nested
    class Cancelling {

        @Test
        void cancellingDeletesTheJob() {
            // given
            JobRunrScheduleToken token = (JobRunrScheduleToken) testSubject.schedule(Duration.ofMinutes(5), "p");

            // when
            testSubject.cancelSchedule(token);

            // then
            assertThat(storageProvider.getJobById(token.getJobIdentifier()).getState()).isEqualTo(StateName.DELETED);
        }

        @Test
        void reschedulingReplacesTheJob() {
            // given
            JobRunrScheduleToken token = (JobRunrScheduleToken) testSubject.schedule(Duration.ofMinutes(5), "p");

            // when
            ScheduleToken result = testSubject.reschedule(token, Duration.ofMinutes(10), "replacement");

            // then
            assertThat(storageProvider.getJobById(token.getJobIdentifier()).getState()).isEqualTo(StateName.DELETED);
            assertThat(result).isNotEqualTo(token);
            run(result);
            assertThat(published).singleElement()
                                 .extracting(publication -> publication.event().payload())
                                 .isEqualTo("replacement");
        }

        @Test
        void rejectsATokenOfAnotherScheduler() {
            // when / then
            assertThatThrownBy(() -> testSubject.cancelSchedule(new SimpleScheduleToken("other")))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Nested
    class Lifecycle {

        /**
         * Shutting down the {@link JobScheduler} shuts down JobRunr as a whole, so a repeated shutdown of the event
         * scheduler must not reach it again.
         */
        @Test
        void shutsDownTheJobSchedulerOnlyOnce() {
            // when
            testSubject.shutdown();
            testSubject.shutdown();

            // then
            verify(jobScheduler, times(1)).shutdown();
        }
    }

    /**
     * Runs the job of the given {@code token} as JobRunr's background job server does: it invokes the stored method
     * with the stored arguments on the scheduler.
     */
    private void run(ScheduleToken token) {
        JobDetails details = storageProvider.getJobById(((JobRunrScheduleToken) token).getJobIdentifier())
                                            .getJobDetails();
        try {
            Method method = JobRunrEventScheduler.class.getMethod(details.getMethodName(),
                                                                  details.getJobParameterTypes());
            method.invoke(testSubject, details.getJobParameterValues());
        } catch (InvocationTargetException e) {
            throw new IllegalStateException(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private record Published(EventMessage event, @Nullable ProcessingContext context) {

    }

    record ScheduledPayload(String text) {

    }

    @Event(name = "named-payload")
    record NamedPayload(String text) {

    }

    /**
     * A {@link JobActivator} providing the scheduler under test, as a dependency injection framework would.
     */
    private record SchedulerActivator(JobRunrEventScheduler scheduler) implements JobActivator {

        @Override
        public <T> T activateJob(Class<T> type) {
            return type.cast(scheduler);
        }
    }
}
