/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.quartz;

import org.axonframework.common.AxonConfigurationException;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.axonframework.eventhandling.scheduling.SchedulingException;
import org.axonframework.eventhandling.scheduling.java.SimpleScheduleToken;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.annotation.AnnotationMessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.axonframework.messaging.eventhandling.annotation.Event;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;
import org.quartz.JobBuilder;
import org.quartz.JobDataMap;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.TriggerBuilder;
import org.quartz.impl.StdSchedulerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

/**
 * Test class validating the {@link QuartzEventScheduler} on an in-memory Quartz {@link Scheduler}.
 *
 * @author Allard Buijze
 * @author Jakob Hatzl
 */
@SuppressWarnings("deprecation")
class QuartzEventSchedulerTest {

    private static final String GROUP_ID = "TestGroup";
    /**
     * The delay of an event a test cancels or replaces before it fires, long enough that a slow test thread still gets
     * to it first.
     */
    private static final Duration CANCEL_WINDOW = Duration.ofMillis(500);
    private static final Duration FIRING_TIMEOUT = Duration.ofSeconds(5);

    private final BlockingQueue<Published> published = new LinkedBlockingQueue<>();
    private Scheduler scheduler;
    private SimpleEventBus eventBus;
    private QuartzEventScheduler testSubject;

    @BeforeEach
    void setUp() throws SchedulerException {
        Properties properties = new Properties();
        properties.setProperty(StdSchedulerFactory.PROP_SCHED_INSTANCE_NAME,
                               "QuartzEventSchedulerTest-" + UUID.randomUUID());
        properties.setProperty("org.quartz.threadPool.threadCount", "2");
        scheduler = spy(new StdSchedulerFactory(properties).getScheduler());
        eventBus = new SimpleEventBus();
        eventBus.subscribe((events, context) -> {
            events.forEach(event -> published.add(new Published(event, context)));
            return CompletableFuture.completedFuture(null);
        });
        testSubject = builder().build();
        testSubject.setGroupIdentifier(GROUP_ID);
        scheduler.start();
    }

    @AfterEach
    void tearDown() throws SchedulerException {
        scheduler.shutdown(true);
    }

    private QuartzEventScheduler.Builder builder() {
        return QuartzEventScheduler.builder()
                                   .scheduler(scheduler)
                                   .converter(new JacksonConverter())
                                   .eventSink(eventBus)
                                   .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY);
    }

    @Nested
    class Firing {

        @Test
        void publishesTheScheduledPayloadAsANewEventInAUnitOfWork() {
            // given
            Instant beforeScheduling = Instant.now();

            // when
            testSubject.schedule(Duration.ZERO, "payload");

            // then
            Published result = nextPublished();
            assertThat(result.event().payload()).isEqualTo("payload");
            assertThat(result.event().type()).isEqualTo(new MessageType(String.class));
            assertThat(result.event().metadata()).isEmpty();
            assertThat(result.event().timestamp()).isAfterOrEqualTo(beforeScheduling);
            assertThat(result.context()).isNotNull();
        }

        @Test
        void keepsThePayloadAndMetadataOfAScheduledEventMessageButNotItsIdentifier() {
            // given
            EventMessage scheduled = new GenericEventMessage(new MessageType("scheduled"),
                                                             new ScheduledPayload("text"),
                                                             Map.of("key", "value"));

            // when
            ScheduleToken token = testSubject.schedule(Instant.now(), scheduled);

            // then
            EventMessage result = nextPublished().event();
            assertThat(result.payload()).isEqualTo(new ScheduledPayload("text"));
            assertThat(result.metadata()).containsExactlyEntriesOf(Map.of("key", "value"));
            assertThat(result.identifier()).isNotEqualTo(scheduled.identifier());
            assertThat(token).isEqualTo(new QuartzScheduleToken("event-" + scheduled.identifier(), GROUP_ID));
        }

        @Test
        void resolvesTheTypeOfTheFiredEventFromItsPayloadThroughTheMessageTypeResolver() {
            // given
            EventMessage scheduled =
                    new GenericEventMessage(new MessageType("ignored"), new NamedPayload("text"), Map.of());

            // when
            testSubject.schedule(Duration.ZERO, scheduled);

            // then
            assertThat(nextPublished().event().type())
                    .isEqualTo(new AnnotationMessageTypeResolver().resolveOrThrow(NamedPayload.class));
        }

        /**
         * As in Axon Framework 4, a failing job is not refired, so Quartz deletes it and the event is lost.
         */
        @Test
        void aStoredEventWhosePayloadClassCannotBeLoadedIsNotPublishedAndItsJobIsDeleted() throws SchedulerException {
            // given
            JobKey jobKey = new JobKey("event-unknown", GROUP_ID);
            JobDataMap jobData = new JobDataMap();
            jobData.put(QuartzEventScheduler.DirectEventJobDataBinder.SERIALIZED_MESSAGE_PAYLOAD,
                        "{}".getBytes(StandardCharsets.UTF_8));
            jobData.put(QuartzEventScheduler.DirectEventJobDataBinder.MESSAGE_TYPE, "com.example.RemovedEvent");

            // when
            scheduler.scheduleJob(JobBuilder.newJob(FireEventJob.class)
                                            .withIdentity(jobKey)
                                            .usingJobData(jobData)
                                            .build(),
                                  TriggerBuilder.newTrigger().forJob(jobKey).startNow().build());

            // then
            await().atMost(FIRING_TIMEOUT).untilAsserted(() -> assertThat(scheduler.checkExists(jobKey)).isFalse());
            assertThat(published).isEmpty();
        }

        @Test
        void firesThroughTheConfiguredJobDataBinder() {
            // given
            EventJobDataBinder binder = new EventJobDataBinder() {
                @Override
                public JobDataMap toJobData(EventMessage event) {
                    JobDataMap jobData = new JobDataMap();
                    jobData.put("custom-payload", (String) event.payload());
                    return jobData;
                }

                @Override
                public ScheduledEvent fromJobData(JobDataMap jobData) {
                    return new ScheduledEvent(jobData.getString("custom-payload") + "-bound",
                                              Metadata.from(Map.of("bound", "true")));
                }
            };
            QuartzEventScheduler customScheduler = builder().jobDataBinder(binder).build();

            // when
            customScheduler.schedule(Duration.ZERO, "payload");

            // then
            EventMessage result = nextPublished().event();
            assertThat(result.payload()).isEqualTo("payload-bound");
            assertThat(result.metadata()).containsExactlyEntriesOf(Map.of("bound", "true"));
        }
    }

    @Nested
    class Scheduling {

        /**
         * The job is named after the identifier of the scheduled event, so scheduling the same event message twice
         * collides, as in Axon Framework 4.
         */
        @Test
        void schedulingTheSameEventMessageTwiceFails() {
            // given
            EventMessage scheduled = new GenericEventMessage(new MessageType("scheduled"), "payload");
            testSubject.schedule(Duration.ofMinutes(5), scheduled);

            // when / then
            assertThatThrownBy(() -> testSubject.schedule(Duration.ofMinutes(5), scheduled))
                    .isInstanceOf(SchedulingException.class);
        }

        @Test
        void schedulesInTheConfiguredGroup() throws SchedulerException {
            // when
            QuartzScheduleToken token = (QuartzScheduleToken) testSubject.schedule(Duration.ofMinutes(5), "payload");

            // then
            assertThat(token.getGroupIdentifier()).isEqualTo(GROUP_ID);
            assertThat(scheduler.checkExists(new JobKey(token.getJobIdentifier(), GROUP_ID))).isTrue();
        }
    }

    @Nested
    class Cancelling {

        @Test
        void aCancelledEventDoesNotFire() throws InterruptedException, SchedulerException {
            // given
            QuartzScheduleToken token = (QuartzScheduleToken) testSubject.schedule(CANCEL_WINDOW, "cancelled");

            // when
            testSubject.cancelSchedule(token);

            // then
            assertThat(scheduler.checkExists(new JobKey(token.getJobIdentifier(), GROUP_ID))).isFalse();
            assertThat(published.poll(CANCEL_WINDOW.multipliedBy(2).toMillis(), TimeUnit.MILLISECONDS)).isNull();
        }

        @Test
        void cancellingAnEventThatAlreadyFiredHasNoEffect() {
            // given
            ScheduleToken token = testSubject.schedule(Duration.ZERO, "fired");
            nextPublished();

            // when / then
            testSubject.cancelSchedule(token);
        }

        @Test
        void rejectsATokenOfAnotherScheduler() {
            // when / then
            assertThatThrownBy(() -> testSubject.cancelSchedule(new SimpleScheduleToken("other")))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Nested
    class Rescheduling {

        @Test
        void reschedulingWithADurationReplacesTheEvent() {
            // given
            ScheduleToken token = testSubject.schedule(CANCEL_WINDOW, "original");

            // when
            testSubject.reschedule(token, Duration.ofMillis(50), "replacement");

            // then
            assertThat(nextPublished().event().payload()).isEqualTo("replacement");
            // the original does not fire either, not even once its own trigger time has passed
            await().during(CANCEL_WINDOW.multipliedBy(2))
                   .atMost(CANCEL_WINDOW.multipliedBy(3))
                   .until(published::isEmpty);
        }

        @Test
        void reschedulingAtAnInstantReplacesTheEvent() {
            // given
            ScheduleToken token = testSubject.schedule(Instant.now().plus(CANCEL_WINDOW), "original");

            // when
            testSubject.reschedule(token, Instant.now().plusMillis(50), "replacement");

            // then
            assertThat(nextPublished().event().payload()).isEqualTo("replacement");
            // the original does not fire either, not even once its own trigger time has passed
            await().during(CANCEL_WINDOW.multipliedBy(2))
                   .atMost(CANCEL_WINDOW.multipliedBy(3))
                   .until(published::isEmpty);
        }
    }

    @Nested
    class Lifecycle {

        /**
         * Not every {@link Scheduler} implementation allows a repeated shutdown, so a repeated shutdown of the event
         * scheduler must not reach it again.
         */
        @Test
        void shutsDownTheSchedulerOnlyOnce() throws SchedulerException {
            // when
            testSubject.shutdown();
            testSubject.shutdown();

            // then
            verify(scheduler, times(1)).shutdown(true);
        }
    }

    @Nested
    class Building {

        @Test
        void validateNeedsTheScheduler() {
            // given
            QuartzEventScheduler.Builder builder = QuartzEventScheduler.builder()
                                                                       .converter(new JacksonConverter())
                                                                       .eventSink(eventBus)
                                                                       .unitOfWorkFactory(
                                                                               UnitOfWorkTestUtils.SIMPLE_FACTORY
                                                                       );

            // when / then
            assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void validateNeedsTheConverterWithoutAJobDataBinder() {
            // given
            QuartzEventScheduler.Builder builder = QuartzEventScheduler.builder()
                                                                       .scheduler(scheduler)
                                                                       .eventSink(eventBus)
                                                                       .unitOfWorkFactory(
                                                                               UnitOfWorkTestUtils.SIMPLE_FACTORY
                                                                       );

            // when / then
            assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void aJobDataBinderMakesTheConverterOptional() {
            // given
            EventJobDataBinder jobDataBinder =
                    new QuartzEventScheduler.DirectEventJobDataBinder(new JacksonConverter());
            QuartzEventScheduler.Builder builder = QuartzEventScheduler.builder()
                                                                       .scheduler(scheduler)
                                                                       .jobDataBinder(jobDataBinder)
                                                                       .eventSink(eventBus)
                                                                       .unitOfWorkFactory(
                                                                               UnitOfWorkTestUtils.SIMPLE_FACTORY
                                                                       );

            // when / then
            assertThatCode(builder::build).doesNotThrowAnyException();
        }

        @Test
        void validateNeedsTheEventSink() {
            // given
            QuartzEventScheduler.Builder builder = QuartzEventScheduler.builder()
                                                                       .scheduler(scheduler)
                                                                       .converter(new JacksonConverter())
                                                                       .unitOfWorkFactory(
                                                                               UnitOfWorkTestUtils.SIMPLE_FACTORY
                                                                       );

            // when / then
            assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
        }

        @Test
        void validateNeedsTheUnitOfWorkFactory() {
            // given
            QuartzEventScheduler.Builder builder = QuartzEventScheduler.builder()
                                                                       .scheduler(scheduler)
                                                                       .converter(new JacksonConverter())
                                                                       .eventSink(eventBus);

            // when / then
            assertThatThrownBy(builder::build).isInstanceOf(AxonConfigurationException.class);
        }

        @SuppressWarnings("DataFlowIssue")
        @Test
        void settingANullComponentThrows() {
            // given
            QuartzEventScheduler.Builder builder = QuartzEventScheduler.builder();

            // when / then
            assertThatThrownBy(() -> builder.scheduler(null)).isInstanceOf(AxonConfigurationException.class);
            assertThatThrownBy(() -> builder.converter(null)).isInstanceOf(AxonConfigurationException.class);
            assertThatThrownBy(() -> builder.eventSink(null)).isInstanceOf(AxonConfigurationException.class);
            assertThatThrownBy(() -> builder.unitOfWorkFactory(null))
                    .isInstanceOf(AxonConfigurationException.class);
            assertThatThrownBy(() -> builder.messageTypeResolver(null))
                    .isInstanceOf(AxonConfigurationException.class);
            assertThatThrownBy(() -> builder.jobDataBinder(null)).isInstanceOf(AxonConfigurationException.class);
        }
    }

    private Published nextPublished() {
        try {
            Published next = published.poll(FIRING_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertThat(next).as("an event fired within %s", FIRING_TIMEOUT).isNotNull();
            return next;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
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
}
