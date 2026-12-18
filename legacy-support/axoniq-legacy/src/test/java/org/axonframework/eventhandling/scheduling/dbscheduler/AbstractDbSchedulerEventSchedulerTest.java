/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.dbscheduler;

import com.github.kagkarlsson.scheduler.ScheduledExecution;
import com.github.kagkarlsson.scheduler.Scheduler;
import com.github.kagkarlsson.scheduler.exceptions.TaskInstanceNotFoundException;
import com.github.kagkarlsson.scheduler.task.Task;
import com.github.kagkarlsson.scheduler.task.TaskInstance;
import com.github.kagkarlsson.scheduler.task.TaskInstanceId;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.axonframework.eventhandling.scheduling.java.SimpleScheduleToken;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.annotation.AnnotationMessageTypeResolver;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.axonframework.messaging.eventhandling.annotation.Event;
import org.hsqldb.jdbc.JDBCDataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.axonframework.common.util.DbSchedulerTestUtil.getScheduler;
import static org.axonframework.common.util.DbSchedulerTestUtil.reCreateTable;

/**
 * Test class validating the {@link DbSchedulerEventScheduler} on an in-memory database, for both forms of the stored
 * event data.
 *
 * @author Gerard Klijs
 * @author Jakob Hatzl
 */
@SuppressWarnings("deprecation")
abstract class AbstractDbSchedulerEventSchedulerTest {

    /**
     * The delay of an event a test cancels or replaces before it fires, long enough that a slow test thread still gets
     * to it first.
     */
    private static final Duration CANCEL_WINDOW = Duration.ofMillis(500);
    private static final Duration FIRING_TIMEOUT = Duration.ofSeconds(5);

    private final BlockingQueue<Published> published = new LinkedBlockingQueue<>();
    private final DbSchedulerEventSchedulerSupplier supplier = new DbSchedulerEventSchedulerSupplier();
    private Scheduler scheduler;
    private SimpleEventBus eventBus;
    private DbSchedulerEventScheduler testSubject;

    /**
     * Returns the task matching the form of the stored event data under test.
     *
     * @param eventSchedulerSupplier the supplier of the event scheduler firing the events
     * @return the task firing the events
     */
    abstract Task<?> task(Supplier<DbSchedulerEventScheduler> eventSchedulerSupplier);

    /**
     * Returns whether the stored event data under test is the binary form.
     *
     * @return {@code true} for the binary form, {@code false} for the human-readable form
     */
    abstract boolean useBinaryPojo();

    /**
     * Creates a task instance holding an event in the stored form under test, as Axon Framework 4 would have stored
     * it: the given JSON payload under the given payload class, without metadata.
     *
     * @param id           the identifier of the task instance
     * @param payload      the stored JSON payload
     * @param payloadClass the stored payload class name
     * @return the task instance
     */
    abstract TaskInstance<?> storedEvent(String id, String payload, String payloadClass);

    @BeforeEach
    void setUp() {
        JDBCDataSource dataSource = new JDBCDataSource();
        dataSource.setUrl("jdbc:hsqldb:mem:dbSchedulerEventSchedulerTest");
        dataSource.setUser("sa");
        reCreateTable(dataSource);
        scheduler = getScheduler(dataSource, task(supplier));
        eventBus = new SimpleEventBus();
        eventBus.subscribe((events, context) -> {
            events.forEach(event -> published.add(new Published(event, context)));
            return CompletableFuture.completedFuture(null);
        });
        testSubject = builder().eventSink(eventBus).build();
        supplier.set(testSubject);
        scheduler.start();
    }

    @AfterEach
    void tearDown() {
        scheduler.stop();
    }

    private DbSchedulerEventScheduler.Builder builder() {
        return DbSchedulerEventScheduler.builder()
                                        .scheduler(scheduler)
                                        .converter(new JacksonConverter())
                                        .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY)
                                        .useBinaryPojo(useBinaryPojo());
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
            testSubject.schedule(Instant.now(), scheduled);

            // then
            EventMessage result = nextPublished().event();
            assertThat(result.payload()).isEqualTo(new ScheduledPayload("text"));
            assertThat(result.metadata()).containsExactlyEntriesOf(Map.of("key", "value"));
            assertThat(result.identifier()).isNotEqualTo(scheduled.identifier());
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

        @Test
        void publishesAnEventScheduledInThePast() {
            // when
            testSubject.schedule(Duration.ofSeconds(-10), "late");

            // then
            assertThat(nextPublished().event().payload()).isEqualTo("late");
        }

        @Test
        void aStoredEventWhosePayloadClassCannotBeLoadedIsNotPublishedButKeptForARetry() {
            // given
            String id = "unknown-payload";

            // when
            scheduler.schedule(storedEvent(id, "{}", "com.example.RemovedEvent"), Instant.now());

            // then
            await().atMost(FIRING_TIMEOUT)
                   .untilAsserted(() -> assertThat(execution(id))
                           .hasValueSatisfying(execution -> assertThat(execution.getConsecutiveFailures())
                                   .isGreaterThanOrEqualTo(1)));
            assertThat(published).isEmpty();
        }

        @Test
        void anEventIsNotPublishedButKeptForARetryWhileNoEventSchedulerIsSupplied() {
            // given
            DbSchedulerEventSchedulerSupplier emptySupplier = new DbSchedulerEventSchedulerSupplier();
            scheduler.stop();
            JDBCDataSource dataSource = new JDBCDataSource();
            dataSource.setUrl("jdbc:hsqldb:mem:dbSchedulerEventSchedulerTest");
            dataSource.setUser("sa");
            scheduler = getScheduler(dataSource, task(emptySupplier));
            scheduler.start();
            String id = "not-supplied";

            // when
            scheduler.schedule(storedEvent(id, "\"payload\"", String.class.getName()), Instant.now());

            // then
            await().atMost(FIRING_TIMEOUT)
                   .untilAsserted(() -> assertThat(execution(id))
                           .hasValueSatisfying(execution -> assertThat(execution.getConsecutiveFailures())
                                   .isGreaterThanOrEqualTo(1)));
            assertThat(published).isEmpty();
        }
    }

    @Nested
    class Cancelling {

        @Test
        void aCancelledEventDoesNotFire() throws InterruptedException {
            // given
            ScheduleToken token = testSubject.schedule(CANCEL_WINDOW, "cancelled");

            // when
            testSubject.cancelSchedule(token);

            // then
            assertThat(published.poll(CANCEL_WINDOW.multipliedBy(2).toMillis(), TimeUnit.MILLISECONDS)).isNull();
        }

        @Test
        void cancellingAnEventThatAlreadyFiredFailsAsInAxonFramework4() {
            // given
            ScheduleToken token = testSubject.schedule(Duration.ZERO, "fired");
            nextPublished();

            // when / then
            await().atMost(FIRING_TIMEOUT).untilAsserted(
                    () -> assertThatThrownBy(() -> testSubject.cancelSchedule(token))
                            .isInstanceOf(TaskInstanceNotFoundException.class)
            );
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

        @Test
        void shutdownStopsTheScheduler() {
            // when
            testSubject.shutdown();

            // then
            assertThat(scheduler.getSchedulerState().isShuttingDown()).isTrue();
        }

        @Test
        void shutdownLeavesTheSchedulerRunningWithoutStopScheduler() {
            // given
            DbSchedulerEventScheduler eventScheduler = builder().eventSink(eventBus)
                                                                .stopScheduler(false)
                                                                .build();

            // when
            eventScheduler.shutdown();

            // then
            assertThat(scheduler.getSchedulerState().isShuttingDown()).isFalse();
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

    private Optional<ScheduledExecution<Object>> execution(String id) {
        return scheduler.getScheduledExecution(TaskInstanceId.of(DbSchedulerScheduleToken.TASK_NAME, id));
    }

    private record Published(EventMessage event, @Nullable ProcessingContext context) {

    }

    record ScheduledPayload(String text) {

    }

    @Event(name = "named-payload")
    record NamedPayload(String text) {

    }
}
