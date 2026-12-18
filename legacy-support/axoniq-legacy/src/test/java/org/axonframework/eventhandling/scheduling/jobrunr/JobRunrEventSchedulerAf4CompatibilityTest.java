/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.jobrunr;

import org.axonframework.common.util.AxonFramework4;
import org.axonframework.common.util.AxonFramework4.Flavor;
import org.axonframework.common.util.AxonFramework4.Payloads.CompatPayload;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.jobrunr.jobs.JobDetails;
import org.jobrunr.jobs.mappers.JobMapper;
import org.jobrunr.scheduling.JobScheduler;
import org.jobrunr.storage.InMemoryStorageProvider;
import org.jobrunr.utils.mapper.jackson3.Jackson3JsonMapper;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test class validating that Axon Framework 4.13.2 and Axon Framework 5 run each other's JobRunr jobs, for each
 * serializer an Axon Framework 4 application could have used. JobRunr stores the call of a {@code publish} method of
 * the scheduler, so a job recorded by one version is run by invoking the same method with the same arguments on the
 * other version's scheduler, as JobRunr's background job server does.
 *
 * @author Jakob Hatzl
 */
@SuppressWarnings("deprecation")
class JobRunrEventSchedulerAf4CompatibilityTest {

    private static final String AF4_SCHEDULER =
            "org.axonframework.eventhandling.scheduling.jobrunr.JobRunrEventScheduler";
    private static final String AF4_EVENT_MESSAGE = "org.axonframework.eventhandling.GenericEventMessage";
    private static final UUID METADATA_ID = UUID.fromString("0b9e4c4e-3c0c-4bd4-9a51-5bb1a4d1f2a7");
    private static final CompatPayload PAYLOAD = new CompatPayload("text", 3, Instant.parse("2026-10-06T10:15:30Z"));

    private static AxonFramework4 axonFramework4;

    private InMemoryStorageProvider storageProvider;
    private JobScheduler jobScheduler;

    @BeforeAll
    static void openAxonFramework4() throws IOException {
        axonFramework4 = new AxonFramework4();
    }

    @AfterAll
    static void closeAxonFramework4() throws IOException {
        axonFramework4.close();
    }

    @BeforeEach
    void setUp() {
        storageProvider = new InMemoryStorageProvider();
        storageProvider.setJobMapper(new JobMapper(new Jackson3JsonMapper()));
        jobScheduler = new JobScheduler(storageProvider);
    }

    @Nested
    class AxonFramework4JobsRunOnAxonFramework5 {

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void anEventMessageKeepsItsPayloadAndMetadata(Flavor flavor) {
            // given
            Map<String, Object> metadata = Map.of("text", "value", "count", 3, "id", METADATA_ID,
                                                  "nested", new LinkedHashMap<>(Map.of("key", "value")));
            Object af4Token = axonFramework4.call(af4Scheduler(flavor.axonFramework4Serializer(axonFramework4)),
                                                  "schedule",
                                                  Instant.now(),
                                                  axonFramework4.create(AF4_EVENT_MESSAGE, PAYLOAD, metadata));

            // when
            List<EventMessage> result = runOnAxonFramework5(flavor, details(af4Token));

            // then
            assertThat(result).singleElement().satisfies(event -> {
                assertThat(event.payload()).isEqualTo(PAYLOAD);
                assertThat(event.type()).isEqualTo(new MessageType(CompatPayload.class));
                assertThat(event.metadata()).containsExactlyInAnyOrderEntriesOf(
                        Map.of("text", "value", "count", "3", "id", METADATA_ID.toString(),
                               "nested", flavor.nestedMetadataValue())
                );
            });
        }

        @ParameterizedTest
        @MethodSource("org.axonframework.common.util.AxonFramework4#flavorsAndRawPayloads")
        void aPlainPayloadIsPublishedWithoutMetadata(Flavor flavor, Object payload) {
            // given
            Object af4Token = axonFramework4.call(af4Scheduler(flavor.axonFramework4Serializer(axonFramework4)),
                                                  "schedule",
                                                  Instant.now(),
                                                  payload);

            // when
            List<EventMessage> result = runOnAxonFramework5(flavor, details(af4Token));

            // then
            assertThat(result).singleElement().satisfies(event -> {
                assertThat(event.payload()).isEqualTo(payload);
                assertThat(event.metadata()).isEmpty();
            });
        }

        @Test
        void theJobTargetsTheSameClassAndMethodsOnBothVersions() {
            // given
            Object af4Token = axonFramework4.call(af4Scheduler(axonFramework4.jacksonSerializer()),
                                                  "schedule",
                                                  Instant.now(),
                                                  PAYLOAD);

            // when
            JobDetails result = details(af4Token);

            // then
            assertThat(result.getClassName()).isEqualTo(JobRunrEventScheduler.class.getName());
            assertThat(result.getMethodName()).isEqualTo("publish");
            assertThat(result.getJobParameterTypes()).containsExactly(String.class, String.class);
        }
    }

    @Nested
    class AxonFramework5JobsRunOnAxonFramework4 {

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void anEventMessageKeepsItsPayloadAndMetadata(Flavor flavor) {
            // given
            ScheduleToken token = af5Scheduler(flavor).schedule(
                    Instant.now(),
                    new GenericEventMessage(new MessageType(CompatPayload.class), PAYLOAD, Map.of("count", "3"))
            );

            // when
            List<Object> result = runOnAxonFramework4(flavor, details(token));

            // then
            assertThat(result).singleElement().satisfies(af4Event -> {
                assertThat(axonFramework4.call(af4Event, "getPayload")).isEqualTo(PAYLOAD);
                assertThat(((Map<?, ?>) axonFramework4.call(af4Event, "getMetaData")).get("count")).isEqualTo("3");
            });
        }

        @ParameterizedTest
        @MethodSource("org.axonframework.common.util.AxonFramework4#flavorsAndRawPayloads")
        void aPlainPayloadIsPublished(Flavor flavor, Object payload) {
            // given
            ScheduleToken token = af5Scheduler(flavor).schedule(Instant.now(), payload);

            // when
            List<Object> result = runOnAxonFramework4(flavor, details(token));

            // then
            assertThat(result).singleElement()
                              .satisfies(af4Event -> assertThat(axonFramework4.call(af4Event, "getPayload"))
                                      .isEqualTo(payload));
        }
    }

    private JobDetails details(Object token) {
        UUID jobIdentifier = token instanceof JobRunrScheduleToken af5Token
                ? af5Token.getJobIdentifier()
                : (UUID) axonFramework4.call(token, "getJobIdentifier");
        return storageProvider.getJobById(jobIdentifier).getJobDetails();
    }

    private List<EventMessage> runOnAxonFramework5(Flavor flavor, JobDetails details) {
        List<EventMessage> published = new CopyOnWriteArrayList<>();
        SimpleEventBus eventBus = new SimpleEventBus();
        eventBus.subscribe((events, context) -> {
            published.addAll(events);
            return CompletableFuture.completedFuture(null);
        });
        JobRunrEventScheduler scheduler = JobRunrEventScheduler.builder()
                                                               .jobScheduler(jobScheduler)
                                                               .converter(flavor.axonFramework5Converter())
                                                               .eventSink(eventBus)
                                                               .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY)
                                                               .build();
        try {
            Method method = JobRunrEventScheduler.class.getMethod(details.getMethodName(),
                                                                  details.getJobParameterTypes());
            method.invoke(scheduler, details.getJobParameterValues());
        } catch (InvocationTargetException e) {
            throw new IllegalStateException(e.getCause());
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
        return published;
    }

    private List<Object> runOnAxonFramework4(Flavor flavor, JobDetails details) {
        List<Object> published = new CopyOnWriteArrayList<>();
        Object af4EventBus = axonFramework4.call(
                axonFramework4.callStatic("org.axonframework.eventhandling.SimpleEventBus", "builder"), "build"
        );
        axonFramework4.call(af4EventBus, "subscribe", (Consumer<List<?>>) published::addAll);
        Object af4Scheduler = af4Scheduler(flavor.axonFramework4Serializer(axonFramework4), af4EventBus);
        axonFramework4.call(af4Scheduler, details.getMethodName(), details.getJobParameterValues());
        return published;
    }

    private JobRunrEventScheduler af5Scheduler(Flavor flavor) {
        return JobRunrEventScheduler.builder()
                                    .jobScheduler(jobScheduler)
                                    .converter(flavor.axonFramework5Converter())
                                    .eventSink(new SimpleEventBus())
                                    .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY)
                                    .build();
    }

    private Object af4Scheduler(Object serializer) {
        return af4Scheduler(serializer, axonFramework4.call(
                axonFramework4.callStatic("org.axonframework.eventhandling.SimpleEventBus", "builder"), "build"
        ));
    }

    private Object af4Scheduler(Object serializer, Object af4EventBus) {
        Object builder = axonFramework4.callStatic(AF4_SCHEDULER, "builder");
        axonFramework4.call(builder, "jobScheduler", jobScheduler);
        axonFramework4.call(builder, "serializer", serializer);
        axonFramework4.call(builder, "eventBus", af4EventBus);
        return axonFramework4.call(builder, "build");
    }
}
