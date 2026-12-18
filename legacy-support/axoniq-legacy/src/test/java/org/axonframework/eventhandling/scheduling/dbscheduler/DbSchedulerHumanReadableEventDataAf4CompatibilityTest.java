/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.dbscheduler;

import com.github.kagkarlsson.scheduler.Scheduler;
import com.github.kagkarlsson.scheduler.SchedulerBuilder;
import com.github.kagkarlsson.scheduler.serializer.Serializer;
import com.github.kagkarlsson.scheduler.task.Task;
import org.axonframework.common.util.AxonFramework4;
import org.axonframework.common.util.AxonFramework4.Flavor;
import org.axonframework.common.util.AxonFramework4.Payloads.CompatPayload;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.StoredEventConverter;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.hsqldb.jdbc.JDBCDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.io.ObjectStreamClass;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.axonframework.common.util.DbSchedulerTestUtil.reCreateTable;

/**
 * Test class validating that Axon Framework 4.13.2 and Axon Framework 5 read each other's
 * {@link DbSchedulerHumanReadableEventData}, for each serializer an Axon Framework 4 application could have used, and fire
 * each other's events from a shared db-scheduler table.
 *
 * @author Jakob Hatzl
 */
@SuppressWarnings("deprecation")
class DbSchedulerHumanReadableEventDataAf4CompatibilityTest {

    private static final String AF4_SCHEDULER =
            "org.axonframework.eventhandling.scheduling.dbscheduler.DbSchedulerEventScheduler";
    private static final String AF4_EVENT_MESSAGE = "org.axonframework.eventhandling.GenericEventMessage";
    private static final UUID METADATA_ID = UUID.fromString("0b9e4c4e-3c0c-4bd4-9a51-5bb1a4d1f2a7");
    private static final CompatPayload PAYLOAD = new CompatPayload("text", 3, Instant.parse("2026-10-06T10:15:30Z"));
    private static final Duration FIRING_TIMEOUT = Duration.ofSeconds(5);

    private static AxonFramework4 axonFramework4;

    private JDBCDataSource dataSource;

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
        dataSource = new JDBCDataSource();
        dataSource.setUrl("jdbc:hsqldb:mem:humanReadableEventDataAf4CompatibilityTest");
        dataSource.setUser("sa");
        reCreateTable(dataSource);
    }

    @Test
    void hasTheSerialVersionUidOfTheAxonFramework4Class() {
        // given
        Class<?> af4Class = axonFramework4.type(DbSchedulerHumanReadableEventData.class.getName());

        // when
        long result = ObjectStreamClass.lookup(DbSchedulerHumanReadableEventData.class).getSerialVersionUID();

        // then
        assertThat(af4Class).isNotSameAs(DbSchedulerHumanReadableEventData.class);
        assertThat(result).isEqualTo(ObjectStreamClass.lookup(af4Class).getSerialVersionUID());
    }

    @Nested
    class AxonFramework4DataReadByAxonFramework5 {

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void anEventMessageKeepsItsPayloadAndMetadata(Flavor flavor) {
            // given
            Map<String, Object> metadata = Map.of("text", "value", "count", 3, "id", METADATA_ID,
                                                  "nested", new LinkedHashMap<>(Map.of("key", "value")));
            Object af4Data = axonFramework4.call(af4Scheduler(flavor.axonFramework4Serializer(axonFramework4)),
                                                 "humanReadableDataFromEvent",
                                                 axonFramework4.create(AF4_EVENT_MESSAGE, PAYLOAD, metadata));
            StoredEventConverter converter = new StoredEventConverter(flavor.axonFramework5Converter());

            // when
            DbSchedulerHumanReadableEventData result = (DbSchedulerHumanReadableEventData)
                    AxonFramework4.javaDeserializeAsAxonFramework5(AxonFramework4.javaSerialize(af4Data));

            // then
            assertThat(result.payload(converter)).isEqualTo(PAYLOAD);
            assertThat(result.metadata(converter)).containsExactlyInAnyOrderEntriesOf(
                    Map.of("text", "value", "count", "3", "id", METADATA_ID.toString(),
                           "nested", flavor.nestedMetadataValue())
            );
        }

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void aPlainPayloadHasNoMetadata(Flavor flavor) {
            // given
            Object af4Data = axonFramework4.call(af4Scheduler(flavor.axonFramework4Serializer(axonFramework4)),
                                                 "humanReadableDataFromObject",
                                                 PAYLOAD);
            StoredEventConverter converter = new StoredEventConverter(flavor.axonFramework5Converter());

            // when
            DbSchedulerHumanReadableEventData result = (DbSchedulerHumanReadableEventData)
                    AxonFramework4.javaDeserializeAsAxonFramework5(AxonFramework4.javaSerialize(af4Data));

            // then
            assertThat(result.getSerializedMetadata()).isNull();
            assertThat(result.payload(converter)).isEqualTo(PAYLOAD);
            assertThat(result.metadata(converter)).isEmpty();
        }

        @ParameterizedTest
        @MethodSource("org.axonframework.common.util.AxonFramework4#flavorsAndRawPayloads")
        void aStringOrBytesPayloadIsRead(Flavor flavor, Object payload) {
            // given
            Object af4Data = axonFramework4.call(af4Scheduler(flavor.axonFramework4Serializer(axonFramework4)),
                                                 "humanReadableDataFromObject",
                                                 payload);
            StoredEventConverter converter = new StoredEventConverter(flavor.axonFramework5Converter());

            // when
            DbSchedulerHumanReadableEventData result = (DbSchedulerHumanReadableEventData)
                    AxonFramework4.javaDeserializeAsAxonFramework5(AxonFramework4.javaSerialize(af4Data));

            // then
            assertThat(result.payload(converter)).isEqualTo(payload);
        }
    }

    @Nested
    class AxonFramework5DataReadByAxonFramework4 {

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void anEventMessageKeepsItsPayloadAndMetadata(Flavor flavor) {
            // given
            EventMessage event = new GenericEventMessage(new MessageType(CompatPayload.class),
                                                         PAYLOAD,
                                                         Map.of("count", "3"));
            DbSchedulerHumanReadableEventData data = DbSchedulerHumanReadableEventData.serialized(
                    event, new StoredEventConverter(flavor.axonFramework5Converter())
            );
            Object af4Scheduler = af4Scheduler(flavor.axonFramework4Serializer(axonFramework4));

            // when
            Object af4Data = axonFramework4.javaDeserializeAsAxonFramework4(AxonFramework4.javaSerialize(data));
            Object af4Event = axonFramework4.call(af4Scheduler, "fromDbSchedulerEventData", af4Data);

            // then
            assertThat(axonFramework4.call(af4Event, "getPayload")).isEqualTo(PAYLOAD);
            assertThat(((Map<?, ?>) axonFramework4.call(af4Event, "getMetaData")).get("count")).isEqualTo("3");
        }

        @ParameterizedTest
        @MethodSource("org.axonframework.common.util.AxonFramework4#flavorsAndRawPayloads")
        void aStringOrBytesPayloadIsRead(Flavor flavor, Object payload) {
            // given
            DbSchedulerHumanReadableEventData data = DbSchedulerHumanReadableEventData.serialized(
                    payload, new StoredEventConverter(flavor.axonFramework5Converter())
            );
            Object af4Scheduler = af4Scheduler(flavor.axonFramework4Serializer(axonFramework4));

            // when
            Object af4Data = axonFramework4.javaDeserializeAsAxonFramework4(AxonFramework4.javaSerialize(data));
            Object af4Event = axonFramework4.call(af4Scheduler, "fromDbSchedulerEventData", af4Data);

            // then
            assertThat(axonFramework4.call(af4Event, "getPayload")).isEqualTo(payload);
        }
    }

    @Nested
    class SharedTable {

        /**
         * db-scheduler deletes all executions of a task no node knows once they are unresolved for long enough, so an
         * Axon Framework 5 node has to know and fire the task of the events Axon Framework 4 scheduled.
         */
        @Test
        void anEventAxonFramework4ScheduledFiresOnAxonFramework5() throws InterruptedException {
            // given
            Object af4Serializer = axonFramework4.jacksonSerializer();
            axonFramework4.call(af4Scheduler(af4Serializer), "schedule", Instant.now(), PAYLOAD);
            BlockingQueue<EventMessage> published = new LinkedBlockingQueue<>();
            SimpleEventBus eventBus = new SimpleEventBus();
            eventBus.subscribe((events, context) -> {
                published.addAll(events);
                return CompletableFuture.completedFuture(null);
            });
            DbSchedulerEventSchedulerSupplier supplier = new DbSchedulerEventSchedulerSupplier();
            Scheduler scheduler = scheduler(DbSchedulerEventScheduler.humanReadableTask(supplier),
                                            Serializer.DEFAULT_JAVA_SERIALIZER);
            supplier.set(DbSchedulerEventScheduler.builder()
                                                  .scheduler(scheduler)
                                                  .converter(new JacksonConverter())
                                                  .eventSink(eventBus)
                                                  .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY)
                                                  .useBinaryPojo(false)
                                                  .build());

            // when
            scheduler.start();

            // then
            try {
                EventMessage result = published.poll(FIRING_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                assertThat(result).isNotNull();
                assertThat(result.payload()).isEqualTo(PAYLOAD);
                assertThat(result.type()).isEqualTo(new MessageType(CompatPayload.class));
            } finally {
                scheduler.stop();
            }
        }

        @Test
        void anEventAxonFramework5ScheduledFiresOnAxonFramework4() throws InterruptedException {
            // given
            Scheduler af5Scheduler = scheduler(DbSchedulerEventScheduler.humanReadableTask(() -> null),
                                               Serializer.DEFAULT_JAVA_SERIALIZER);
            DbSchedulerEventScheduler.builder()
                                     .scheduler(af5Scheduler)
                                     .converter(new JacksonConverter())
                                     .eventSink(new SimpleEventBus())
                                     .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY)
                                     .useBinaryPojo(false)
                                     .build()
                                     .schedule(Instant.now(), PAYLOAD);
            BlockingQueue<Object> published = new LinkedBlockingQueue<>();
            Object af4EventBus = axonFramework4.call(
                    axonFramework4.callStatic("org.axonframework.eventhandling.SimpleEventBus", "builder"), "build"
            );
            axonFramework4.call(af4EventBus, "subscribe", (Consumer<List<?>>) published::addAll);
            Object af4Supplier =
                    axonFramework4.create(AF4_SCHEDULER.replace("EventScheduler", "EventSchedulerSupplier"));
            Task<?> af4Task = (Task<?>) axonFramework4.callStatic(AF4_SCHEDULER, "humanReadableTask", af4Supplier);
            Scheduler af4DbScheduler = scheduler(af4Task, axonFramework4Serializer());
            Object af4Builder = axonFramework4.callStatic(AF4_SCHEDULER, "builder");
            axonFramework4.call(af4Builder, "scheduler", af4DbScheduler);
            axonFramework4.call(af4Builder, "serializer", axonFramework4.jacksonSerializer());
            axonFramework4.call(af4Builder, "eventBus", af4EventBus);
            axonFramework4.call(af4Builder, "useBinaryPojo", false);
            axonFramework4.call(af4Supplier, "set", axonFramework4.call(af4Builder, "build"));

            // when
            af4DbScheduler.start();

            // then
            try {
                Object result = published.poll(FIRING_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                assertThat(result).isNotNull();
                assertThat(axonFramework4.call(result, "getPayload")).isEqualTo(PAYLOAD);
            } finally {
                af4DbScheduler.stop();
            }
        }
    }

    /**
     * Creates Axon Framework 4's {@code DbSchedulerEventScheduler} on a scheduler that is never started, to convert
     * events with it.
     */
    private Object af4Scheduler(Object serializer) {
        Object builder = axonFramework4.callStatic(AF4_SCHEDULER, "builder");
        axonFramework4.call(builder,
                            "scheduler",
                            scheduler(DbSchedulerEventScheduler.humanReadableTask(() -> null),
                                      Serializer.DEFAULT_JAVA_SERIALIZER));
        axonFramework4.call(builder, "serializer", serializer);
        axonFramework4.call(builder, "useBinaryPojo", false);
        axonFramework4.call(builder,
                            "eventBus",
                            axonFramework4.call(axonFramework4.callStatic(
                                    "org.axonframework.eventhandling.SimpleEventBus", "builder"
                            ), "build"));
        return axonFramework4.call(builder, "build");
    }

    private Scheduler scheduler(Task<?> task, Serializer serializer) {
        return new SchedulerBuilder(dataSource, List.of(task)).serializer(serializer)
                                                              .threads(2)
                                                              .pollingInterval(Duration.ofMillis(50))
                                                              .build();
    }

    /**
     * A db-scheduler {@link Serializer} reading task data as an Axon Framework 4 node does, with Axon Framework 4's
     * classes.
     */
    private static Serializer axonFramework4Serializer() {
        return new Serializer() {
            @Override
            public byte[] serialize(Object data) {
                return AxonFramework4.javaSerialize(data);
            }

            @Override
            public <T> T deserialize(Class<T> clazz, byte[] serializedData) {
                return clazz.cast(axonFramework4.javaDeserializeAsAxonFramework4(serializedData));
            }
        };
    }
}
