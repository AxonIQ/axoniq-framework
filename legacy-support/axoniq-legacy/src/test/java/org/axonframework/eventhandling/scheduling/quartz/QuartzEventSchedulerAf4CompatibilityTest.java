/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.quartz;

import com.thoughtworks.xstream.XStream;
import org.axonframework.common.util.AxonFramework4;
import org.axonframework.common.util.AxonFramework4.Flavor;
import org.axonframework.common.util.AxonFramework4.Payloads.CompatPayload;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.conversion.xstream.XStreamConverter;
import org.axonframework.eventhandling.scheduling.quartz.EventJobDataBinder.ScheduledEvent;
import org.axonframework.eventhandling.scheduling.quartz.QuartzEventScheduler.DirectEventJobDataBinder;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.hsqldb.jdbc.JDBCDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.quartz.JobDataMap;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.impl.StdSchedulerFactory;
import org.quartz.utils.ConnectionProvider;
import org.quartz.utils.DBConnectionManager;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test class validating that Axon Framework 4.13.2 and Axon Framework 5 read each other's Quartz job data, for each
 * serializer an Axon Framework 4 application could have used, and fire each other's events from a shared Quartz job
 * store.
 *
 * @author Jakob Hatzl
 */
@SuppressWarnings("deprecation")
class QuartzEventSchedulerAf4CompatibilityTest {

    private static final String AF4_SCHEDULER =
            "org.axonframework.eventhandling.scheduling.quartz.QuartzEventScheduler";
    private static final String AF4_BINDER = AF4_SCHEDULER + "$DirectEventJobDataBinder";
    private static final String AF4_EVENT_MESSAGE = "org.axonframework.eventhandling.GenericEventMessage";
    private static final String AF4_EVENT_BUS = "org.axonframework.eventhandling.SimpleEventBus";
    private static final CompatPayload PAYLOAD = new CompatPayload("text", 3, Instant.parse("2026-10-06T10:15:30Z"));
    private static final UUID METADATA_ID = UUID.fromString("0b9e4c4e-3c0c-4bd4-9a51-5bb1a4d1f2a7");
    private static final Duration FIRING_TIMEOUT = Duration.ofSeconds(10);
    private static final String QUARTZ_HSQLDB_TABLES = "/org/quartz/impl/jdbcjobstore/tables_hsqldb.sql";

    private static AxonFramework4 axonFramework4;

    @BeforeAll
    static void openAxonFramework4() throws IOException {
        axonFramework4 = new AxonFramework4();
    }

    @AfterAll
    static void closeAxonFramework4() throws IOException {
        axonFramework4.close();
    }

    @Nested
    class AxonFramework4JobDataReadByAxonFramework5 {

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void anEventMessageKeepsItsPayloadAndMetadata(Flavor flavor) {
            // given
            Map<String, Object> metadata = Map.of("text", "value", "count", 3, "flag", true, "id", METADATA_ID,
                                                  "nested", new LinkedHashMap<>(Map.of("key", "value")));
            JobDataMap jobData = af4ToJobData(flavor.axonFramework4Serializer(axonFramework4),
                                              axonFramework4.create(AF4_EVENT_MESSAGE, PAYLOAD, metadata));

            // when
            ScheduledEvent result = new DirectEventJobDataBinder(flavor.axonFramework5Converter()).fromJobData(jobData);

            // then
            assertThat(result.payload()).isEqualTo(PAYLOAD);
            assertThat(result.metadata()).containsExactlyInAnyOrderEntriesOf(
                    Map.of("text", "value", "count", "3", "flag", "true", "id", METADATA_ID.toString(),
                           "nested", flavor.nestedMetadataValue())
            );
        }

        @ParameterizedTest
        @MethodSource("org.axonframework.common.util.AxonFramework4#flavorsAndRawPayloads")
        void aStringOrBytesPayloadIsRead(Flavor flavor, Object payload) {
            // given
            JobDataMap jobData = af4ToJobData(flavor.axonFramework4Serializer(axonFramework4),
                                              axonFramework4.create(AF4_EVENT_MESSAGE, payload, Map.of()));

            // when
            ScheduledEvent result = new DirectEventJobDataBinder(flavor.axonFramework5Converter()).fromJobData(jobData);

            // then
            assertThat(result.payload()).isEqualTo(payload);
        }

        /**
         * Axon Framework 4 stores an aliased payload class under its alias, which Axon Framework 5 resolves through
         * the same alias on the {@link XStream} instance of its {@link XStreamConverter}.
         */
        @Test
        @SuppressWarnings("removal")
        void anAliasedPayloadIsReadThroughTheSameAlias() {
            // given
            XStream af4XStream = new XStream();
            af4XStream.alias("compatPayload", CompatPayload.class);
            XStream af5XStream = new XStream();
            af5XStream.alias("compatPayload", CompatPayload.class);
            JobDataMap jobData = af4ToJobData(axonFramework4.xStreamSerializer(af4XStream),
                                              axonFramework4.create(AF4_EVENT_MESSAGE, PAYLOAD, Map.of()));

            // when
            ScheduledEvent result = new DirectEventJobDataBinder(new XStreamConverter(af5XStream)).fromJobData(jobData);

            // then
            assertThat(jobData.get(DirectEventJobDataBinder.MESSAGE_TYPE)).isEqualTo("compatPayload");
            assertThat(result.payload()).isEqualTo(PAYLOAD);
        }
    }

    @Nested
    class AxonFramework5JobDataReadByAxonFramework4 {

        @ParameterizedTest
        @EnumSource(Flavor.class)
        void anEventMessageKeepsItsPayloadAndMetadata(Flavor flavor) {
            // given
            EventMessage event = EventTestUtils.asEventMessage(PAYLOAD)
                                               .withMetadata(Metadata.from(Map.of("count", "3")));
            JobDataMap jobData = new DirectEventJobDataBinder(flavor.axonFramework5Converter()).toJobData(event);

            // when
            Object result = af4FromJobData(flavor.axonFramework4Serializer(axonFramework4), jobData);

            // then
            assertThat(axonFramework4.call(result, "getIdentifier")).isEqualTo(event.identifier());
            assertThat(axonFramework4.call(result, "getTimestamp")).isEqualTo(event.timestamp());
            assertThat(axonFramework4.call(result, "getPayload")).isEqualTo(PAYLOAD);
            assertThat(((Map<?, ?>) axonFramework4.call(result, "getMetaData")).get("count")).isEqualTo("3");
        }

        @ParameterizedTest
        @MethodSource("org.axonframework.common.util.AxonFramework4#flavorsAndRawPayloads")
        void aStringOrBytesPayloadIsRead(Flavor flavor, Object payload) {
            // given
            JobDataMap jobData = new DirectEventJobDataBinder(flavor.axonFramework5Converter())
                    .toJobData(EventTestUtils.asEventMessage(payload));

            // when
            Object result = af4FromJobData(flavor.axonFramework4Serializer(axonFramework4), jobData);

            // then
            assertThat(axonFramework4.call(result, "getPayload")).isEqualTo(payload);
        }
    }

    /**
     * Each version schedules into a JDBC job store, and the other version's node fires the job from it. A Quartz node
     * instantiates the job class by its stored name, {@code FireEventJob}, and finds its job data binder and event
     * publisher in its own {@code SchedulerContext}, which the event scheduler of that node fills.
     */
    @Nested
    class SharedJobStore {

        private String schedulerName;
        private String dataSourceName;

        @BeforeEach
        void createJobStore() throws SQLException, IOException {
            String id = UUID.randomUUID().toString();
            schedulerName = "QuartzEventSchedulerAf4CompatibilityTest-" + id;
            dataSourceName = "quartzJobStore-" + id;
            JDBCDataSource dataSource = new JDBCDataSource();
            dataSource.setUrl("jdbc:hsqldb:mem:" + dataSourceName);
            dataSource.setUser("sa");
            createTables(dataSource);
            DBConnectionManager.getInstance().addConnectionProvider(dataSourceName, new ConnectionProvider() {
                @Override
                public Connection getConnection() throws SQLException {
                    return dataSource.getConnection();
                }

                @Override
                public void shutdown() {
                }

                @Override
                public void initialize() {
                }
            });
        }

        @Test
        void anEventAxonFramework4ScheduledFiresOnAxonFramework5() throws SchedulerException, InterruptedException {
            // given
            Scheduler af4Node = node(axonFramework4.classLoader());
            Object af4Event = axonFramework4.create(AF4_EVENT_MESSAGE, PAYLOAD, Map.of("count", 3));
            axonFramework4.call(af4EventScheduler(af4Node, af4EventBus()), "schedule", Instant.now(), af4Event);
            af4Node.shutdown();
            BlockingQueue<EventMessage> published = new LinkedBlockingQueue<>();
            SimpleEventBus eventBus = new SimpleEventBus();
            eventBus.subscribe((events, context) -> {
                published.addAll(events);
                return CompletableFuture.completedFuture(null);
            });
            Scheduler af5Node = node(QuartzEventSchedulerAf4CompatibilityTest.class.getClassLoader());
            af5EventScheduler(af5Node, eventBus);

            // when
            af5Node.start();

            // then
            try {
                EventMessage result = published.poll(FIRING_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                assertThat(result).isNotNull();
                assertThat(result.payload()).isEqualTo(PAYLOAD);
                assertThat(result.type()).isEqualTo(new MessageType(CompatPayload.class));
                assertThat(result.metadata()).containsExactlyEntriesOf(Map.of("count", "3"));
            } finally {
                af5Node.shutdown(true);
            }
        }

        @Test
        void anEventAxonFramework5ScheduledFiresOnAxonFramework4() throws SchedulerException, InterruptedException {
            // given
            Scheduler af5Node = node(QuartzEventSchedulerAf4CompatibilityTest.class.getClassLoader());
            af5EventScheduler(af5Node, new SimpleEventBus()).schedule(
                    Instant.now(),
                    new GenericEventMessage(new MessageType(CompatPayload.class), PAYLOAD, Map.of("count", "3"))
            );
            af5Node.shutdown();
            BlockingQueue<Object> published = new LinkedBlockingQueue<>();
            Object af4EventBus = af4EventBus();
            axonFramework4.call(af4EventBus, "subscribe", (Consumer<List<?>>) published::addAll);
            Scheduler af4Node = node(axonFramework4.classLoader());
            af4EventScheduler(af4Node, af4EventBus);

            // when
            af4Node.start();

            // then
            try {
                Object result = published.poll(FIRING_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                assertThat(result).isNotNull();
                assertThat(axonFramework4.call(result, "getPayload")).isEqualTo(PAYLOAD);
                assertThat(((Map<?, ?>) axonFramework4.call(result, "getMetaData")).get("count")).isEqualTo("3");
            } finally {
                af4Node.shutdown(true);
            }
        }

        /**
         * Creates a Quartz node on the shared job store. The node loads the stored job classes through the given class
         * loader, so that an Axon Framework 4 node instantiates Axon Framework 4's {@code FireEventJob}.
         */
        private Scheduler node(ClassLoader classLoader) throws SchedulerException {
            Properties properties = new Properties();
            properties.setProperty(StdSchedulerFactory.PROP_SCHED_INSTANCE_NAME, schedulerName);
            properties.setProperty(StdSchedulerFactory.PROP_SCHED_CLASS_LOAD_HELPER_CLASS,
                                   "org.quartz.simpl.InitThreadContextClassLoadHelper");
            properties.setProperty("org.quartz.threadPool.threadCount", "2");
            properties.setProperty("org.quartz.jobStore.class", "org.quartz.impl.jdbcjobstore.JobStoreTX");
            properties.setProperty("org.quartz.jobStore.driverDelegateClass",
                                   "org.quartz.impl.jdbcjobstore.HSQLDBDelegate");
            properties.setProperty("org.quartz.jobStore.dataSource", dataSourceName);
            Thread thread = Thread.currentThread();
            ClassLoader original = thread.getContextClassLoader();
            thread.setContextClassLoader(classLoader);
            try {
                return new StdSchedulerFactory(properties).getScheduler();
            } finally {
                thread.setContextClassLoader(original);
            }
        }

        private QuartzEventScheduler af5EventScheduler(Scheduler scheduler, SimpleEventBus eventBus) {
            return QuartzEventScheduler.builder()
                                       .scheduler(scheduler)
                                       .converter(new JacksonConverter())
                                       .eventSink(eventBus)
                                       .unitOfWorkFactory(UnitOfWorkTestUtils.SIMPLE_FACTORY)
                                       .build();
        }

        private Object af4EventScheduler(Scheduler scheduler, Object af4EventBus) {
            Object builder = axonFramework4.callStatic(AF4_SCHEDULER, "builder");
            axonFramework4.call(builder, "scheduler", scheduler);
            axonFramework4.call(builder, "serializer", axonFramework4.jacksonSerializer());
            axonFramework4.call(builder, "eventBus", af4EventBus);
            return axonFramework4.call(builder, "build");
        }

        private static Object af4EventBus() {
            return axonFramework4.call(axonFramework4.callStatic(AF4_EVENT_BUS, "builder"), "build");
        }

        private static void createTables(JDBCDataSource dataSource) throws SQLException, IOException {
            String ddl;
            try (InputStream in = Scheduler.class.getResourceAsStream(QUARTZ_HSQLDB_TABLES)) {
                ddl = new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
            try (Connection connection = dataSource.getConnection();
                 Statement statement = connection.createStatement()) {
                for (String sql : ddl.replaceAll("(?m)^--.*$", "").split(";")) {
                    if (!sql.isBlank()) {
                        statement.execute(sql);
                    }
                }
            }
        }
    }

    private static JobDataMap af4ToJobData(Object serializer, Object af4Event) {
        return (JobDataMap) axonFramework4.call(axonFramework4.create(AF4_BINDER, serializer), "toJobData", af4Event);
    }

    private static Object af4FromJobData(Object serializer, JobDataMap jobData) {
        return axonFramework4.call(axonFramework4.create(AF4_BINDER, serializer), "fromJobData", jobData);
    }
}
