/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.common;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.test.appender.ListAppender;
import org.apache.logging.log4j.message.Message;
import org.junit.jupiter.api.*;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

import static org.apache.kafka.clients.consumer.ConsumerConfig.*;
import static org.assertj.core.api.Assertions.assertThat;

class ConsumerSettingsTest {

    private static final String BOOTSTRAP = "kafka:9092";

    @Nested
    class ForStreaming {

        @Test
        void keepsTheConfiguredProperties() {
            // when
            Map<String, Object> settings = ConsumerSettings.forStreaming(Map.of(BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP));

            // then
            assertThat(settings).containsEntry(BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP);
        }

        @Test
        void joinsNoGroupCommitsNothingAndResetsNoOffsets() {
            // given
            Map<String, Object> properties = Map.of(GROUP_ID_CONFIG, "billing",
                                                    ENABLE_AUTO_COMMIT_CONFIG, true,
                                                    AUTO_OFFSET_RESET_CONFIG, "earliest");

            // when
            Map<String, Object> settings = ConsumerSettings.forStreaming(properties);

            // then
            assertThat(settings).doesNotContainKey(GROUP_ID_CONFIG)
                                .containsEntry(ENABLE_AUTO_COMMIT_CONFIG, false)
                                .containsEntry(AUTO_OFFSET_RESET_CONFIG, "none");
        }

        @Test
        void readsCommittedRecordsByDefault() {
            // when / then
            assertThat(ConsumerSettings.forStreaming(Map.of()))
                    .containsEntry(ISOLATION_LEVEL_CONFIG, "read_committed");
        }

        @Test
        void keepsAConfiguredIsolationLevel() {
            // when / then
            assertThat(ConsumerSettings.forStreaming(Map.of(ISOLATION_LEVEL_CONFIG, "read_uncommitted")))
                    .containsEntry(ISOLATION_LEVEL_CONFIG, "read_uncommitted");
        }
    }

    @Nested
    class ForSubscribing {

        @Test
        void joinsTheGivenGroupWithoutAutomaticCommits() {
            // given
            Map<String, Object> properties = Map.of(BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP,
                                                    GROUP_ID_CONFIG, "other",
                                                    ENABLE_AUTO_COMMIT_CONFIG, "true");

            // when
            Map<String, Object> settings = ConsumerSettings.forSubscribing(properties, "billing");

            // then
            assertThat(settings).containsEntry(BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP)
                                .containsEntry(GROUP_ID_CONFIG, "billing")
                                .containsEntry(ENABLE_AUTO_COMMIT_CONFIG, false);
        }

        @Test
        void resetsNoOffsetsAndReadsCommittedRecordsByDefault() {
            // when
            Map<String, Object> settings = ConsumerSettings.forSubscribing(Map.of(), "billing");

            // then
            assertThat(settings).containsEntry(AUTO_OFFSET_RESET_CONFIG, "none")
                                .containsEntry(ISOLATION_LEVEL_CONFIG, "read_committed");
        }

        @Test
        void keepsAConfiguredOffsetResetAndIsolationLevel() {
            // given
            Map<String, Object> properties = Map.of(AUTO_OFFSET_RESET_CONFIG, "earliest",
                                                    ISOLATION_LEVEL_CONFIG, "read_uncommitted");

            // when
            Map<String, Object> settings = ConsumerSettings.forSubscribing(properties, "billing");

            // then
            assertThat(settings).containsEntry(AUTO_OFFSET_RESET_CONFIG, "earliest")
                                .containsEntry(ISOLATION_LEVEL_CONFIG, "read_uncommitted");
        }
    }

    @Nested
    class ReadsUncommitted {

        @Test
        void onlyWhenTheIsolationLevelIsReadUncommitted() {
            // when / then
            assertThat(ConsumerSettings.readsUncommitted(Map.of())).isFalse();
            assertThat(ConsumerSettings.readsUncommitted(Map.of(ISOLATION_LEVEL_CONFIG, "read_committed"))).isFalse();
            assertThat(ConsumerSettings.readsUncommitted(Map.of(ISOLATION_LEVEL_CONFIG, "READ_UNCOMMITTED")))
                    .isTrue();
        }
    }

    @Nested
    class Warnings {

        private static final String LOGGER_NAME = ConsumerSettingsTest.class.getName();

        private final org.slf4j.Logger logger = LoggerFactory.getLogger(LOGGER_NAME);
        private org.apache.logging.log4j.core.Logger log4jLogger;
        private ListAppender appender;

        @BeforeEach
        void attachAppender() {
            log4jLogger = (org.apache.logging.log4j.core.Logger) LogManager.getLogger(LOGGER_NAME);
            appender = new ListAppender("ConsumerSettings");
            appender.start();
            log4jLogger.addAppender(appender);
        }

        @AfterEach
        void detachAppender() {
            log4jLogger.removeAppender(appender);
            appender.stop();
        }

        private List<String> warnings() {
            return appender.getEvents().stream()
                           .filter(event -> event.getLevel() == Level.WARN)
                           .map(LogEvent::getMessage)
                           .map(Message::getFormattedMessage)
                           .toList();
        }

        @Test
        void streamingWarnsOnceAboutEveryIgnoredSetting() {
            // given
            Map<String, Object> properties = Map.of(GROUP_ID_CONFIG, "billing",
                                                    ENABLE_AUTO_COMMIT_CONFIG, "true",
                                                    AUTO_OFFSET_RESET_CONFIG, "earliest");

            // when
            ConsumerSettings.warnAboutIgnoredStreamingSettings(properties, logger);

            // then
            assertThat(warnings()).singleElement()
                                  .satisfies(warning -> assertThat(warning).contains("group.id=billing")
                                                                           .contains("enable.auto.commit=true")
                                                                           .contains("auto.offset.reset=earliest"));
        }

        @Test
        void streamingDoesNotWarnAboutSettingsItAppliesItself() {
            // given
            Map<String, Object> properties = Map.of(BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP,
                                                    ENABLE_AUTO_COMMIT_CONFIG, false,
                                                    AUTO_OFFSET_RESET_CONFIG, "NONE");

            // when
            ConsumerSettings.warnAboutIgnoredStreamingSettings(properties, logger);

            // then
            assertThat(warnings()).isEmpty();
        }

        @Test
        void subscribingWarnsAboutAnotherGroupIdentifier() {
            // when
            ConsumerSettings.warnAboutIgnoredSubscribingSettings(Map.of(GROUP_ID_CONFIG, "other"), "billing", logger);

            // then
            assertThat(warnings()).singleElement()
                                  .satisfies(warning -> assertThat(warning).contains("[other]")
                                                                           .contains("[billing]"));
        }

        @Test
        void subscribingWarnsAboutAutomaticCommits() {
            // when
            ConsumerSettings.warnAboutIgnoredSubscribingSettings(Map.of(ENABLE_AUTO_COMMIT_CONFIG, true),
                                                                 "billing",
                                                                 logger);

            // then
            assertThat(warnings()).singleElement()
                                  .satisfies(warning -> assertThat(warning).contains("enable.auto.commit=true"));
        }

        @Test
        void subscribingDoesNotWarnAboutItsOwnGroupIdentifierNorDisabledAutomaticCommits() {
            // given
            Map<String, Object> properties = Map.of(GROUP_ID_CONFIG, "billing",
                                                    ENABLE_AUTO_COMMIT_CONFIG, "FALSE",
                                                    AUTO_OFFSET_RESET_CONFIG, "earliest");

            // when
            ConsumerSettings.warnAboutIgnoredSubscribingSettings(properties, "billing", logger);

            // then
            assertThat(warnings()).isEmpty();
        }
    }
}
