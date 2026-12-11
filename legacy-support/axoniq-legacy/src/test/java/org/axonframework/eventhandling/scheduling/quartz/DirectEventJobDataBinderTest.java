/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.quartz;

import org.axonframework.common.util.AxonFramework4.Payloads.CompatPayload;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.SchedulingException;
import org.axonframework.eventhandling.scheduling.quartz.EventJobDataBinder.ScheduledEvent;
import org.axonframework.eventhandling.scheduling.quartz.QuartzEventScheduler.DirectEventJobDataBinder;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.junit.jupiter.api.*;
import org.quartz.JobDataMap;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.axonframework.eventhandling.scheduling.quartz.QuartzEventScheduler.DirectEventJobDataBinder.*;

/**
 * Test class validating the {@link DirectEventJobDataBinder}. The job data is validated against Axon Framework 4.13.2
 * by {@link QuartzEventSchedulerAf4CompatibilityTest}.
 *
 * @author Steven van Beelen
 * @author Jakob Hatzl
 */
class DirectEventJobDataBinderTest {

    private static final CompatPayload PAYLOAD = new CompatPayload("text", 3, Instant.parse("2026-10-06T10:15:30Z"));

    private final DirectEventJobDataBinder testSubject = new DirectEventJobDataBinder(new JacksonConverter());

    @Test
    void writesTheEventInTheLayoutOfAxonFramework4() {
        // given
        EventMessage event = EventTestUtils.asEventMessage("payload")
                                           .withMetadata(Metadata.from(Map.of("key", "value")));

        // when
        JobDataMap result = testSubject.toJobData(event);

        // then
        assertThat(result.get(MESSAGE_ID)).isEqualTo(event.identifier());
        assertThat(result.get(MESSAGE_TIMESTAMP)).isEqualTo(event.timestamp().toString());
        assertThat(result.get(MESSAGE_TYPE)).isEqualTo(String.class.getName());
        assertThat(result.get(MESSAGE_REVISION)).isNull();
        assertThat(result.get(SERIALIZED_MESSAGE_PAYLOAD)).isInstanceOf(byte[].class);
        assertThat(result.get(MESSAGE_METADATA)).isInstanceOf(byte[].class);
    }

    @Test
    void readsThePayloadAndMetadataBack() {
        // given
        EventMessage event = EventTestUtils.asEventMessage(PAYLOAD)
                                           .withMetadata(Metadata.from(Map.of("key", "value")));

        // when
        ScheduledEvent result = testSubject.fromJobData(testSubject.toJobData(event));

        // then
        assertThat(result.payload()).isEqualTo(PAYLOAD);
        assertThat(result.metadata()).containsExactlyEntriesOf(Map.of("key", "value"));
    }

    @Test
    void failsForAPayloadClassThatCannotBeLoaded() {
        // given
        JobDataMap jobData = new JobDataMap();
        jobData.put(SERIALIZED_MESSAGE_PAYLOAD, "{}".getBytes(StandardCharsets.UTF_8));
        jobData.put(MESSAGE_TYPE, "com.example.RemovedEvent");

        // when / then
        assertThatThrownBy(() -> testSubject.fromJobData(jobData)).isInstanceOf(SchedulingException.class);
    }
}
