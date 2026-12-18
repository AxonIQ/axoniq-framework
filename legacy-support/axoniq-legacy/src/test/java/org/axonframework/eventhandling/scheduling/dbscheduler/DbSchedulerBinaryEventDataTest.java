/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.dbscheduler;

import com.github.kagkarlsson.scheduler.serializer.GsonSerializer;
import com.github.kagkarlsson.scheduler.serializer.JacksonSerializer;
import com.github.kagkarlsson.scheduler.serializer.JavaSerializer;
import com.github.kagkarlsson.scheduler.serializer.Serializer;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.*;
import org.junit.jupiter.params.provider.*;

import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test class validating the {@link DbSchedulerBinaryEventData}.
 *
 * @author Gerard Klijs
 * @author Jakob Hatzl
 */
class DbSchedulerBinaryEventDataTest {

    @ParameterizedTest
    @MethodSource("serializers")
    void isStoredAndReadByEachSerializerOfDbScheduler(Serializer serializer) {
        // given
        DbSchedulerBinaryEventData data = new DbSchedulerBinaryEventData(
                "payload".getBytes(StandardCharsets.UTF_8),
                "java.lang.String",
                null,
                "{\"foo\":\"bar\"}".getBytes(StandardCharsets.UTF_8)
        );

        // when
        DbSchedulerBinaryEventData result =
                serializer.deserialize(DbSchedulerBinaryEventData.class, serializer.serialize(data));

        // then
        assertThat(result).isEqualTo(data);
    }

    static List<Serializer> serializers() {
        return List.of(new JavaSerializer(), new JacksonSerializer(), new GsonSerializer());
    }
}
