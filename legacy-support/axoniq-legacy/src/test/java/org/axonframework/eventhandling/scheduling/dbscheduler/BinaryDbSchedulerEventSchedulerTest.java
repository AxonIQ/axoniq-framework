/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.dbscheduler;

import com.github.kagkarlsson.scheduler.task.Task;
import com.github.kagkarlsson.scheduler.task.TaskDescriptor;
import com.github.kagkarlsson.scheduler.task.TaskInstance;

import java.nio.charset.StandardCharsets;
import java.util.function.Supplier;

/**
 * Test class validating the {@link DbSchedulerEventScheduler} storing events as {@link DbSchedulerBinaryEventData}.
 *
 * @author Gerard Klijs
 * @author Jakob Hatzl
 */
class BinaryDbSchedulerEventSchedulerTest extends AbstractDbSchedulerEventSchedulerTest {

    @Override
    Task<?> task(Supplier<DbSchedulerEventScheduler> eventSchedulerSupplier) {
        return DbSchedulerEventScheduler.binaryTask(eventSchedulerSupplier);
    }

    @Override
    boolean useBinaryPojo() {
        return true;
    }

    @Override
    TaskInstance<?> storedEvent(String id, String payload, String payloadClass) {
        return TaskDescriptor.of(DbSchedulerScheduleToken.TASK_NAME, DbSchedulerBinaryEventData.class)
                             .instance(id)
                             .data(new DbSchedulerBinaryEventData(payload.getBytes(StandardCharsets.UTF_8),
                                                                  payloadClass,
                                                                  null,
                                                                  null))
                             .build();
    }
}
