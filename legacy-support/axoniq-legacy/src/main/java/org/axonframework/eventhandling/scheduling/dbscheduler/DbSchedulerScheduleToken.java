/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.dbscheduler;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.github.kagkarlsson.scheduler.task.TaskInstanceId;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.jspecify.annotations.Nullable;

import java.beans.ConstructorProperties;
import java.io.Serial;

import static java.lang.String.format;

/**
 * {@link ScheduleToken} for events scheduled by the {@link DbSchedulerEventScheduler}, which is also the
 * {@link TaskInstanceId} of the scheduled task.
 * <p>
 * Sagas keep this token in their state, so its class name, {@code serialVersionUID} and Jackson properties are those
 * of Axon Framework 4, which lets Axon Framework 5 nodes cancel events that Axon Framework 4 scheduled.
 *
 * @author Gerard Klijs
 * @since 4.8.0
 */
public class DbSchedulerScheduleToken implements ScheduleToken, TaskInstanceId {

    @Serial
    private static final long serialVersionUID = 7798276124742534225L;
    static final String TASK_NAME = "AxonScheduledEvent";

    private final String id;

    /**
     * Initialize a token for the given {@code id}.
     *
     * @param id the identifier used when registering the task with db-scheduler
     */
    @JsonCreator
    @ConstructorProperties("id")
    public DbSchedulerScheduleToken(@JsonProperty("id") String id) {
        this.id = id;
    }

    @Override
    public String toString() {
        return format("DbScheduler Schedule token for job [%s]", id);
    }

    @Override
    public int hashCode() {
        return id.hashCode();
    }

    @Override
    public boolean equals(@Nullable Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        final DbSchedulerScheduleToken other = (DbSchedulerScheduleToken) obj;
        return this.id.equals(other.id);
    }

    @JsonIgnore
    @Override
    public String getTaskName() {
        return TASK_NAME;
    }

    @Override
    public String getId() {
        return id;
    }
}
