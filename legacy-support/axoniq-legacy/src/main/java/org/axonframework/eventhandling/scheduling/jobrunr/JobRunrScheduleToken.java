/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.jobrunr;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.jspecify.annotations.Nullable;

import java.beans.ConstructorProperties;
import java.io.Serial;
import java.util.UUID;

import static java.lang.String.format;

/**
 * {@link ScheduleToken} for events scheduled by the {@link JobRunrEventScheduler}, identifying the JobRunr job that
 * fires the event.
 * <p>
 * Sagas keep this token in their state, so its class name, {@code serialVersionUID} and Jackson properties are those
 * of Axon Framework 4, which lets Axon Framework 5 nodes cancel events that Axon Framework 4 scheduled.
 *
 * @author Gerard Klijs
 * @since 4.7.0
 */
public class JobRunrScheduleToken implements ScheduleToken {

    @Serial
    private static final long serialVersionUID = 7798276124742534225L;

    private final UUID jobIdentifier;

    /**
     * Initialize a token for the given {@code jobIdentifier}.
     *
     * @param jobIdentifier the identifier of the JobRunr job
     */
    @JsonCreator
    @ConstructorProperties({"jobIdentifier"})
    public JobRunrScheduleToken(@JsonProperty("jobIdentifier") UUID jobIdentifier) {
        this.jobIdentifier = jobIdentifier;
    }

    /**
     * Returns the identifier of the JobRunr job.
     *
     * @return the identifier of the JobRunr job
     */
    public UUID getJobIdentifier() {
        return jobIdentifier;
    }

    @Override
    public String toString() {
        return format("JobRunr Schedule token for job [%s]", jobIdentifier);
    }

    @Override
    public int hashCode() {
        return jobIdentifier.hashCode();
    }

    @Override
    public boolean equals(@Nullable Object obj) {
        if (this == obj) {
            return true;
        }
        if (obj == null || getClass() != obj.getClass()) {
            return false;
        }
        final JobRunrScheduleToken other = (JobRunrScheduleToken) obj;
        return this.jobIdentifier.equals(other.jobIdentifier);
    }
}
